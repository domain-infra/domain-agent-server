"""Controller custody for keys that belong to one hosted thread request."""

import asyncio
import hashlib
import os
import stat
import subprocess
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

from domain_delegation import Indeterminate

from domain_agent_server import contact, hosting
from domain_agent_server.binding import BindingRefused, DomainUser, check_destination, reference
from domain_agent_server.creations import Creations, Order, Recovery, Removal, Setup
from domain_agent_server.login import Login
from domain_agent_server.publication import enrollment
from domain_agent_server.repairs import Repair
from domain_agent_server.replacements import Receipt, Replacement


@dataclass(frozen=True, slots=True, repr=False)
class Keys:
    setup: str
    login: str
    fingerprint: bytes

    @staticmethod
    def digest(pin: bytes, request: str, setup: str, login: str) -> bytes:
        return hashlib.sha256(pin + f"{request}\n{setup}\n{login}\n".encode("ascii")).digest()


def _private(path: Path, *, directory: bool = False) -> None:
    info = path.lstat()
    if (
        info.st_uid != os.geteuid()
        or info.st_mode != (stat.S_IFDIR | 0o700 if directory else stat.S_IFREG | 0o600)
        or (not directory and (info.st_nlink != 1 or not 0 < info.st_size <= 4096))
        or path.resolve(strict=True) != path
    ):
        raise BindingRefused


def _sync(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _key(path: Path, *, create: bool) -> str:
    def keygen(*args: str) -> bytes:
        return subprocess.run(
            ["/usr/bin/ssh-keygen", *args, "-f", str(path)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env={"LC_ALL": "C"},
            timeout=10,
            check=True,
        ).stdout

    if create:
        keygen("-q", "-t", "ed25519", "-C", "", "-N", "")
        path.with_suffix(".pub").unlink()
    _private(path)
    if create:
        _sync(path)
    return keygen("-y", "-P", "").decode("ascii").strip()


@dataclass(frozen=True, slots=True, repr=False)
class Profile:
    """One pinned System destination. No account name or credential comes from the client."""

    host: str
    port: int
    host_key: str
    package: Path
    network_access: bool = False
    lease_resources: tuple[str, ...] = ()
    ssh_lease: Login | None = None

    def __post_init__(self) -> None:
        check_destination(
            self.host,
            self.port,
            self.network_access,
            self.lease_resources,
            self.ssh_lease,
            self.package,
        )
        enrollment([self.host_key])

    def pin(self) -> bytes:
        name = self.host if self.port == 22 else f"[{self.host}]:{self.port}"
        return f"{name} {self.host_key}\n".encode("ascii")


@dataclass(frozen=True, slots=True, repr=False)
class KeyStore:
    profile: Profile

    def keys(self, root: Path, request: str, *, create: bool = False) -> Keys:
        """A retry must use the original private files, even before the first reply."""
        return self._read(root, request, create=create, require_current=True)

    def _read(self, root: Path, request: str, *, create: bool, require_current: bool) -> Keys:
        try:
            _private(root, directory=True)
            base = root / "hosted"
            folder = base / reference(request)
            known = folder / "known_hosts"
            if create:
                base.mkdir(mode=0o700, exist_ok=True)
            _private(base, directory=True)
            if create:
                folder.mkdir(mode=0o700)
            _private(folder, directory=True)
            pin = self.profile.pin()
            if create:
                fd = os.open(known, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
                with os.fdopen(fd, "wb") as handle:
                    handle.write(pin)
                    handle.flush()
                    os.fsync(handle.fileno())
            _private(known)
            installed = known.read_bytes()
            if require_current and installed != pin:
                raise BindingRefused
            setup, login = enrollment(
                [_key(folder / name, create=create) for name in ("contact", "identity")]
            )
            if self.profile.host_key in (setup, login) or {p.name for p in folder.iterdir()} != {
                "known_hosts",
                "identity",
                "contact",
            }:
                raise BindingRefused
            if create:
                for directory in (folder, base, root):
                    _sync(directory)
            digest = Keys.digest(installed, request, setup, login)
            return Keys(setup, login, digest)
        except (OSError, subprocess.SubprocessError, ValueError):
            raise BindingRefused from None

    def discard_unused(self, root: Path, request: str, fingerprint: bytes) -> None:
        """Only before dispatch to the System, or after an explicit no-capacity reply."""
        if self.keys(root, request).fingerprint != fingerprint:
            raise BindingRefused
        folder = root / "hosted" / reference(request)
        for name in ("contact", "identity", "known_hosts"):
            (folder / name).unlink()
        folder.rmdir()
        _sync(folder.parent)


@dataclass(frozen=True, slots=True, repr=False)
class Provisioner(KeyStore):
    issuer: hosting.Issuer

    def _removal(self, root: Path, setup: Setup) -> Removal:
        keys = self.keys(root, setup.credential)
        if keys.fingerprint != setup.fingerprint:
            raise BindingRefused
        return Removal(
            setup.request,
            hashlib.sha256(keys.setup.encode("ascii")).digest(),
            hashlib.sha256(keys.login.encode("ascii")).digest(),
            hashlib.sha256(self.profile.pin()).digest(),
            issuance=setup.issuance,
        )

    def _remove(self, root: Path, removal: Removal) -> None:
        """Check every surviving file before unlinking any, including after a crash."""
        base = root / "hosted"
        folder = base / removal.credential
        _private(root, directory=True)
        _private(base, directory=True)
        if hashlib.sha256(self.profile.pin()).digest() != removal.pin:
            raise BindingRefused
        try:
            _private(folder, directory=True)
        except FileNotFoundError:
            _sync(base)
            return
        expected = {
            "contact": removal.contact,
            "identity": removal.identity,
            "known_hosts": removal.pin,
        }
        files = list(folder.iterdir())
        for path in files:
            if path.name not in expected:
                raise BindingRefused
            _private(path)
            material = (
                path.read_bytes()
                if path.name == "known_hosts"
                else _key(path, create=False).encode("ascii")
            )
            if hashlib.sha256(material).digest() != expected[path.name]:
                raise BindingRefused
        for path in files:
            path.unlink()
        folder.rmdir()
        _sync(base)

    async def maintain(self, root: Path, creations: Creations, stop: asyncio.Event) -> None:
        """Query only unwitnessed contacts. Publisher failure never cancels a sealed removal."""
        for setup in creations.unfinished():
            if stop.is_set():
                return
            try:
                async with asyncio.timeout(3):
                    retired = await self.issuer.retired(
                        setup.credential, setup.thread, setup.identity, setup.binding
                    )
                if retired:
                    removal = await asyncio.to_thread(self._removal, root, setup)
                    creations.retire(setup, removal)
            except (Indeterminate, TimeoutError):
                break
            except (BindingRefused, ValueError):
                continue
        for removal in creations.removals():
            if stop.is_set():
                return
            try:
                await asyncio.to_thread(self._remove, root, removal)
                creations.removed(removal)
            except (BindingRefused, OSError, subprocess.SubprocessError, ValueError):
                continue

    def _user(self, root: Path, request: str, reply: hosting.Reservation) -> DomainUser:
        user = DomainUser(
            reply.identity,
            reply.login,
            self.profile.host,
            self.profile.port,
            root / "hosted" / reference(request),
            self.profile.package,
            contact_binding=reply.binding,
            network_access=self.profile.network_access,
            lease_resources=self.profile.lease_resources,
            ssh_lease=self.profile.ssh_lease,
        )
        user.verify_credentials()
        return user

    async def reserve(self, root: Path, creations: Creations, order: Order) -> DomainUser:
        keys = await asyncio.to_thread(self.keys, root, order.request)
        if keys.fingerprint != order.fingerprint or order != creations.order(order.request):
            raise BindingRefused
        # Only the System request permits an identical retry. Never retry stock here.
        for _ in range(2):
            try:
                reply = await self.issuer.reserve(
                    request=order.request,
                    thread=order.thread,
                    parent=order.parent,
                    setup_key=keys.setup,
                    login_key=keys.login,
                )
                break
            except Indeterminate:
                continue
            except (hosting.Rejected, hosting.AtCapacity) as error:
                creations.hold(order)
                if isinstance(error, hosting.AtCapacity):
                    await asyncio.to_thread(
                        self.discard_unused, root, order.request, order.fingerprint
                    )
                raise BindingRefused from None
        else:
            raise BindingRefused
        if (
            reply.thread != order.thread
            or reply.setup_until is None
            or reply.setup_until <= time.time()
        ):
            raise BindingRefused
        user = self._user(root, order.request, reply)
        creations.accept(order, user.identity, user.contact_binding)
        return user

    async def successor(
        self, root: Path, order: Replacement, result: Receipt, fingerprint: bytes
    ) -> DomainUser:
        """Require matching fresh private keys, live assignment and predecessor proof."""
        old = order.prior
        if (
            result.deadline <= time.time()
            or self.keys(root, order.issuance).fingerprint != fingerprint
        ):
            raise BindingRefused
        try:
            reply = await self.issuer.reopen(old.thread)
        except (Indeterminate, hosting.Rejected, hosting.AtCapacity):
            raise BindingRefused from None
        if (reply.thread, reply.identity, reply.binding, reply.setup_until) != (
            old.thread,
            result.identity,
            result.binding,
            result.deadline,
        ):
            raise BindingRefused
        user = self._user(root, order.issuance, reply)
        await contact.replacement(user, old.thread, old.binding)
        return user

    async def repin(self, root: Path, repair: Repair, user: DomainUser) -> None:
        """Only an owner-approved transition can change a recorded destination."""
        old = repair.previous
        keys = self._read(root, old.credential, create=False, require_current=False)
        target = self.profile.pin()
        digest = Keys.digest(target, old.credential, keys.setup, keys.login)
        if keys.fingerprint != old.fingerprint and keys.fingerprint != repair.destination:
            raise BindingRefused
        if keys.fingerprint == digest and repair.witness is None:
            # Refuse an unnecessary repair before fencing a working destination.
            await contact.require_pending(user, old.thread)
        repair.fence(digest)
        folder = root / "hosted" / old.credential
        if keys.fingerprint != digest:
            if repair.started:
                raise BindingRefused
            with tempfile.NamedTemporaryFile(dir=root, delete=False) as stream:
                temp = Path(stream.name)
                try:
                    stream.write(target)
                    stream.flush()
                    os.fsync(stream.fileno())
                    os.replace(temp, folder / "known_hosts")
                    _sync(folder)
                finally:
                    temp.unlink(missing_ok=True)
            await contact.require_pending(user, old.thread)
        if self.keys(root, old.credential).fingerprint != digest:
            raise BindingRefused

    async def reopen(
        self,
        root: Path,
        previous: Recovery,
        *,
        fresh: bool,
    ) -> DomainUser | None:
        """An indeterminate read can be repeated. A refusal or mismatch stays closed."""
        keys = await asyncio.to_thread(self.keys, root, previous.credential)
        if keys.fingerprint != previous.fingerprint:
            raise BindingRefused
        user = await self.confirm(root, previous)
        if user is None:
            return None
        if await contact.verified(user, previous.thread) != previous.challenge:
            raise BindingRefused
        # Require empty groups at first admission. Later memberships belong to the System.
        await user.verify(fresh=fresh)
        return user

    async def confirm(self, root: Path, previous: Recovery) -> DomainUser | None:
        thread = previous.thread
        try:
            reply = await self.issuer.reopen(thread)
        except Indeterminate:
            return None
        except (hosting.Rejected, hosting.AtCapacity):
            raise BindingRefused from None
        if (reply.thread, reply.identity, reply.binding, reply.setup_until) != (
            thread,
            previous.identity,
            previous.binding,
            None,
        ):
            raise BindingRefused
        return self._user(root, previous.credential, reply)
