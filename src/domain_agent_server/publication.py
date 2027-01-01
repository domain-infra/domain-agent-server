"""Publish only the restricted login program and public enrollment to the SSH login."""

import base64
import csv
import fcntl
import hashlib
import io
import json
import os
import pwd
import stat
import tempfile
import zipfile
from collections.abc import Generator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from importlib.metadata import distribution
from pathlib import Path, PurePosixPath
from typing import cast

from domain_agent_server.binding import BindingRefused
from domain_agent_server_ingress.ingress import verify_parent

PROGRAM = "ingress.pyz"


def enrollment(value: object) -> tuple[str, ...]:
    """Only canonical public Ed25519 records. Never accept sshd options or comments."""
    if not isinstance(value, list) or len(cast(list[object], value)) > 64:
        raise BindingRefused
    keys: list[str] = []
    for item in cast(list[object], value):
        if not isinstance(item, str) or not item.startswith("ssh-ed25519 ") or item in keys:
            raise BindingRefused
        blob = item.removeprefix("ssh-ed25519 ")
        try:
            raw = base64.b64decode(blob, validate=True)
        except ValueError:
            raise BindingRefused from None
        if (
            len(raw) != 51
            or not raw.startswith(b"\x00\x00\x00\x0bssh-ed25519\x00\x00\x00\x20")
            or base64.b64encode(raw).decode("ascii") != blob
        ):
            raise BindingRefused
        keys.append(item)
    return tuple(keys)


def ingress_files() -> dict[str, bytes]:
    """Use the installed package manifest. Never publish installer records or sibling packages."""
    installed = distribution("domain-agent-server-ingress")
    metadata = f"domain_agent_server_ingress-{installed.version}.dist-info"
    entries: dict[str, bytes] = {}
    manifest = installed.read_text("RECORD")
    if not manifest:
        raise BindingRefused
    try:
        for name, digest, _size in csv.reader(io.StringIO(manifest), strict=True):
            path = PurePosixPath(name)
            if path.parts and path.parts[0] == metadata:
                if path.parts[1:] not in {("licenses", "LICENSE"), ("licenses", "LICENSE.guard")}:
                    continue
            elif not name.startswith("domain_agent_server_ingress/"):
                continue
            if str(path) != name or ".." in path.parts or "\\" in name or name in entries:
                raise BindingRefused
            source = installed.locate_file(name)
            if not isinstance(source, (Path, zipfile.Path)):
                raise BindingRefused
            data = source.read_bytes()
            measured = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=")
            if "sha256=" + measured.decode("ascii") != digest:
                raise BindingRefused
            entries[name] = data
    except (OSError, KeyError, ValueError, csv.Error) as exc:
        raise BindingRefused from exc
    required = {"domain_agent_server_ingress/ingress.py"}
    required.update(f"{metadata}/licenses/{notice}" for notice in ("LICENSE", "LICENSE.guard"))
    if not required <= entries.keys():
        raise BindingRefused
    return entries


def archive(package: Path, endpoint: Path, owner: int, login: int, keys: tuple[str, ...]) -> bytes:
    """Publish the complete restricted package plus only this login's public configuration."""
    entries = ingress_files()
    entries["__main__.py"] = b"from domain_agent_server_ingress.ingress import main\nmain()\n"
    entries["client.json"] = json.dumps([str(package), str(endpoint), owner, login, keys]).encode()
    target = io.BytesIO()
    with zipfile.ZipFile(target, "w") as program:
        for name, data in sorted(entries.items()):
            program.writestr(zipfile.ZipInfo(name), data)
    return target.getvalue()


@dataclass(frozen=True, repr=False)
class Publication:
    path: Path
    group: int
    contents: bytes

    @classmethod
    def for_login(
        cls, package: Path, endpoint: Path, login: int, keys: tuple[str, ...]
    ) -> "Publication":
        owner = os.geteuid()
        verify_parent(endpoint, owner)
        parent = endpoint.parent.stat()
        account = pwd.getpwuid(login)
        if (
            not owner
            or login in (0, owner)
            or not account.pw_gid
            or parent.st_uid != owner
            or parent.st_gid != account.pw_gid
            or parent.st_mode & 0o7777 != 0o2710
            or endpoint.name == PROGRAM
        ):
            raise BindingRefused
        return cls(
            endpoint.parent / PROGRAM,
            account.pw_gid,
            archive(package, endpoint, owner, login, keys),
        )

    def _metadata(self) -> os.stat_result:
        info = self.path.lstat()
        if (
            info.st_mode != stat.S_IFREG | 0o640
            or info.st_nlink != 1
            or info.st_uid != os.geteuid()
            or info.st_gid != self.group
        ):
            raise BindingRefused
        return info

    def verify(self) -> None:
        if (
            self._metadata().st_size != len(self.contents)
            or self.path.read_bytes() != self.contents
        ):
            raise BindingRefused

    @contextmanager
    def active(self) -> Generator[None]:
        """One controller owns a dedicated runtime directory. Withdraw on every normal exit."""
        directory = os.open(self.path.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with suppress(FileNotFoundError):
                self._metadata()
            with tempfile.NamedTemporaryFile(dir=self.path.parent, delete=False) as stream:
                temporary = Path(stream.name)
                try:
                    stream.write(self.contents)
                    stream.flush()
                    os.fchmod(stream.fileno(), 0o640)
                    identity = os.fstat(stream.fileno())
                    if identity.st_gid != self.group:
                        raise BindingRefused
                    temporary.replace(self.path)
                finally:
                    temporary.unlink(missing_ok=True)
            try:
                self.verify()
                yield
            finally:
                if os.path.samestat(identity, self.path.lstat()):
                    self.path.unlink()
        finally:
            os.close(directory)
