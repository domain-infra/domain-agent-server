"""Connect a previously authorized domain-user binding to the private guard."""

import asyncio
import json
import os
import re
import shlex
import stat
from collections.abc import AsyncGenerator, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from importlib.resources import files
from pathlib import Path
from typing import ClassVar, Literal, cast
from uuid import UUID, uuid4, uuid5

from domain_agent_server.lease_command import RESOURCE, LeaseCommand
from domain_agent_server.login import Action, Login
from domain_agent_server.stock import FRAME_LIMIT, Message, ProtocolError, frame, mapping


class BindingRefused(Exception):
    """No login details or remote diagnostic."""


@dataclass(frozen=True)
class WakeCommand:
    action: Literal["next", "claim", "ack"]
    key: str | None = None

    def command(self, grant: str | None) -> str:
        if (
            not grant
            or self.action not in ("next", "claim", "ack")
            or (self.action == "next") != (self.key is None)
        ):
            raise BindingRefused
        try:
            if str(UUID(grant)) != grant or (
                self.key is not None and str(UUID(self.key)) != self.key
            ):
                raise BindingRefused
        except ValueError:
            raise BindingRefused from None
        options = "" if self.key is None else f" --id {self.key}"
        return f"/usr/local/bin/domain --require-version 1 wake {self.action} --binding {grant}{options}"


def reference(value: object) -> str:
    try:
        if isinstance(value, str) and UUID(value).int and str(UUID(value)) == value:
            return value
    except ValueError:
        pass
    raise BindingRefused


@dataclass(frozen=True, slots=True)
class ApprovalReference:
    resource: str
    owner: str
    request: str

    def __post_init__(self) -> None:
        if type(self.resource) is not str or not RESOURCE.fullmatch(self.resource):
            raise BindingRefused
        reference(self.owner)
        reference(self.request)

    @property
    def key(self) -> str:
        """A grantor's request has one identity even across adapter aliases."""
        return str(uuid5(UUID(self.owner), self.request))

    def arguments(self) -> str:
        return f"--resource {self.resource} --owner {self.owner} --id {self.request}"


def sequence(value: object, limit: int) -> list[object]:
    if type(value) is not list:
        raise BindingRefused
    items = cast(list[object], value)
    if len(items) > limit:
        raise BindingRefused
    return items


def adapter(value: object) -> str:
    if type(value) is not str or not RESOURCE.fullmatch(value):
        raise BindingRefused
    return value


@dataclass(frozen=True, slots=True)
class WorkspaceStatus:
    """Observe one personal ticket. Never grant a generic lease operation."""

    resource: str
    request: str

    def command(self) -> str:
        return (
            "/usr/local/bin/domain --require-version 1 lease status "
            f"--resource {adapter(self.resource)} --id {reference(self.request)}"
        )


@dataclass(frozen=True, slots=True)
class WorkspaceSession:
    """The personal CLI owns keys and pins. No command or path comes from the model."""

    action: str
    target: str
    owner: str
    generation: str
    request: str
    offer: str

    @classmethod
    def parse(cls, args: Message) -> "WorkspaceSession":
        if args.keys() != {"action", "target", "owner", "generation", "id", "offer"}:
            raise BindingRefused
        return cls(
            adapter(args["action"]),
            adapter(args["target"]),
            reference(args["owner"]),
            reference(args["generation"]),
            reference(args["id"]),
            reference(args["offer"]),
        )

    def command(self) -> str:
        if (
            self.action not in ("claim", "connect", "release")
            or UUID(reference(self.offer)).version != 4
            or self.offer == self.generation
        ):
            raise BindingRefused
        return shlex.join(
            [
                "/usr/local/bin/domain",
                "--require-version",
                "1",
                "workspace",
                self.action,
                "--target",
                adapter(self.target),
                "--owner",
                reference(self.owner),
                "--generation",
                reference(self.generation),
                "--id",
                reference(self.request),
                "--offer",
                self.offer,
            ]
        )

    def directory(self, identity: str) -> str:
        fields = (identity, self.target, self.owner, self.generation, self.request, self.offer)
        return "ws-" + uuid5(UUID(self.offer), "/".join(fields)).hex


class ConnectionChanged(BindingRefused):
    """The signed-in CLI could not match the original SSH configuration."""


@dataclass(frozen=True, slots=True)
class WorkspaceCheck:
    resource: str
    request: str
    generation: str
    directory: str

    def __post_init__(self) -> None:
        adapter(self.resource)
        reference(self.request)
        if (
            UUID(reference(self.generation)).version != 4
            or type(self.directory) is not str
            or not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254}", self.directory)
        ):
            raise BindingRefused

    def command(self, home: Path) -> str:
        return shlex.join(
            [
                "/usr/local/bin/domain",
                "--require-version",
                "1",
                "lease",
                "ssh",
                "--resource",
                self.resource,
                "--id",
                self.request,
                "--directory",
                str(home / self.directory),
                "--check-generation",
                self.generation,
            ]
        )


class CatalogChanged(BindingRefused):
    """The assigned user must restart discovery before continuing."""


def cursor(value: object) -> str:
    if type(value) is not str or not re.fullmatch(r"[0-9a-f]{64}\.[a-z][a-z0-9-]{0,47}", value):
        raise BindingRefused
    return value


class OwnerRefused(BindingRefused):
    """Only an explicit refusal from the confirmed access CLI."""


@dataclass(frozen=True, slots=True)
class AccessCommand:
    """The assigned user requests access. Only a request can name a service consumer."""

    args: Message
    actions: ClassVar[tuple[str, ...]] = ("list", "show", "request", "status", "cancel")

    def command(self) -> str:
        action = self.args.get("action")
        if not isinstance(action, str) or action not in self.actions:
            raise BindingRefused
        argv = ["/usr/local/bin/domain", "--require-version", "1", "access", action]
        keys = {"action"}
        if action == "list" and "cursor" in self.args:
            keys.add("cursor")
            argv.extend(("--cursor", cursor(self.args["cursor"])))
        if action != "list":
            keys.add("target")
            argv.extend(("--target", adapter(self.args.get("target"))))
        if action in ("request", "status", "cancel"):
            for name in ("owner", "generation", "id"):
                keys.add(name)
                argv.extend(("--" + name, reference(self.args.get(name))))
            if "consumer" in self.args:
                keys.add("consumer")
                consumer = reference(self.args["consumer"])
                if action == "request":
                    if self.args.get("operation") == "lease":
                        raise BindingRefused
                    argv.extend(("--consumer", consumer))
        if action == "request" or (action == "show" and "operation" in self.args):
            keys.add("operation")
            argv.extend(("--operation", adapter(self.args.get("operation"))))
        if action == "request":
            keys.add("revision")
            argv.extend(("--revision", reference(self.args.get("revision"))))
            if "terms" in self.args:
                keys.add("terms")
                terms = mapping(self.args["terms"])
                if len(terms) > 16:
                    raise BindingRefused
                for name, value in terms.items():
                    adapter(name)
                    if name in {
                        "identity",
                        "owner",
                        "generation",
                        "terms",
                        "consumer",
                        "revision",
                        "operation",
                        "target",
                        "resource",
                        "version",
                        "command",
                        "action",
                        "id",
                    }:
                        raise BindingRefused
                    if type(value) is int and 0 <= value < 2**63:
                        continue
                    if not isinstance(value, str) or not (
                        0 < len(value) <= 128 and value.isascii() and value.isprintable()
                    ):
                        raise BindingRefused
                data = json.dumps(terms, separators=(",", ":"))
                if len(data) > 2048:
                    raise BindingRefused
                argv.extend(("--terms", data))
        if self.args.keys() != keys:
            raise BindingRefused
        return shlex.join(argv)


@dataclass(frozen=True, slots=True)
class GrantOperation:
    """A named operation or release on a previously approved first lease."""

    target: str
    owner: str
    generation: str
    request: str
    revision: str
    resource: str
    lease: str
    operation: str | None

    @classmethod
    def parse(cls, args: Message) -> "GrantOperation":
        fields = {
            "action",
            "id",
            "target",
            "owner",
            "generation",
            "request",
            "revision",
            "resource",
            "lease",
        }
        if args.get("action") == "submit" and args.keys() == fields | {"operation"}:
            name = adapter(args["operation"])
        elif args.get("action") == "release" and args.keys() == fields:
            name = None
        else:
            raise BindingRefused
        return cls(
            adapter(args["target"]),
            reference(args["owner"]),
            reference(args["generation"]),
            reference(args["request"]),
            reference(args["revision"]),
            adapter(args["resource"]),
            reference(args["lease"]),
            name,
        )

    def command(self) -> str:
        # No shell arguments, client path, alternate identity or destination.
        verb = "lease release" if self.operation is None else "admin run"
        command = (
            f"/usr/local/bin/domain --require-version 1 {verb} "
            f"--resource {adapter(self.resource)} --id {reference(self.lease)}"
        )
        if self.operation is not None:
            command += " --operation " + adapter(self.operation)
        return command


@dataclass(frozen=True)
class CommandService:
    """One disposable user service per process, independent of client handles."""

    name: str = field(
        init=False, default_factory=lambda: "codex-command-" + uuid4().hex + ".service"
    )

    def launch(self, binary: Path) -> tuple[str, ...]:
        return (
            "/usr/bin/systemd-run",
            "--user",
            "--pipe",
            "--quiet",
            "--wait",
            "--collect",
            "--service-type=exec",
            "--property=KillMode=control-group",
            "--property=TimeoutStopSec=1s",
            "--unit=" + self.name,
            "--",
            str(binary),
            "exec-server",
            "--listen",
            "stdio",
        )

    def cleanup(self) -> tuple[str, ...]:
        return ("/usr/bin/python3", "-ISB", "-", self.name)

    def program(self) -> bytes:
        return files("domain_agent_server").joinpath("executor_cleanup.py").read_bytes()


type Operation = (
    CommandService
    | Literal["executor", "input", "whoami", "approval-watch"]
    | ApprovalReference
    | WakeCommand
    | LeaseCommand
    | AccessCommand
    | GrantOperation
    | WorkspaceCheck
    | WorkspaceSession
    | WorkspaceStatus
    | Action
)


def check_destination(
    host: str,
    port: int,
    network_access: bool,
    lease_resources: tuple[str, ...],
    ssh_lease: Login | None,
    *paths: Path,
) -> None:
    if (
        not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]{0,252}", host)
        or type(network_access) is not bool
        or type(port) is not int
        or not 1 <= port <= 65535
    ):
        raise BindingRefused
    if (
        len(lease_resources) > 64
        or len(set(lease_resources)) != len(lease_resources)
        or any(not RESOURCE.fullmatch(name) for name in lease_resources)
    ):
        raise BindingRefused
    if ssh_lease and ssh_lease.resource not in lease_resources:
        raise BindingRefused
    for directory in paths:
        if (
            not directory.is_absolute()
            or ".." in directory.parts
            or not re.fullmatch(r"/[a-zA-Z0-9_./-]+", directory.as_posix())
        ):
            raise BindingRefused


@dataclass(frozen=True)
class DomainUser:
    identity: str
    name: str
    host: str
    port: int
    credentials: Path
    package: Path
    contact_binding: str = field(kw_only=True)
    network_access: bool = False
    wake_binding: str | None = None
    lease_resources: tuple[str, ...] = ()
    ssh_lease: Login | None = None

    def __post_init__(self) -> None:
        try:
            valid_id = str(UUID(self.identity)) == self.identity
            reservation = UUID(self.contact_binding)
            if not reservation.int or str(reservation) != self.contact_binding:
                raise BindingRefused
        except (TypeError, AttributeError, ValueError):
            valid_id = False
        if not valid_id or not re.fullmatch(r"[a-z][a-z0-9_-]{0,30}", self.name):
            raise BindingRefused
        check_destination(
            self.host,
            self.port,
            self.network_access,
            self.lease_resources,
            self.ssh_lease,
            self.credentials,
            self.package,
        )
        if self.wake_binding is not None:
            if self.wake_binding == self.contact_binding:
                raise BindingRefused
            WakeCommand("next").command(self.wake_binding)

    @property
    def home(self) -> Path:
        return Path("/home") / self.identity

    @property
    def wake_queue(self) -> Path | None:
        if self.wake_binding:
            return Path("/home/.wakes") / self.wake_binding / "queue"
        return None

    def verify_credentials(self) -> None:
        try:
            directory = self.credentials
            if directory.resolve(strict=True) != directory:
                raise BindingRefused
            for path in (
                directory,
                directory / "identity",
                directory / "contact",
                directory / "known_hosts",
            ):
                info = path.lstat()
                if info.st_uid != os.geteuid() or info.st_mode & 0o077:
                    raise BindingRefused
                if path == directory:
                    if not stat.S_ISDIR(info.st_mode):
                        raise BindingRefused
                elif not stat.S_ISREG(info.st_mode) or not info.st_size or info.st_nlink != 1:
                    raise BindingRefused
        except OSError:
            raise BindingRefused from None

    def command(self, *, operation: Operation = "executor") -> tuple[str, ...]:
        self.verify_credentials()
        # The grantor enrolls a unique key for this user. Require host verification even
        # when a user has configured local SSH defaults or an agent socket.
        command = "/usr/local/bin/domain --require-version 1 whoami"
        match operation:
            case CommandService():
                command += " && exec " + shlex.join(operation.launch(self.package / "bin/codex"))
            case "executor":
                command += f" && exec {self.package}/bin/codex exec-server --listen stdio"
            case "input":
                command += " && exec /usr/local/bin/domain --require-version 1 input"
            case (
                LeaseCommand()
                | Action()
                | AccessCommand()
                | GrantOperation()
                | WorkspaceCheck()
                | WorkspaceSession()
                | WorkspaceStatus()
            ):
                command += ' && read -r reply && test "$reply" = confirmed && exec '
                if isinstance(
                    operation, (AccessCommand, GrantOperation, WorkspaceSession, WorkspaceStatus)
                ):
                    # Decode only the exact structured CLI refusal. Never forward a diagnostic.
                    command += operation.command() + " 2>&1"
                elif isinstance(operation, WorkspaceCheck):
                    command += operation.command(self.home) + " 2>&1"
                elif isinstance(operation, LeaseCommand):
                    command += operation.command(self.lease_resources)
                else:
                    command += operation.command(self.ssh_lease)
            case "approval-watch" | ApprovalReference():
                command += " && exec /usr/local/bin/domain --require-version 1 approval-watch"
                if isinstance(operation, ApprovalReference):
                    command += " " + operation.arguments()
            case WakeCommand():
                command += " && exec " + operation.command(self.wake_binding)
            case "whoami":
                pass
        return self._ssh(self.name, "identity", command)

    def _ssh(
        self, login: str, credential: Literal["contact", "identity"], command: str
    ) -> tuple[str, ...]:
        return (
            "/usr/bin/ssh",
            "-T",
            "-F",
            "/dev/null",
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=5",
            "-o",
            "ConnectionAttempts=1",
            "-o",
            "IdentitiesOnly=yes",
            "-o",
            "IdentityAgent=none",
            "-o",
            "StrictHostKeyChecking=yes",
            "-o",
            "GlobalKnownHostsFile=/dev/null",
            "-o",
            f"UserKnownHostsFile={self.credentials}/known_hosts",
            "-o",
            "ClearAllForwardings=yes",
            "-o",
            "UpdateHostKeys=no",
            "-i",
            str(self.credentials / credential),
            "-l",
            login,
            "-p",
            str(self.port),
            self.host,
            command,
        )

    async def exchange(
        self,
        operation: LeaseCommand
        | Action
        | AccessCommand
        | GrantOperation
        | WorkspaceCheck
        | WorkspaceSession
        | WorkspaceStatus,
    ) -> Message:
        """Confirm the same pinned login before letting a typed request proceed."""
        timeout = 50 if isinstance(operation, WorkspaceSession) else 25
        async with asyncio.timeout(timeout), self.connect(operation=operation) as (reader, writer):
            writer.write(b"confirmed\n")
            await writer.drain()
            line = await reader.readline()
            access = isinstance(operation, AccessCommand)
            if len(line) > (65536 if access else 8192):
                raise ProtocolError
            result = frame(line)
            if (
                isinstance(operation, AccessCommand)
                and operation.args["action"] == "list"
                and type(result.get("version")) is int
                and result == {"version": 1, "error": "catalog_changed"}
            ):
                raise CatalogChanged
            if (
                isinstance(operation, WorkspaceCheck)
                and type(result.get("version")) is int
                and result == {"version": 1, "error": "config_refused"}
            ):
                raise ConnectionChanged
            if (
                isinstance(
                    operation,
                    (
                        AccessCommand,
                        GrantOperation,
                        WorkspaceCheck,
                        WorkspaceSession,
                        WorkspaceStatus,
                    ),
                )
                and type(result.get("version")) is int
                and result == {"version": 1, "error": "owner_refused"}
            ):
                raise OwnerRefused
            return result

    async def confirm(self, reader: asyncio.StreamReader, *, fresh: bool = False) -> None:
        """Check the CLI version and stable identity on this connection before any RPC."""
        try:
            async with asyncio.timeout(8):
                line = await reader.readline()
                if len(line) > 16384:
                    raise BindingRefused
                reply = frame(line)
                user = mapping(reply.get("user"))
                if (
                    type(reply.get("version")) is not int
                    or reply.get("version") != 1
                    or user.get("identity") != self.identity
                    or user.get("name") != self.name
                    or (fresh and user.get("groups") != {})
                ):
                    raise BindingRefused
        except (ProtocolError, OSError, ValueError, TimeoutError):
            raise BindingRefused from None

    async def verify(self, *, fresh: bool = False) -> None:
        """Confirm current admission without starting an executor or accepting a command."""
        try:
            async with self.connect(operation="whoami", fresh=fresh):
                pass
        except (TimeoutError, OSError):
            raise BindingRefused from None

    async def finish_children(self, service: CommandService) -> None:
        """Send only the packaged helper after confirming the same System identity."""
        self.verify_credentials()
        command = "/usr/local/bin/domain --require-version 1 whoami && exec " + shlex.join(
            service.cleanup()
        )
        args = self._ssh(self.name, "identity", command)
        async with asyncio.timeout(12), self._transport(args, 16384) as (reader, writer):
            await self.confirm(reader)
            writer.write(service.program())
            await writer.drain()

    @asynccontextmanager
    async def connect(
        self, *, operation: Operation = "executor", fresh: bool = False
    ) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
        """One verified connection. Never reconnect after a partial exchange."""
        async with self._transport(self.command(operation=operation), FRAME_LIMIT) as pair:
            await self.confirm(pair[0], fresh=fresh)
            yield pair

    @asynccontextmanager
    async def setup(self) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
        """Contact setup never opens the ordinary login or asks for a shell."""
        self.verify_credentials()
        args = self._ssh("domain-contact", "contact", "domain --require-version 1 contact")
        async with self._transport(args, 2048) as pair:
            yield pair

    @asynccontextmanager
    async def _transport(
        self, args: tuple[str, ...], limit: int
    ) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
        proc = await asyncio.create_subprocess_exec(
            *args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            limit=limit,
            env={"HOME": str(Path.home()), "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"},
        )
        try:
            if proc.stdout is None or proc.stdin is None:
                raise BindingRefused
            yield proc.stdout, proc.stdin
            proc.stdin.close()
            async with asyncio.timeout(5):
                if await proc.stdout.read(1) or await proc.wait() != 0:
                    raise BindingRefused
        finally:
            if proc.returncode is None:
                proc.kill()
                async with asyncio.timeout(3):
                    if proc.stdout is not None:
                        while await proc.stdout.read(65536):
                            pass
                    await proc.wait()


def add_binding(indexed: dict[str, DomainUser], user: DomainUser) -> None:
    if user.identity in indexed or any(
        u.contact_binding in (user.contact_binding, user.wake_binding)
        or (
            u.wake_binding is not None
            and u.wake_binding in (user.contact_binding, user.wake_binding)
        )
        or u.credentials == user.credentials
        or (u.host, u.port, u.name) == (user.host, user.port, user.name)
        for u in indexed.values()
    ):
        raise BindingRefused
    indexed[user.identity] = user


def bindings(users: Iterable[DomainUser]) -> dict[str, DomainUser]:
    indexed: dict[str, DomainUser] = {}
    for user in users:
        add_binding(indexed, user)
    return indexed
