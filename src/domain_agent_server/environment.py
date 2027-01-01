"""Private stock external environment adapter for read-only domain-user commands."""

import asyncio
import base64
import json
import sqlite3
import sys
from collections.abc import Callable
from contextlib import AsyncExitStack, closing
from pathlib import Path
from typing import Protocol, cast

from domain_agent_server.audit import Ledger, Operation
from domain_agent_server.binding import CommandService, DomainUser
from domain_agent_server.execution import (
    Event,
    Exited,
    Guard,
    HistoryUnavailable,
    Incomplete,
    Output,
)
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import (
    FRAME_LIMIT,
    Executor,
    Message,
    ProtocolError,
    StockProcess,
    frame,
    mapping,
)
from domain_agent_server_ingress.distribution import VERSION


def command_policy(
    home: Path,
    handle: str,
    argv: list[str],
    *,
    tty: bool,
    pipe_stdin: bool = False,
    domain_inputs: bool = False,
    network_access: bool = False,
    wake_queue: Path | None = None,
) -> Message:
    """Use an app-owned policy rooted at the grant. Never forward host environment values."""
    root = home.as_uri()
    entries: list[Message] = [
        {"path": {"type": "special", "value": {"kind": "minimal"}}, "access": "read"},
        {"path": {"type": "path", "path": root}, "access": "read"},
    ]
    if domain_inputs:
        if home.parent != Path("/home") or home.name == "..":
            raise ProtocolError
        inputs = Path("/run/domain-inputs") / home.name
        entries.append({"path": {"type": "path", "path": inputs.as_uri()}, "access": "read"})
    if wake_queue:
        entries.append({"path": {"type": "path", "path": wake_queue.as_uri()}, "access": "write"})
    return {
        "processId": handle,
        "argv": argv,
        "cwd": root,
        "env": {},
        "tty": tty,
        "pipeStdin": pipe_stdin,
        "arg0": None,
        "envPolicy": {
            "inherit": "all",
            "ignoreDefaultExcludes": False,
            "exclude": ["BASH_ENV", "ENV"],
            "set": {"HOME": str(home)},
            "includeOnly": [],
        },
        "sandbox": {
            "permissions": {
                "type": "managed",
                "file_system": {
                    "type": "restricted",
                    "entries": entries,
                },
                "network": "enabled" if network_access else "restricted",
            },
            "cwd": root,
            "workspaceRoots": [root],
            "userHomeDir": root,
            "temporaryDirectories": [],
            "windowsSandboxLevel": "disabled",
            "useLegacyLandlock": False,
        },
    }


def admit(
    home: Path, params: Message, *, network_access: bool = False, wake_queue: Path | None = None
) -> Message:
    handle, argv, tty = params.get("processId"), params.get("argv"), params.get("tty")
    sandbox = mapping(params.get("sandbox"))
    permissions = mapping(sandbox.get("permissions"))
    if (
        not isinstance(handle, str)
        or not 0 < len(handle) <= 128
        or not isinstance(argv, list)
        or not argv
        or not all(isinstance(x, str) and "\x00" not in x for x in cast(list[object], argv))
        or argv[0] not in ("/bin/bash", "/usr/bin/bash", "/bin/sh", "/usr/bin/sh")
        or type(tty) is not bool
        or type(params.get("pipeStdin")) is not bool
        or (tty and params["pipeStdin"] is True)
        or params.get("arg0") is not None
        or params.get("managedNetwork") is not None
        or params.get("enforceManagedNetwork") is not False
        or params.get("cwd") != home.as_uri()
        or sandbox.get("cwd") != home.as_uri()
        or sandbox.get("workspaceRoots") != [home.as_uri()]
        or permissions.get("type") != "managed"
        or permissions.get("network") != ("enabled" if network_access else "restricted")
        or mapping(permissions.get("file_system")).get("type") != "restricted"
    ):
        raise ProtocolError
    if wake_queue:
        entries = mapping(permissions["file_system"]).get("entries")
        if not isinstance(entries, list) or {
            "path": {"type": "path", "path": wake_queue.as_uri()},
            "access": "write",
        } not in cast(list[object], entries):
            raise ProtocolError
    return command_policy(
        home,
        handle,
        cast(list[str], argv),
        tty=tty,
        pipe_stdin=params["pipeStdin"] is True,
        domain_inputs=True,
        network_access=network_access,
        wake_queue=wake_queue,
    )


def chunk(item: Output) -> Message:
    return {
        "seq": item.seq,
        "stream": item.stream,
        "chunk": base64.b64encode(item.data).decode("ascii"),
    }


def notice(handle: str, event: Event) -> Message:
    params: Message = {"processId": handle, "seq": event.seq}
    if isinstance(event, Output):
        method = "process/output"
        params.update(chunk(event))
    elif isinstance(event, Exited):
        method = "process/exited"
        params.update(exitCode=event.code, sandboxDenied=event.sandbox_denied)
    else:
        method = "process/closed"
    return {"method": method, "params": params}


def replay(guard: Guard, params: Message) -> Message:
    after, limit = params.get("afterSeq"), params.get("maxBytes")
    if after is None:
        after = 0
    if limit is None:
        limit = 2**19
    if type(after) is not int or type(limit) is not int or limit < 0 or after < 0:
        raise ProtocolError
    read = guard.read(after, min(limit, 2**19))
    return {
        "chunks": [chunk(item) for item in read.chunks],
        "nextSeq": read.next_seq,
        "exited": read.exit is not None,
        "exitCode": read.exit.code if read.exit else None,
        "sandboxDenied": read.exit.sandbox_denied if read.exit else False,
        "closed": read.closed,
        "failure": None,
    }


async def relay(user: DomainUser, rules: Redactor, audit: Path) -> None:
    loop = asyncio.get_running_loop()
    source = asyncio.StreamReader(limit=FRAME_LIMIT)
    pipe, _ = await loop.connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(source), sys.stdin.buffer
    )

    def send(message: Message) -> None:
        line = json.dumps(message, allow_nan=False, separators=(",", ":")).encode() + b"\n"
        if len(line) > FRAME_LIMIT:
            raise ProtocolError
        sys.stdout.buffer.write(line)
        sys.stdout.buffer.flush()

    try:
        with closing(Ledger(audit)) as ledger:
            await Environment(user, rules, ledger, send).serve(source)
    finally:
        pipe.close()


class Source(Protocol):
    async def readline(self) -> bytes: ...


class Starts:
    """Exact replay protection for one connection, independent of retained output."""

    def __init__(self) -> None:
        self._db = sqlite3.connect(":memory:", isolation_level=None)
        # Private, lazy pages. Never spill handles to the controller filesystem.
        self._db.execute("PRAGMA page_size=4096")
        self._db.execute("PRAGMA max_page_count=2048")
        self._db.execute("CREATE TABLE starts(id TEXT PRIMARY KEY) WITHOUT ROWID")

    def claim(self, handle: str) -> bool:
        try:
            return (
                self._db.execute("INSERT OR IGNORE INTO starts VALUES(?)", (handle,)).rowcount == 1
            )
        except (sqlite3.Error, UnicodeError):
            return False

    def close(self) -> None:
        self._db.close()


class Environment:
    """One binding. A lost start or interrupted output never admits another start for that ID."""

    def __init__(
        self,
        user: DomainUser,
        rules: Redactor,
        audit: Ledger,
        send: Callable[[Message], None],
        *,
        authorized: Callable[[], bool] | None = None,
    ):
        self.user = user
        self.rules = rules
        self.audit = audit
        self.send = send
        self._authorized = authorized
        self._processes: dict[str, StockProcess] = {}
        self._guards: dict[str, Guard] = {}
        self._active: set[str] = set()
        self._used = False

    def _error(self, number: int, category: str) -> None:
        self.send({"id": number, "error": {"code": -32603, "message": category}})

    async def _start(
        self, number: int, handle: str, params: Message, guard: Guard, operation: Operation
    ) -> None:
        acknowledged = False

        def started() -> None:
            nonlocal acknowledged
            acknowledged = True
            self.send(
                {"id": number, "result": {"processId": handle, "sandboxType": "linuxSeccomp"}}
            )

        def publish(event: Event) -> None:
            self.send(notice(handle, event))

        try:
            service = CommandService()
            async with AsyncExitStack() as transport:
                reader, writer = await transport.enter_async_context(
                    self.user.connect(operation=service)
                )
                process = StockProcess(reader, writer, guard)
                self._processes[handle] = process
                await process.run(
                    VERSION,
                    params,
                    publish,
                    timeout=None,
                    started=started,
                    finish_children=lambda: self.user.finish_children(service),
                    teardown=transport.aclose,
                )
            operation.finish()
        except asyncio.CancelledError:
            operation.interrupted(guard.abort())
            raise
        except Exception:
            failure = guard.abort()
            operation.interrupted(failure)
            if acknowledged:
                # Stop this transport. A synthetic successful EOF would expose an uncertain result.
                raise failure from None
            self._error(number, "OUTPUT_INCOMPLETE")
        finally:
            self._processes.pop(handle, None)
            self._active.discard(handle)

    def _request(self, group: asyncio.TaskGroup, starts: Starts, message: Message) -> None:
        number = message.get("id")
        if type(number) is not int or not isinstance(message.get("method"), str):
            raise ProtocolError
        method = message["method"]
        if method in ("environment/status", "environment/info"):
            if message.get("params") is not None or set(message) - {"id", "method", "params"}:
                raise ProtocolError
            self.send(
                {
                    "id": number,
                    "result": self._info if method == "environment/info" else {"status": "ready"},
                }
            )
            return
        params = mapping(message.get("params"))
        handle = params.get("processId")
        if method == "process/start" and isinstance(handle, str):
            if (self._authorized is not None and not self._authorized()) or len(self._active) >= 4:
                self._error(number, "START_REFUSED")
                return
            try:
                admitted = admit(
                    self.user.home,
                    params,
                    network_access=self.user.network_access,
                    wake_queue=self.user.wake_queue,
                )
            except ProtocolError:
                self._error(number, "POLICY_REFUSED")
                return
            if not starts.claim(handle):
                self._error(number, "START_REFUSED")
                return
            if len(self._guards) >= 8:
                oldest = next(key for key in self._guards if key not in self._active)
                del self._guards[oldest]
            try:
                operation = self.audit.begin(self.user.identity)
            except Exception:
                self._error(number, "AUDIT_UNAVAILABLE")
                return
            guard = Guard(
                self.rules,
                operation.record,
                tty=admitted["tty"] is True,
            )
            self._guards[handle] = guard
            self._active.add(handle)
            group.create_task(self._start(number, handle, admitted, guard, operation))
            return
        if method in ("process/write", "process/signal", "process/terminate") and isinstance(
            handle, str
        ):
            process = self._processes.get(handle)
            # Cleanup must remain possible once the operator has stopped the turn.
            if (
                process is not None
                and (method != "process/write" or self._authorized is None or self._authorized())
                and process.control(
                    method, params, lambda value: self.send({"id": number, "result": value})
                )
            ):
                return
            self._error(number, "REQUEST_REFUSED")
            return
        if method == "process/read" and isinstance(handle, str) and handle in self._guards:
            try:
                reply = replay(self._guards[handle], params)
            except (HistoryUnavailable, Incomplete, ProtocolError):
                self._error(number, "OUTPUT_INCOMPLETE")
                return
            self.send({"id": number, "result": reply})
            return
        self._error(number, "REQUEST_REFUSED")

    async def serve(self, source: Source) -> None:
        if self._used:
            raise ProtocolError
        self._used = True
        async with asyncio.timeout(20):
            first = frame(await source.readline())
            number = first.get("id")
            if (
                type(number) is not int
                or first.get("method") != "initialize"
                or mapping(first.get("params")).get("resumeSessionId") is not None
            ):
                raise ProtocolError
            async with self.user.connect() as (reader, writer):
                hello = await Executor(reader, writer).initialize(VERSION)
                info = mapping(hello.get("environmentInfo"))
                root = self.user.home.as_uri()
                if (
                    info.get("cwd") != root
                    or info.get("userHomeDir") != root
                    or info.get("platformOs") != "linux"
                ):
                    raise ProtocolError
            self._info = info
            self.send({"id": number, "result": hello})
            ready = frame(await source.readline())
            if ready.get("method") != "initialized" or "id" in ready:
                raise ProtocolError
        with closing(Starts()) as starts:
            async with asyncio.TaskGroup() as group:
                while line := await source.readline():
                    self._request(group, starts, frame(line))
                if self._active:
                    raise ProtocolError
