"""Owned stock app-server control channel. Keep it private to the app."""

import asyncio
import json
import os
import stat
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import cast
from uuid import UUID

from domain_agent_server.binding import BindingRefused
from domain_agent_server.outcomes import terminal
from domain_agent_server.routing import Request, Router
from domain_agent_server.stock import FRAME_LIMIT, Message, ProtocolError, mapping, result
from domain_agent_server_ingress.distribution import executable

CLIENT_HOME = "/home/client"


class Refused(Exception):
    """Retain only the stock error code and a fixed local-execution category."""

    def __init__(self, code: int, no_local: bool):
        self.code = code
        self.no_local = no_local
        super().__init__("REQUEST_REFUSED")


METADATA_TIMEOUT = 3


class Channel:
    """Share a single private stock stream. Ambiguous responses stop admission."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        notice: Callable[[Message], None],
    ):
        self._router = Router(reader, notice)
        self._writer = writer
        self._number = 0
        self._agent: str | None = None

    def available(self) -> bool:
        return (
            not self._router.failed
            and not self._router.reader.at_eof()
            and not self._writer.is_closing()
        )

    async def close(self) -> None:
        await self._router.close()

    @staticmethod
    def _frame(message: Message) -> bytes:
        line = json.dumps(message, allow_nan=False, separators=(",", ":")).encode() + b"\n"
        if len(line) > FRAME_LIMIT:
            raise ProtocolError
        return line

    def check_request(self, method: str, params: Message) -> None:
        """Check the complete stock frame before committing an interactive intent."""
        self._frame({"id": self._number + 1, "method": method, "params": params})

    async def _send(self, message: Message) -> None:
        line = self._frame(message)
        if self._router.failed:
            raise ProtocolError
        self._writer.write(line)
        async with asyncio.timeout(10):
            await self._writer.drain()

    async def call(self, method: str, params: Message) -> Message:
        optional = method in ("account/read", "account/rateLimits/read")
        if optional and self._router.late:
            raise Refused(-32000, False)
        sent = False
        starting = None
        if method == "turn/start":
            starting = params.get("threadId")
            if not isinstance(starting, str) or not starting:
                raise ProtocolError
        self._number += 1
        number = self._number
        request = Request(starting)
        self._router.requests[number] = request
        try:
            limit = 90 if method == "thread/guardianReview" else 10
            async with asyncio.timeout(METADATA_TIMEOUT if optional else limit):
                await self._send({"id": number, "method": method, "params": params})
                sent = True
                while request.reply is None:
                    await self._router.advance()
                message = request.reply
                if "error" in message:
                    error = mapping(message["error"])
                    code, text = error.get("code"), error.get("message")
                    if type(code) is not int or not isinstance(text, str):
                        raise ProtocolError
                    raise Refused(
                        code,
                        all(
                            word in text.lower() for word in ("local", "environment", "configured")
                        ),
                    )
                return result(message, number)
        except Refused:
            raise
        except TimeoutError:
            if optional and sent:
                if request.reply is None:
                    self._router.late.add(number)
                raise Refused(-32000, False) from None
            self._router.fail()
            raise
        except BaseException:
            self._router.fail()
            raise
        finally:
            del self._router.requests[number]

    async def require_no_mcp(self, thread: str | None = None) -> None:
        """A tool result can reach the model without passing the process guard."""
        params: Message = {} if thread is None else {"threadId": thread}
        try:
            page = await self.call("mcpServerStatus/list", params)
        except Refused:
            raise BindingRefused from None
        if page not in ({"data": []}, {"data": [], "nextCursor": None}):
            raise BindingRefused

    async def completed(
        self,
        thread: str,
        turn: str,
        *,
        timeout: float | None,
        on_item: Callable[[Message], None] | None = None,
        on_tool: Callable[[Message], Awaitable[Message]] | None = None,
    ) -> Message:
        """Return the correlated terminal result, including failure or interruption."""
        stream = self._router.turns.get(thread)
        if not stream or stream.identifier != turn or stream.claimed:
            self._router.fail()
            raise ProtocolError
        stream.claimed = True
        try:
            async with asyncio.timeout(timeout):
                while True:
                    while not stream.events:
                        await self._router.advance()
                    if self._router.failed:
                        raise ProtocolError
                    message = stream.pop()
                    params = mapping(message["params"])
                    match message["method"]:
                        case "item/tool/call":
                            if on_tool is None:
                                raise ProtocolError
                            if stream.ended:
                                raise ProtocolError
                            result_item = await on_tool(params)
                            if stream.ended:
                                raise ProtocolError
                            await self._send({"id": message["id"], "result": result_item})
                        case "item/completed":
                            if on_item is not None:
                                on_item(mapping(params.get("item")))
                        case "turn/completed":
                            return terminal(mapping(params.get("turn")))
                        case _:
                            raise ProtocolError
        except BaseException:
            self._router.fail()
            raise
        finally:
            del self._router.turns[thread]

    async def initialize(self, home: Path) -> None:
        reply = await self.call(
            "initialize",
            {
                "clientInfo": {"name": "domain-agent-server", "version": "0.1.0"},
                "capabilities": {"experimentalApi": True},
            },
        )
        if reply.get("codexHome") != str(home / ".codex") or reply.get("platformOs") != "linux":
            raise ProtocolError
        agent = reply.get("userAgent")
        if (
            reply.get("platformFamily") != "unix"
            or not isinstance(agent, str)
            or not agent
            or not agent.isprintable()
            or len(agent) > 512
            or str(home) in agent
        ):
            raise ProtocolError
        await self._send({"method": "initialized", "params": {}})
        self._agent = agent

    def client_info(self) -> Message:
        """Project the validated stock identity without exposing the controller home."""
        if self._agent is None:
            raise ProtocolError
        return {
            "userAgent": self._agent,
            "platformFamily": "unix",
            "platformOs": "linux",
            "codexHome": CLIENT_HOME + "/.codex",
        }


async def catalog(
    channel: Channel, *, hidden: bool = False, page_size: int = 100
) -> list[Message]:
    """Keep every stock model and field. Stop on repeated IDs or pagination cycles."""
    if type(page_size) is not int or page_size < 1:
        raise ValueError("Invalid page size")
    models: list[Message] = []
    identifiers: set[str] = set()
    cursors: set[str] = set()
    params: Message = {"includeHidden": hidden, "limit": page_size}
    while True:
        page = await channel.call("model/list", params)
        data = page.get("data")
        if not isinstance(data, list) or "nextCursor" not in page:
            raise ProtocolError
        for entry in cast(list[object], data):
            model = mapping(entry)
            name = model.get("id")
            if not isinstance(name, str) or not name or name in identifiers:
                raise ProtocolError
            identifiers.add(name)
            models.append(model)
        cursor = page["nextCursor"]
        if cursor is None:
            return models
        if not isinstance(cursor, str) or not cursor or not data or cursor in cursors:
            raise ProtocolError
        cursors.add(cursor)
        params["cursor"] = cursor


@dataclass(frozen=True)
class Launcher:
    """App-owned program arguments. Never populate from client input."""

    identity: str
    program: Path
    args: tuple[str, ...]


def policy_for(launchers: tuple[Launcher, ...] = ()) -> bytes:
    config = "include_local = false\n"
    known: set[str] = set()
    for launcher in launchers:
        if (
            str(UUID(launcher.identity)) != launcher.identity
            or launcher.identity in known
            or not launcher.program.is_absolute()
        ):
            raise ValueError("Untrusted launcher")
        known.add(launcher.identity)
        config += "[[environments]]\n"
        config += f'id = "{launcher.identity}"\n'
        config += "program = " + json.dumps(str(launcher.program), ensure_ascii=False) + "\n"
        config += "args = " + json.dumps(launcher.args, ensure_ascii=False) + "\n"
    return config.encode()


def check_home(home: Path, launchers: tuple[Launcher, ...] = ()) -> None:
    state = home / ".codex"
    if not home.is_absolute() or home.resolve(strict=True) != home:
        raise ValueError("Untrusted home")
    for directory in (home, state):
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("Untrusted home")
    policy = state / "environments.toml"
    info = policy.lstat()
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_mode & 0o022
        or info.st_uid not in (0, os.geteuid())
    ):
        raise ValueError("Untrusted policy")
    if policy.read_bytes() != policy_for(launchers):
        raise ValueError("External execution required")


@asynccontextmanager
async def control(
    package: Path,
    home: Path,
    notice: Callable[[Message], None],
    *,
    launchers: tuple[Launcher, ...] = (),
) -> AsyncGenerator[Channel, None]:
    """Start one private service with its own home. Never attach to a shared socket."""
    if os.geteuid() == 0:
        raise ValueError("Dedicated app user required")
    check_home(home, launchers)
    binary = executable(package)
    proc = await asyncio.create_subprocess_exec(
        str(binary),
        "app-server",
        "--listen",
        "stdio://",
        cwd=home,
        env={
            "HOME": str(home),
            "CODEX_HOME": str(home / ".codex"),
            "LANG": "C.UTF-8",
            "PATH": "/usr/bin:/bin",
        },
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        limit=FRAME_LIMIT,
    )
    try:
        if proc.stdout is None or proc.stdin is None:
            raise RuntimeError("Missing control pipe")
        channel = Channel(proc.stdout, proc.stdin, notice)
        try:
            await channel.initialize(home)
            await channel.require_no_mcp()
            yield channel
        finally:
            await channel.close()
    finally:
        if proc.stdin is not None:
            proc.stdin.close()
        try:
            async with asyncio.timeout(8):
                if proc.stdout is not None:
                    while await proc.stdout.read(65536):
                        pass
                status = await proc.wait()
        except BaseException:
            if proc.returncode is None:
                proc.kill()
            await proc.wait()
            raise
        if status != 0:
            raise RuntimeError("Stock shutdown failed")
