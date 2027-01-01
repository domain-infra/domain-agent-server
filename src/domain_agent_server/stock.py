"""Validated stock executor notifications for one process on an owned connection."""

import asyncio
import base64
import binascii
import json
from collections.abc import Awaitable, Callable
from typing import cast

from domain_agent_server.execution import Closed, Event, Exited, Guard, Incomplete, Output
from domain_agent_server.process_controls import EXCHANGE_SECONDS, Controls, Reply

type Message = dict[str, object]
FRAME_LIMIT = 2**21
TERMINAL_FIELDS = {"closed", "chunks", "nextSeq", "exited", "exitCode", "failure", "sandboxDenied"}


class ProtocolError(ValueError):
    """No executor-provided diagnostic crosses this boundary."""


def fields(items: list[tuple[str, object]]) -> Message:
    value = dict(items)
    if len(value) != len(items):
        raise ProtocolError
    return value


def mapping(value: object) -> Message:
    if not isinstance(value, dict):
        raise ProtocolError
    return cast(Message, value)


def frame(line: bytes) -> Message:
    if len(line) > FRAME_LIMIT or not line.endswith(b"\n"):
        raise ProtocolError
    try:
        return mapping(json.loads(line.decode("utf-8"), object_pairs_hook=fields))
    except (ValueError, RecursionError):
        raise ProtocolError from None


def result(message: Message, identifier: int) -> Message:
    if (
        set(message) != {"id", "result"}
        or type(message["id"]) is not int
        or message["id"] != identifier
    ):
        raise ProtocolError
    return mapping(message["result"])


def notification(message: Message, handle: str) -> Event:
    if set(message) != {"method", "params"}:
        raise ProtocolError
    params = mapping(message["params"])
    seq = params.get("seq")
    if type(seq) is not int or not 0 < seq < 2**64 or params.get("processId") != handle:
        raise ProtocolError
    extra = params.keys() - {"seq", "processId"}
    match message["method"]:
        case "process/closed" if not extra:
            return Closed(seq)
        case "process/exited" if extra == {"exitCode", "sandboxDenied"}:
            code = params["exitCode"]
            denied = params["sandboxDenied"]
            if type(code) is int and type(denied) is bool:
                return Exited(seq, code, denied)
        case "process/output" if extra == {"stream", "chunk"}:
            channel = params["stream"]
            chunk = params["chunk"]
            if channel not in ("stdout", "stderr", "pty") or not isinstance(chunk, str):
                raise ProtocolError
            try:
                data = base64.b64decode(chunk, validate=True)
            except (binascii.Error, ValueError):
                raise ProtocolError from None
            if base64.b64encode(data).decode("ascii") != chunk:
                raise ProtocolError
            return Output(seq, channel, data)
        case _:
            raise ProtocolError
    raise ProtocolError


def verify_close(reply: Message, observed: Exited | None, closed: Closed) -> None:
    """Confirm a final empty poll agrees with both terminal notifications."""
    if (
        observed is None
        or set(reply) != TERMINAL_FIELDS
        or reply["failure"] is not None
        or reply["chunks"] != []
        or reply["closed"] is not True
        or reply["exited"] is not True
        or type(reply["nextSeq"]) is not int
        or reply["nextSeq"] != closed.seq + 1
        or type(reply["exitCode"]) is not int
        or reply["exitCode"] != observed.code
        or reply["sandboxDenied"] is not observed.sandbox_denied
    ):
        raise ProtocolError


class Executor:
    """Bounded stdio framing shared by admitted stock connections."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer

    def _write(self, method: str, params: Message, identifier: int | None = None) -> None:
        request: Message = {"method": method, "params": params}
        if identifier is not None:
            request["id"] = identifier
        line = json.dumps(request, separators=(",", ":"), allow_nan=False).encode() + b"\n"
        if len(line) > FRAME_LIMIT:
            raise ProtocolError
        self.writer.write(line)

    async def _send(self, method: str, params: Message, identifier: int | None = None) -> None:
        self._write(method, params, identifier)
        await self.writer.drain()

    async def _receive(self) -> Message:
        line = await self.reader.readline()
        if not line:
            raise EOFError
        return frame(line)

    async def initialize(self, version: str) -> Message:
        await self._send("initialize", {"clientName": "domain-agent-server"}, 1)
        reply = result(await self._receive(), 1)
        info = mapping(reply.get("environmentInfo"))
        if info.get("executorVersion") != version:
            raise ProtocolError
        await self._send("initialized", {})
        return reply


class StockProcess(Executor):
    """Single-use stream. The caller owns the admitted executor and connection lifetime."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, guard: Guard):
        super().__init__(reader, writer)
        self.guard = guard
        self._used = False
        self._controls: Controls | None = None
        self._handle: str | None = None
        self._interrupted = False
        self._terminal = False

    def control(self, method: str, params: Message, reply: Reply) -> bool:
        if self._controls is None or self._handle != params.get("processId"):
            return False
        number = self._controls.submit(method, params, reply)
        if number is None:
            return False
        # At most four frames in flight. Keep reading output while stock consumes stdin.
        if method == "process/signal" or (
            self._terminal and method == "process/write" and params["chunk"] == "Aw=="
        ):
            # A standalone Ctrl-C on a PTY. Other stdin never selects cleanup.
            self._interrupted = True
        self._write(method, params, number)
        return True

    def _resolve(self, message: Message) -> None:
        number = message.get("id")
        if type(number) is not int or self._controls is None:
            raise ProtocolError
        self._controls.resolve(number, result(message, number))

    async def _run(
        self,
        version: str,
        params: Message,
        emit: Callable[[Event], None],
        started: Callable[[], None] | None,
        exchange: asyncio.Timeout,
        finish_children: Callable[[], Awaitable[None]] | None,
        teardown: Callable[[], Awaitable[None]] | None,
    ) -> None:
        handle = params.get("processId")
        if not isinstance(handle, str) or not handle or not params.get("sandbox"):
            raise ProtocolError
        await self.initialize(version)
        await self._send("process/start", params, 2)
        if result(await self._receive(), 2) != {
            "processId": handle,
            "sandboxType": "linuxSeccomp",
        }:
            raise ProtocolError
        self._terminal = params.get("tty") is True
        self._handle = handle
        self._controls = Controls(exchange)
        exchange.reschedule(None)
        if started is not None:
            started()
        observed = None
        cleanup_at = None
        while True:
            if cleanup_at is None or finish_children is None:
                message = await self._receive()
            elif asyncio.get_running_loop().time() >= cleanup_at:
                # The sandbox can exit before its terminal children. Keep
                # the executor alive for any trailing output and its final poll.
                cleanup_at = None
                await finish_children()
                continue
            else:
                try:
                    async with asyncio.timeout_at(cleanup_at):
                        message = await self._receive()
                except TimeoutError:
                    continue
            if "id" in message:
                self._resolve(message)
                continue
            event = notification(message, handle)
            if isinstance(event, Exited):
                observed = event
                self._controls.closing()
                if self._interrupted and event.code != 0:
                    cleanup_at = asyncio.get_running_loop().time() + 0.25
            if isinstance(event, Closed):
                self._controls.closing()
                while self._controls.waiting:
                    self._resolve(await self._receive())
                await self._send(
                    "process/read",
                    {"processId": handle, "afterSeq": event.seq - 1, "maxBytes": 0, "waitMs": 0},
                    4,
                )
                verify_close(result(await self._receive(), 4), observed, event)
                if teardown is not None:
                    self.writer.close()
                    await teardown()
            for approved in self.guard.accept(event):
                emit(approved)
            if isinstance(event, Closed):
                return

    async def run(
        self,
        version: str,
        params: Message,
        emit: Callable[[Event], None],
        *,
        timeout: float | None,
        started: Callable[[], None] | None = None,
        finish_children: Callable[[], Awaitable[None]] | None = None,
        teardown: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        if self._used:
            raise RuntimeError("Process already submitted")
        self._used = True
        try:
            async with asyncio.timeout(timeout), asyncio.timeout(EXCHANGE_SECONDS) as exchange:
                await self._run(
                    version, params, emit, started, exchange, finish_children, teardown
                )
        except asyncio.CancelledError:
            self.guard.abort()
            raise
        except Incomplete:
            raise
        except TimeoutError:
            raise self.guard.abort("deadline") from None
        except (ProtocolError, ValueError, TypeError, RecursionError):
            raise self.guard.abort("protocol") from None
        except Exception:
            raise self.guard.abort() from None
        finally:
            self._controls = None
            self.writer.close()
