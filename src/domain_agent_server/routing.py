"""Correlate responses and turn traffic on one private stock stream."""

import asyncio
import sys
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field

from domain_agent_server.stock import FRAME_LIMIT, Message, ProtocolError, frame, mapping


@dataclass
class Request:
    starting: str | None
    reply: Message | None = None


@dataclass
class Turn:
    identifier: str
    claimed: bool = False
    ended: bool = False
    queued: int = 0
    retained: int = 0
    events: deque[tuple[int, Message]] = field(default_factory=deque[tuple[int, Message]])
    calls: set[str] = field(default_factory=set[str])
    requests: set[int] = field(default_factory=set[int])

    def reserve(self, number: int, params: Message) -> None:
        key = params.get("callId")
        if (
            params.keys()
            - {
                "tool",
                "threadId",
                "turnId",
                "callId",
                "namespace",
                "arguments",
                "supportedResultFormat",
            }
            or not isinstance(key, str)
            or not 0 < len(key) <= 256
            or key in self.calls
        ):
            raise ProtocolError
        self.requests.add(number)
        self.calls.add(key)
        self.retained += sys.getsizeof(number) + sys.getsizeof(key)
        if (
            self.retained + sys.getsizeof(self.requests) + sys.getsizeof(self.calls)
            > 4 * FRAME_LIMIT
        ):
            raise ProtocolError

    def push(self, size: int, message: Message) -> None:
        if self.ended or self.queued + size > 4 * FRAME_LIMIT:
            raise ProtocolError
        self.queued += size
        self.events.append((size, message))
        self.ended = message["method"] == "turn/completed"

    def pop(self) -> Message:
        size, event = self.events.popleft()
        self.queued -= size
        return event


class Router:
    """Read only on demand. A blocked tool can leave its turn's events queued."""

    def __init__(self, reader: asyncio.StreamReader, notice: Callable[[Message], None]):
        self.reader = reader
        self._notice = notice
        self.requests: dict[int, Request] = {}
        # Only metadata queries that completed their write may expire locally.
        # Pause new reads of that kind until the outstanding replies arrive.
        self.late: set[int] = set()
        self.turns: dict[str, Turn] = {}
        self._read: asyncio.Task[None] | None = None
        self.failed = False

    def fail(self) -> None:
        self.failed = True
        if self._read and not self._read.done():
            self._read.cancel()

    async def close(self) -> None:
        """Release any shielded read before control drains the child's pipe."""
        self.fail()
        if self._read is not None:
            await asyncio.gather(self._read, return_exceptions=True)

    async def advance(self) -> None:
        # Share exactly one read among current consumers. Never read ahead at idle.
        if self.failed:
            raise ProtocolError
        if self._read is None or self._read.done():
            self._read = asyncio.create_task(self._receive())
        try:
            await asyncio.shield(self._read)
        except asyncio.CancelledError:
            if self.failed:
                raise ProtocolError from None
            raise

    async def _receive(self) -> None:
        try:
            line = await self.reader.readline()
            message = frame(line)
            if "id" in message and "method" not in message:
                self._reply(message)
            else:
                self._event(message, len(line))
        except BaseException:
            self.failed = True
            raise

    def _reply(self, message: Message) -> None:
        number = message.get("id")
        if type(number) is not int:
            raise ProtocolError
        if number in self.late:
            if set(message) not in ({"id", "result"}, {"id", "error"}):
                raise ProtocolError
            self.late.remove(number)
            return
        request = self.requests.get(number)
        if (
            request is None
            or request.reply is not None
            or set(message) not in ({"id", "result"}, {"id", "error"})
        ):
            raise ProtocolError
        if request.starting is not None and "result" in message:
            # Install the route before the next frame, even if the submitter is still draining.
            report = mapping(mapping(message["result"]).get("turn"))
            key = report.get("id")
            if not isinstance(key, str) or not key or request.starting in self.turns:
                raise ProtocolError
            self.turns[request.starting] = Turn(key)
        request.reply = message

    def _event(self, message: Message, size: int) -> None:
        method = message.get("method")
        if not isinstance(method, str):
            raise ProtocolError
        if "id" in message:
            if method != "item/tool/call" or set(message) != {"id", "method", "params"}:
                raise ProtocolError
        else:
            if method == "item/tool/call":
                raise ProtocolError
            self._notice(message)
            if method not in ("item/completed", "turn/completed"):
                return
        params = mapping(message.get("params"))
        thread = params.get("threadId")
        stream = self.turns.get(thread) if isinstance(thread, str) else None
        turn = (
            mapping(params.get("turn")).get("id")
            if method == "turn/completed"
            else params.get("turnId")
        )
        if stream is None or stream.identifier != turn:
            if method == "item/completed":
                return
            raise ProtocolError
        if method == "item/tool/call":
            number = message["id"]
            if type(number) is not int or any(number in t.requests for t in self.turns.values()):
                raise ProtocolError
            stream.reserve(number, params)
        stream.push(size, message)
