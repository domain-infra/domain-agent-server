"""One stock process. Only ordered, audited output may cross this boundary."""

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from domain_agent_server.redactor import OutputStream, Redactor

type Channel = Literal["stdout", "stderr", "pty"]
type Failure = Literal["protocol", "limit", "audit", "transport", "deadline"]


@dataclass(frozen=True, slots=True)
class Output:
    seq: int
    stream: Channel
    data: bytes = field(repr=False)


@dataclass(frozen=True, slots=True)
class Exited:
    seq: int
    code: int
    sandbox_denied: bool


@dataclass(frozen=True, slots=True)
class Closed:
    seq: int


type Event = Output | Exited | Closed


@dataclass(frozen=True, slots=True)
class Audit:
    """Source sequence and literal decisions. No command, input or output bytes."""

    seq: int
    stream: Channel | None
    decisions: bytes = field(repr=False)
    exit_code: int | None
    closed: bool
    sandbox_denied: bool | None = None


@dataclass(frozen=True)
class Read:
    chunks: tuple[Output, ...]
    next_seq: int
    exit: Exited | None
    closed: bool


class Incomplete(Exception):
    """Actions may already have happened. The caller must not retry the command."""

    def __init__(self, reason: Failure, observed: Exited | None):
        self.reason = reason
        self.observed = observed
        super().__init__("OUTPUT_INCOMPLETE", reason)


class HistoryUnavailable(Exception):
    """Requested output has left the bounded replay window."""


@dataclass(slots=True)
class _Pending:
    seq: int
    stream: Channel
    size: int
    data: bytearray = field(default_factory=bytearray, repr=False)
    decisions: bytearray = field(default_factory=bytearray, repr=False)


@dataclass(frozen=True)
class Limits:
    buffered_bytes: int = 2**20
    buffered_records: int = 512
    replay_bytes: int = 4 * 2**20
    replay_records: int = 4096

    def __post_init__(self) -> None:
        for value in (
            self.buffered_bytes,
            self.buffered_records,
            self.replay_bytes,
            self.replay_records,
        ):
            if type(value) is not int or value < 1:
                raise ValueError("Invalid execution limits")
        if self.replay_bytes < self.buffered_bytes:
            raise ValueError("Replay must hold a complete delivery")


class Guard:
    """Use independent matchers for native channels and one publication order."""

    def __init__(
        self,
        rules: Redactor,
        audit: Callable[[Audit], None],
        *,
        tty: bool,
        limits: Limits = Limits(),
    ):
        self._limits = limits
        self._audit = audit
        channels: tuple[Channel, ...] = ("pty",) if tty else ("stdout", "stderr")
        self._matchers: dict[Channel, OutputStream] = {c: rules.stream() for c in channels}
        self._queues: dict[Channel, deque[_Pending]] = {c: deque() for c in channels}
        self._pending: deque[_Pending | Exited | Closed] = deque()
        self._size = 0
        self._window: deque[Output] = deque()
        self._stored = 0
        self._discarded = 0
        self._source = 0
        self._frontier = 0
        self._observed: Exited | None = None
        self._published: Exited | None = None
        self._failure: Failure | None = None
        self._closed = False

    @property
    def complete(self) -> bool:
        return self._closed and self._failure is None

    def abort(self, reason: Failure = "transport") -> Incomplete:
        if self._failure is None:
            self._failure = reason
            for matcher in self._matchers.values():
                matcher.abort()
            for queue in self._queues.values():
                queue.clear()
            self._pending.clear()
            self._window.clear()
        return Incomplete(self._failure, self._observed)

    def _distribute(self, channel: Channel, committed: tuple[bytes, bytes]) -> None:
        data, flags = committed
        queue = self._queues[channel]
        offset = 0
        while offset < len(data):
            part = queue[0]
            end = min(len(data), offset + part.size - len(part.data))
            part.data.extend(data[offset:end])
            part.decisions.extend(flags[offset:end])
            offset = end
            if len(part.data) == part.size:
                queue.popleft()

    def _queue(self, event: Event) -> None:
        if self._closed or type(event.seq) is not int or event.seq != self._source + 1:
            raise self.abort("protocol")
        if len(self._pending) >= self._limits.buffered_records:
            raise self.abort("limit")
        self._source = event.seq
        if isinstance(event, Output):
            if event.stream not in self._queues or not event.data:
                raise self.abort("protocol")
            self._size += len(event.data)
            if self._size > self._limits.buffered_bytes:
                raise self.abort("limit")
            fragment = _Pending(event.seq, event.stream, len(event.data))
            self._pending.append(fragment)
            self._queues[event.stream].append(fragment)
            self._distribute(event.stream, self._matchers[event.stream].feed(event.data))
        elif isinstance(event, Exited):
            if (
                self._observed is not None
                or type(event.code) is not int
                or type(event.sandbox_denied) is not bool
            ):
                raise self.abort("protocol")
            self._observed = event
            self._pending.append(event)
        else:
            if self._observed is None:
                raise self.abort("protocol")
            for channel, matcher in self._matchers.items():
                self._distribute(channel, matcher.finish())
            self._pending.append(event)

    def _retain(self, output: Output) -> None:
        self._window.append(output)
        self._stored += len(output.data)
        while (
            self._stored > self._limits.replay_bytes
            or len(self._window) > self._limits.replay_records
        ):
            old = self._window.popleft()
            self._discarded = old.seq
            self._stored -= len(old.data)

    def accept(self, event: Event) -> tuple[Event, ...]:
        """An exit is observable before EOF. A closed notification finishes all streams."""
        if self._failure:
            raise self.abort(self._failure)
        self._queue(event)
        ready: list[Event] = []
        while self._pending:
            part = self._pending[0]
            delivery: Event
            if isinstance(part, _Pending):
                if len(part.data) != part.size:
                    break
                delivery = Output(part.seq, part.stream, bytes(part.data))
                receipt = Audit(part.seq, part.stream, bytes(part.decisions), None, False)
            else:
                delivery = part
                receipt = Audit(
                    part.seq,
                    None,
                    b"",
                    part.code if isinstance(part, Exited) else None,
                    isinstance(part, Closed),
                    part.sandbox_denied if isinstance(part, Exited) else None,
                )
            try:
                self._audit(receipt)
            except Exception:
                raise self.abort("audit") from None
            self._pending.popleft()
            if isinstance(delivery, Output):
                self._size -= len(delivery.data)
                self._retain(delivery)
            elif isinstance(delivery, Exited):
                self._published = delivery
            else:
                self._closed = True
            self._frontier = part.seq
            ready.append(delivery)
        return tuple(ready)

    def read(self, after: int = 0, max_bytes: int | None = None) -> Read:
        """Use only approved chunks. A small budget admits the first complete chunk."""
        if self._failure:
            raise self.abort(self._failure)
        if (
            type(after) is not int
            or after < 0
            or (max_bytes is not None and (type(max_bytes) is not int or max_bytes < 0))
        ):
            raise ValueError("Invalid read")
        if after < self._discarded:
            raise HistoryUnavailable
        chunks: list[Output] = []
        size = 0
        for item in self._window:
            if item.seq <= after:
                continue
            if chunks and max_bytes is not None and size + len(item.data) > max_bytes:
                break
            chunks.append(item)
            size += len(item.data)
        cursor = chunks[-1].seq + 1 if chunks and max_bytes is not None else self._frontier + 1
        return Read(tuple(chunks), cursor, self._published, self.complete)
