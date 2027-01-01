"""Validated, bounded control exchanges with a single owned stock process."""

import asyncio
import base64
import binascii
from collections.abc import Callable

type Message = dict[str, object]
type Reply = Callable[[Message], None]

# Bound waiting for replies, never time spent running a healthy process.
EXCHANGE_SECONDS = 20


def valid_control(method: str, params: Message) -> bool:
    match method:
        case "process/terminate":
            return params.keys() == {"processId"}
        case "process/signal":
            return params.keys() == {"processId", "signal"} and params["signal"] == "interrupt"
        case "process/write":
            key, chunk = params.get("writeId"), params.get("chunk")
            if (
                params.keys() != {"processId", "writeId", "chunk"}
                or not isinstance(key, str)
                or not 0 < len(key) <= 128
                or not isinstance(chunk, str)
            ):
                return False
            try:
                return (
                    base64.b64encode(base64.b64decode(chunk, validate=True)).decode("ascii")
                    == chunk
                )
            except (ValueError, binascii.Error):
                return False
        case _:
            return False


def valid_result(method: str, value: Message) -> bool:
    match method:
        case "process/terminate":
            return value.keys() == {"running"} and type(value["running"]) is bool
        case "process/signal":
            return value == {}
        case "process/write":
            return value.keys() == {"status"} and value["status"] in (
                "accepted",
                "stdinClosed",
                "starting",
                "unknownProcess",
            )
        case _:
            return False


class Controls:
    """The event reader owns all responses, including ones racing process exit."""

    def __init__(self, deadline: asyncio.Timeout):
        self.deadline = deadline
        self._next = 5  # Reserve 1..4 for setup and the final poll.
        self._pending: dict[int, tuple[str, Reply, float]] = {}
        self._closing: float | None = None

    def _update(self) -> None:
        times = [end for _, _, end in self._pending.values()]
        if self._closing is not None:
            times.append(self._closing)
        self.deadline.reschedule(min(times, default=None))

    def submit(self, method: str, params: Message, reply: Reply) -> int | None:
        if (
            self._closing is not None
            or len(self._pending) >= 4
            or not valid_control(method, params)
        ):
            return None
        number = self._next
        self._next += 1
        self._pending[number] = (
            method,
            reply,
            asyncio.get_running_loop().time() + EXCHANGE_SECONDS,
        )
        self._update()
        return number

    def resolve(self, number: int, value: Message) -> None:
        pending = self._pending.pop(number, None)
        if pending is None or not valid_result(pending[0], value):
            raise ValueError
        self._update()
        pending[1](value)

    def closing(self) -> None:
        if self._closing is None:
            self._closing = asyncio.get_running_loop().time() + EXCHANGE_SECONDS
            self._update()

    @property
    def waiting(self) -> bool:
        return bool(self._pending)
