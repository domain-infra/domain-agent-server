"""The transport accepts a single ordered stream and corroborates terminal state."""

import asyncio
import json
import sqlite3
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, closing
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

from domain_agent_server.audit import Ledger
from domain_agent_server.binding import CommandService, DomainUser
from domain_agent_server.environment import Environment, command_policy
from domain_agent_server.execution import Audit, Closed, Event, Exited, Guard, Incomplete, Output
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import (
    Message,
    ProtocolError,
    StockProcess,
    frame,
    notification,
    verify_close,
)
from domain_agent_server_ingress.distribution import VERSION

TERMINAL: Message = {
    "chunks": [],
    "exited": True,
    "closed": True,
    "nextSeq": 4,
    "exitCode": 7,
    "sandboxDenied": False,
    "failure": None,
}
OUTPUT: Message = {
    "method": "process/output",
    "params": {"processId": "a", "seq": 1, "stream": "stdout", "chunk": "YWI="},
}


@pytest.mark.parametrize(
    "line", [b"{", b"[]\n", b'{"id":1,"id":1}\n', b'{"params":{"a":0,"a":0}}\n', b"\xff\n"]
)
def test_frame_requires_a_unique_object(line: bytes):
    with pytest.raises(ProtocolError):
        frame(line)


@pytest.mark.parametrize(
    "bad",
    [
        {"seq": True},
        {"seq": 0},
        {"chunk": "YWI= "},
        {"chunk": "YWJ="},
        {"stream": "control"},
        {"processId": "b"},
        {"extra": True},
    ],
)
def test_only_enrolled_process_output(bad: Message):
    assert notification(OUTPUT, "a") == Output(1, "stdout", b"ab")
    params = cast(Message, OUTPUT["params"])
    with pytest.raises(ProtocolError):
        notification({**OUTPUT, "params": {**params, **bad}}, "a")


@pytest.mark.parametrize(
    "bad",
    [
        {"closed": False},
        {"nextSeq": 3},
        {"failure": "diagnostic"},
        {"exitCode": 0},
        {"exited": False},
        {"chunks": [{"seq": 1}]},
        {"sandboxDenied": True},
        {"extra": 0},
    ],
)
def test_bad_final_poll_never_releases_pending_bytes(bad: Message):
    with pytest.raises(ProtocolError):
        verify_close({**TERMINAL, **bad}, Exited(2, 7, False), Closed(3))


class Sink:
    def __init__(self):
        self.requests: list[str] = []
        self.closed = False

    def write(self, line: bytes) -> None:
        self.requests.append(str(frame(line)["method"]))

    async def drain(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True


def responses(
    terminal: Message | None, version: str, home: Path = Path("/home/fixture")
) -> asyncio.StreamReader:
    info: Message = {
        "executorVersion": version,
        "platformOs": "linux",
        "cwd": home.as_uri(),
        "userHomeDir": home.as_uri(),
    }
    reader = asyncio.StreamReader()
    replies: list[Message] = [
        {"id": 1, "result": {"environmentInfo": info}},
        {"id": 2, "result": {"processId": "a", "sandboxType": "linuxSeccomp"}},
        OUTPUT,
        {
            "method": "process/exited",
            "params": {"processId": "a", "seq": 2, "exitCode": 7, "sandboxDenied": False},
        },
        {"method": "process/closed", "params": {"processId": "a", "seq": 3}},
    ]
    if terminal is not None:
        replies.append({"id": 4, "result": terminal})
    for reply in replies:
        reader.feed_data(json.dumps(reply).encode() + b"\n")
    reader.feed_eof()
    return reader


def exercise(
    terminal: Message | None, version: str, accepted: list[Event], audit: list[Audit], sink: Sink
) -> None:
    async def run() -> None:
        reader = responses(terminal, version)
        guard = Guard(Redactor([b"abc"]), audit.append, tty=False)
        process = StockProcess(reader, cast(asyncio.StreamWriter, sink), guard)
        params: Message = {"processId": "a", "sandbox": {"fixture": True}}
        try:
            await process.run("fixture", params, accepted.append, timeout=1)
        finally:
            with pytest.raises(RuntimeError, match="already submitted"):
                await process.run("fixture", params, accepted.append, timeout=1)

    asyncio.run(run())


def test_confirmed_eof_and_no_command_resubmission():
    seen: list[Event] = []
    log: list[Audit] = []
    sink = Sink()
    exercise(TERMINAL, "fixture", seen, log, sink)
    assert seen == [Output(1, "stdout", b"ab"), Exited(2, 7, False), Closed(3)]
    assert sink.closed and sink.requests == [
        "initialize",
        "initialized",
        "process/start",
        "process/read",
    ]


@pytest.mark.parametrize("terminal", [None, {**TERMINAL, "failure": "unknown"}])
def test_failed_final_poll_preserves_observed_exit_without_flushing(terminal: Message | None):
    seen: list[Event] = []
    log: list[Audit] = []
    sink = Sink()
    with pytest.raises(Incomplete) as failure:
        exercise(terminal, "fixture", seen, log, sink)
    assert failure.value.observed == Exited(2, 7, False)
    assert sink.closed and not seen and not log
    assert sink.requests.count("process/start") == 1


def test_wrong_executor_version_never_receives_a_start():
    sink = Sink()
    with pytest.raises(Incomplete):
        exercise(TERMINAL, "other", [], [], sink)
    assert sink.closed and sink.requests == ["initialize"]


@pytest.mark.parametrize("teardown_error", [False, True])
def test_relay_waits_for_transport_teardown_before_audit_rotation(
    tmp_path: Path, teardown_error: bool
):
    tmp_path.chmod(0o700)
    identity = "b0000000-0000-4000-8000-000000000001"
    home = Path("/home") / identity

    async def run(ledger: Ledger, db: sqlite3.Connection) -> None:
        source = asyncio.StreamReader()
        params = command_policy(home, "a", ["/bin/sh", "-c", "true"], tty=False)
        params["enforceManagedNetwork"] = False
        requests: list[Message] = [
            {"id": 1, "method": "initialize", "params": {}},
            {"method": "initialized"},
            {"id": 2, "method": "process/start", "params": params},
        ]
        for req in requests:
            source.feed_data(json.dumps(req).encode() + b"\n")

        def finalized() -> bool:
            return db.execute("SELECT 1 FROM finalized").fetchone() is not None

        @asynccontextmanager
        async def connect(
            *, operation: CommandService | str = "executor"
        ) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
            yield responses(TERMINAL, VERSION, home), cast(asyncio.StreamWriter, Sink())
            if records := ledger.recent(identity):
                assert isinstance(operation, CommandService)
                assert not records[0].closed and not finalized()
                source.feed_eof()
                if teardown_error:
                    raise OSError

        user = SimpleNamespace(
            identity=identity, home=home, connect=connect, network_access=False, wake_queue=None
        )
        delivered: list[Message] = []
        relay = Environment(cast(DomainUser, user), Redactor([b"abc"]), ledger, delivered.append)
        async with asyncio.timeout(2):
            if teardown_error:
                with pytest.raises(ExceptionGroup) as failure:
                    await relay.serve(source)
                assert failure.value.subgroup(Incomplete) is not None
            else:
                await relay.serve(source)
        assert finalized() is not teardown_error
        assert any(m.get("method") == "process/closed" for m in delivered) is not teardown_error
        [result] = ledger.recent(identity)
        assert result.closed is not teardown_error and result.exit_code == 7
        assert result.failure == ("transport" if teardown_error else None)

    with (
        closing(Ledger(tmp_path)) as ledger,
        closing(sqlite3.connect(tmp_path / "audit.sqlite3")) as db,
    ):
        asyncio.run(run(ledger, db))
