"""Check the publication boundary independently of any executor installation."""

import pytest

from domain_agent_server.execution import (
    Audit,
    Closed,
    Event,
    Exited,
    Guard,
    HistoryUnavailable,
    Incomplete,
    Limits,
    Output,
)
from domain_agent_server.redactor import Redactor

RULES = Redactor([b"abc", b"cde"])


def test_delayed_output_matches_across_exit_and_keeps_other_stream_separate():
    log: list[Audit] = []
    guard = Guard(RULES, log.append, tty=False)
    assert guard.accept(Output(1, "stdout", b"ab")) == ()
    assert guard.accept(Output(2, "stderr", b"cde.")) == ()
    assert guard.accept(Exited(3, 7, False)) == ()
    assert not guard.read().chunks and guard.read().exit is None
    assert not log
    assert guard.accept(Output(4, "stdout", b"cde!")) == (
        Output(1, "stdout", b"**"),
        Output(2, "stderr", b"***."),
        Exited(3, 7, False),
        Output(4, "stdout", b"***!"),
    )
    assert not guard.complete
    assert guard.accept(Closed(5)) == (Closed(5),)
    assert guard.complete
    assert [r.seq for r in log] == [1, 2, 3, 4, 5]
    assert [sum(r.decisions) for r in log] == [2, 3, 0, 3, 0]
    assert guard.read().exit == Exited(3, 7, False)
    assert guard.read().next_seq == 6
    assert guard.read(max_bytes=0).chunks == (Output(1, "stdout", b"**"),)
    assert guard.read(after=1, max_bytes=1).next_seq == 3
    assert guard.read(after=4, max_bytes=0).next_seq == 6
    assert len(log) == 5


def test_exit_is_not_eof():
    log: list[Audit] = []
    guard = Guard(RULES, log.append, tty=True)
    assert not guard.accept(Output(1, "pty", b"ab"))
    assert not guard.accept(Exited(2, 0, False))
    assert guard.accept(Closed(3)) == (Output(1, "pty", b"ab"), Exited(2, 0, False), Closed(3))
    assert log[0].decisions == bytes(2)


@pytest.mark.parametrize("stop", ["deadline", "transport"])
def test_disconnect_discards_prefix_and_keeps_outcome(stop: str):
    log: list[Audit] = []
    guard = Guard(RULES, log.append, tty=False)
    assert not guard.accept(Output(1, "stderr", b"ab"))
    assert not guard.accept(Exited(2, 9, False))
    failure = guard.abort("deadline" if stop == "deadline" else "transport")
    assert failure.observed == Exited(2, 9, False)
    assert not log and failure.reason == stop
    with pytest.raises(Incomplete):
        guard.accept(Closed(3))
    with pytest.raises(Incomplete):
        guard.read()


def test_audit_must_accept_before_delivery():
    def fail(receipt: Audit):
        assert receipt.seq == 1
        raise OSError("synthetic diagnostic")

    guard = Guard(RULES, fail, tty=False)
    with pytest.raises(Incomplete) as error:
        guard.accept(Output(1, "stdout", b"abc!"))
    assert error.value.reason == "audit" and "synthetic" not in str(error.value)
    with pytest.raises(Incomplete):
        guard.read()


def test_delivery_order_and_replay_retention_are_bounded():
    limits = Limits(buffered_bytes=8, buffered_records=2, replay_bytes=10, replay_records=2)
    guard = Guard(RULES, lambda _: None, tty=False, limits=limits)
    for i in range(1, 1001):
        assert guard.accept(Output(i, "stdout", b"abc!")) == (Output(i, "stdout", b"***!"),)
    with pytest.raises(HistoryUnavailable):
        guard.read()
    assert len(guard.read(after=998).chunks) == 2
    assert guard.accept(Output(1001, "stdout", b"a")) == ()
    assert guard.accept(Output(1002, "stderr", b"done")) == ()
    with pytest.raises(Incomplete, match="limit"):
        guard.accept(Output(1003, "stderr", b"more"))


def test_byte_limit_before_publication():
    guard = Guard(RULES, lambda _: None, tty=False, limits=Limits(buffered_bytes=2))
    with pytest.raises(Incomplete, match="limit"):
        guard.accept(Output(1, "stdout", b"abc"))


@pytest.mark.parametrize(
    "event",
    [Output(1, "pty", b"wrong"), Output(2, "stdout", b"gap"), Closed(1), Output(1, "stdout", b"")],
)
def test_protocol_failure_cannot_be_recovered_by_a_later_frame(event: Event):
    guard = Guard(RULES, lambda _: None, tty=False)
    with pytest.raises(Incomplete, match="protocol"):
        guard.accept(event)
    with pytest.raises(Incomplete, match="protocol"):
        guard.accept(Output(1, "stdout", b"x"))
