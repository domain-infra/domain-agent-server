"""Prove ordering and failure behavior against private on-disk databases."""

import asyncio
import random
import sqlite3
import zlib
from collections.abc import Coroutine
from contextlib import closing
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import pytest

from domain_agent_server.audit import AuditUnavailable, Ledger
from domain_agent_server.binding import BindingRefused
from domain_agent_server.execution import Audit, Closed, Exited, Guard, Incomplete, Output
from domain_agent_server.redactor import Redactor

ONE = str(UUID(int=1))
TWO = str(UUID(int=2))


def test_committed_before_publication_survives_restart_without_command_or_output(tmp_path: Path):
    tmp_path.chmod(0o700)
    path = tmp_path / "audit.sqlite3"
    with closing(Ledger(tmp_path)) as first, closing(Ledger(tmp_path)) as observer:
        op = first.begin(ONE)
        guard = Guard(Redactor([b"marker"]), op.record, tty=False)
        assert not guard.accept(Output(1, "stdout", b"synthetic-mark"))
        assert observer.recent(ONE)[0].size == 0
        assert guard.accept(Output(2, "stdout", b"er")) == (
            Output(1, "stdout", b"synthetic-****"),
            Output(2, "stdout", b"**"),
        )
        (summary,) = observer.recent(ONE)
        assert summary.masked == 6 and summary.size == 16
        assert not summary.closed and summary.exit_code is None
        assert guard.accept(Exited(3, 17, True))
        assert guard.accept(Output(4, "stderr", b"late"))
        assert guard.accept(Closed(5))
        assert guard.read().closed
        assert not observer.recent(TWO)
    assert path.stat().st_mode & 0o777 == 0o600
    for raw in [b"synthetic", b"marker", b"****", b"late"]:
        assert raw not in path.read_bytes()
    with closing(Ledger(tmp_path)) as reopened:
        (summary,) = reopened.recent(ONE)
        assert summary.closed and summary.exit_code == 17 and summary.sandbox_denied
        assert summary.failure is None and summary.size == 20 and summary.masked == 6
    with closing(sqlite3.connect(path)) as db:
        flags = [
            zlib.decompress(row[0])
            for row in db.execute("SELECT flags FROM decisions ORDER BY seq")
        ]
    assert flags == [bytes(10) + bytes([1]) * 4, bytes([1]) * 2, b"", bytes(4), b""]


def test_unconfirmed_exit_behind_prefix_is_preserved_on_failure(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Ledger(tmp_path)) as ledger:
        op = ledger.begin(ONE)
        guard = Guard(Redactor([b"abc"]), op.record, tty=True)
        assert not guard.accept(Output(1, "pty", b"ab"))
        assert not guard.accept(Exited(2, 9, False))
        op.interrupted(guard.abort("transport"))
        op.interrupted(guard.abort("deadline"))
        with pytest.raises(Incomplete):
            guard.read()
    with closing(Ledger(tmp_path)) as ledger:
        (summary,) = ledger.recent(ONE)
        assert summary.exit_code == 9 and summary.sandbox_denied is False
        assert summary.size == 0 and summary.failure == "transport" and not summary.closed


def test_crash_and_fresh_operation_have_different_generations(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Ledger(tmp_path)) as ledger:
        op = ledger.begin(ONE)
        op.record(Audit(1, None, b"", 0, False, False))
    with closing(Ledger(tmp_path)) as ledger:
        new = ledger.begin(ONE)
        assert new.number != op.number
        new.record(Audit(1, None, b"", 5, False, False))
        new.record(Audit(2, None, b"", None, True))
        completed, uncertain = ledger.recent(ONE)
        assert completed.closed and not uncertain.closed
        assert uncertain.exit_code == 0 and uncertain.failure is None
        assert ledger.recent(ONE, 1) == [completed]


def test_full_database_stops_publication_and_rolls_back_partial_decisions(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Ledger(tmp_path, capacity=65536)) as ledger:
        op = ledger.begin(ONE)
        guard = Guard(Redactor([b"X"]), op.record, tty=False)
        assert guard.accept(Output(1, "stdout", b"abc"))
        # An incompressible bitmap needs more than this bounded allocation.
        block = random.Random(712).randbytes(2**17)
        data = b"".join(
            b"X" if value & (1 << bit) else b"." for value in block for bit in range(8)
        )
        with pytest.raises(Incomplete) as error:
            guard.accept(Output(2, "stdout", data))
        assert error.value.reason == "audit"
        with pytest.raises(Incomplete):
            guard.read()
        op.interrupted(error.value)
    assert (tmp_path / "audit.sqlite3").stat().st_size <= 65536
    with closing(Ledger(tmp_path, capacity=65536)) as ledger:
        (summary,) = ledger.recent(ONE)
        assert summary.failure == "audit" and summary.size == 3 and not summary.closed


@pytest.mark.parametrize(
    "invalid",
    [
        Audit(1, "stdout", b"bad", None, False),
        Audit(1, "stdout", b"", None, False),
        Audit(1, None, b"", None, True),
        Audit(1, None, b"", 0, False),
        Audit(2, None, b"", 0, False, False),
    ],
)
def test_invalid_metadata_cannot_be_committed(tmp_path: Path, invalid: Audit):
    tmp_path.chmod(0o700)
    with closing(Ledger(tmp_path)) as ledger:
        op = ledger.begin(ONE)
        with pytest.raises(AuditUnavailable):
            op.record(invalid)
        assert ledger.recent(ONE)[0].size == 0


def test_refuse_untrusted_database_and_bad_limits(tmp_path: Path):
    tmp_path.chmod(0o755)
    with pytest.raises(BindingRefused):
        Ledger(tmp_path)
    tmp_path.chmod(0o700)
    with pytest.raises(AuditUnavailable):
        Ledger(tmp_path, capacity=1)
    db = tmp_path / "audit.sqlite3"
    db.symlink_to(tmp_path / "elsewhere")
    with pytest.raises(OSError):
        Ledger(tmp_path)
    assert not (tmp_path / "elsewhere").exists()


def flags(seed: int) -> bytes:
    return random.Random(seed).randbytes(32768).translate(bytes(i & 1 for i in range(256)))


def complete(ledger: Ledger, seed: int) -> int:
    op = ledger.begin(ONE)
    op.record(Audit(1, "stdout", flags(seed), None, False))
    op.record(Audit(2, None, b"", 0, False, False))
    op.record(Audit(3, None, b"", None, True))
    op.finish()
    return op.number


def test_automatic_rotation_preserves_open_uncertain_and_unreleased_evidence(tmp_path: Path):
    tmp_path.chmod(0o700)
    capacity = 131072
    with (
        closing(Ledger(tmp_path, capacity=capacity)) as writer,
        closing(Ledger(tmp_path, capacity=capacity)) as other,
    ):
        active = writer.begin(TWO)
        active.record(Audit(1, "stdout", b"\x01", None, False))
        with pytest.raises(AuditUnavailable):
            active.finish()
        interrupted = writer.begin(TWO)
        interrupted.record(Audit(1, None, b"", 1, False, False))
        interrupted.record(Audit(2, None, b"", None, True))
        interrupted.interrupted(Incomplete("transport", None))
        with pytest.raises(AuditUnavailable):
            interrupted.finish()
        pending = writer.begin(TWO)
        pending.record(Audit(1, None, b"", 0, False, False))
        pending.record(Audit(2, None, b"", None, True))
        assert not other.rotate()
        numbers = [complete(other, index) for index in range(100)]
        assert numbers == list(range(numbers[0], numbers[0] + 100))
        assert other.usage().used <= capacity
        summaries = other.recent(ONE, 100)
        assert summaries[0].operation == numbers[-1]
        assert len(summaries) < len(numbers) and summaries[-1].operation > numbers[0]
        active.record(Audit(2, None, b"", 0, False, False))
        active.record(Audit(3, None, b"", None, True))
        active.finish()
        protected = other.recent(TWO)
        assert [row.operation for row in protected] == [
            pending.number,
            interrupted.number,
            active.number,
        ]
        assert protected[1].failure == "transport" and protected[2].masked == 1
    with closing(Ledger(tmp_path, capacity=capacity)) as reopened:
        assert reopened.recent(TWO) == protected
        assert reopened.begin(TWO).number > numbers[-1]
    with closing(sqlite3.connect(tmp_path / "audit.sqlite3")) as db:
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert not db.execute(
            "SELECT 1 FROM decisions WHERE operation=?", (numbers[0],)
        ).fetchall()
    assert (tmp_path / "audit.sqlite3").stat().st_size <= capacity


def test_rotation_uses_completion_order_and_preserves_replay(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Ledger(tmp_path, capacity=131072)) as ledger:
        slow = ledger.begin(TWO)
        op = ledger.begin(ONE)
        guard = Guard(Redactor([b"abc"]), op.record, tty=False)
        guard.accept(Output(1, "stdout", b"abc"))
        guard.accept(Exited(2, 0, False))
        guard.accept(Closed(3))
        op.finish()
        slow.record(Audit(1, None, b"", 0, False, False))
        slow.record(Audit(2, None, b"", None, True))
        slow.finish()
        last = ledger.begin(ONE)
        for n in range(1, 32):
            if ledger.usage().pressure:
                break
            last.record(Audit(n, "stdout", flags(n), None, False))
        assert ledger.usage().pressure
        with patch("domain_agent_server.audit.ROTATION_BATCH", 1):
            assert ledger.rotate() == 1
        assert ledger.recent(TWO)[0].operation == slow.number
        assert [r.operation for r in ledger.recent(ONE)] == [last.number]
        assert guard.read().closed and guard.read().chunks == (Output(1, "stdout", b"***"),)
        assert ledger.rotate() <= 1
        assert ledger.rotate() == 0 and ledger.recent(ONE)[0].operation == last.number


def test_fault_during_rotation_rolls_back_whole_operation(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Ledger(tmp_path, capacity=131072)) as ledger:
        for n in range(32):
            complete(ledger, n)
            if ledger.usage().pressure:
                break
        assert ledger.usage().pressure
        before = ledger.recent(ONE, 100)
        with closing(sqlite3.connect(tmp_path / "audit.sqlite3")) as db:
            db.execute("""CREATE TRIGGER block BEFORE DELETE ON operations
                BEGIN SELECT RAISE(ABORT, 'synthetic'); END""")
            with pytest.raises(sqlite3.IntegrityError):
                ledger.rotate()
            assert ledger.recent(ONE, 100) == before
            db.execute("DROP TRIGGER block")
        assert ledger.rotate() > 0
        assert ledger.recent(ONE)[0] == before[0]


def test_monitor_reports_only_state_transitions_and_recovers(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    from domain_agent_server import controller
    from domain_agent_server.audit import maintain

    tmp_path.chmod(0o700)
    assert not maintain(tmp_path)
    stop = asyncio.Event()
    results = iter([False, True, True, OSError("private"), False])

    async def tick(wait: Coroutine[object, object, bool], *, timeout: float) -> None:
        wait.close()
        assert timeout > 0
        if do.call_count == 5:
            stop.set()

    with (
        patch.object(controller, "maintain_audit", side_effect=results) as do,
        patch.object(
            controller,
            "maintain_uploads",
            side_effect=[OSError("hidden"), False, False, True, False],
        ),
        patch.object(controller.asyncio, "wait_for", side_effect=tick),
    ):
        asyncio.run(controller.watch_storage(tmp_path, stop))
    assert capsys.readouterr().err.splitlines() == [
        "Upload storage unavailable",
        "Audit storage pressure",
        "Upload storage ready",
        "Audit storage unavailable",
        "Upload storage pressure",
        "Audit storage ready",
        "Upload storage ready",
    ]
