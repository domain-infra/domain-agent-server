"""Bounded, app-private source decisions. Store no commands, stream bytes or protocol IDs."""

import sqlite3
import time
import zlib
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from domain_agent_server.execution import Audit, Incomplete
from domain_agent_server.state import Usage, bound, database, transaction

CAPACITY = 64 * 1024 * 1024
ROTATION_BATCH = 32

_SCHEMA = """
CREATE TABLE IF NOT EXISTS operations (
    operation INTEGER PRIMARY KEY,
    identity TEXT NOT NULL,
    started_ns INTEGER NOT NULL,
    exit_code INTEGER,
    sandbox_denied INTEGER CHECK(sandbox_denied IN (0,1)),
    closed INTEGER NOT NULL DEFAULT 0 CHECK(closed IN (0,1)),
    failure TEXT CHECK(failure IN ('protocol','limit','audit','transport','deadline'))
) STRICT;
CREATE INDEX IF NOT EXISTS by_user ON operations(identity,operation);
CREATE TABLE IF NOT EXISTS decisions (
    operation INTEGER NOT NULL REFERENCES operations(operation),
    seq INTEGER NOT NULL,
    stream TEXT CHECK(stream IN ('stdout','stderr','pty')),
    length INTEGER NOT NULL,
    masked INTEGER NOT NULL,
    flags BLOB NOT NULL,
    PRIMARY KEY(operation,seq)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS finalized (
    position INTEGER PRIMARY KEY,
    operation INTEGER UNIQUE NOT NULL REFERENCES operations(operation) ON DELETE CASCADE
) STRICT;
"""


class AuditUnavailable(Exception):
    """Publication must stop if persistence is uncertain."""


@dataclass(frozen=True)
class Summary:
    operation: int
    closed: bool
    exit_code: int | None
    sandbox_denied: bool | None
    failure: str | None
    size: int
    masked: int


class Operation:
    def __init__(self, db: sqlite3.Connection, number: int):
        self._db = db
        self.number = number
        self._next = 1
        self._exited = False
        self._closed = False
        self._failed = False

    def record(self, receipt: Audit) -> None:
        flags = receipt.decisions
        if (
            self._failed
            or self._closed
            or receipt.seq != self._next
            or type(receipt.seq) is not int
            or type(receipt.closed) is not bool
            or len(flags) > 2**20
            or flags.count(0) + flags.count(1) != len(flags)
        ):
            raise AuditUnavailable
        if receipt.stream is not None:
            if (
                not flags
                or receipt.closed
                or receipt.exit_code is not None
                or receipt.sandbox_denied is not None
            ):
                raise AuditUnavailable
        elif flags:
            raise AuditUnavailable
        elif receipt.closed:
            if (
                not self._exited
                or receipt.exit_code is not None
                or receipt.sandbox_denied is not None
            ):
                raise AuditUnavailable
        elif (
            self._exited
            or type(receipt.exit_code) is not int
            or type(receipt.sandbox_denied) is not bool
        ):
            raise AuditUnavailable

        with transaction(self._db):
            self._db.execute(
                "INSERT INTO decisions VALUES(?,?,?,?,?,?)",
                (
                    self.number,
                    receipt.seq,
                    receipt.stream,
                    len(flags),
                    flags.count(1),
                    zlib.compress(flags),
                ),
            )
            if receipt.stream is None:
                if receipt.closed:
                    self._db.execute(
                        "UPDATE operations SET closed=1 WHERE operation=?", (self.number,)
                    )
                else:
                    self._db.execute(
                        "UPDATE operations SET exit_code=?,sandbox_denied=? WHERE operation=?",
                        (receipt.exit_code, receipt.sandbox_denied, self.number),
                    )
        self._next += 1
        self._exited |= receipt.exit_code is not None
        self._closed = receipt.closed

    def finish(self) -> None:
        """Only successful transport teardown releases the source evidence for rotation."""
        if self._failed or not self._closed:
            raise AuditUnavailable
        with transaction(self._db):
            inserted = self._db.execute(
                "INSERT INTO finalized(operation) SELECT operation FROM operations "
                "WHERE operation=? AND closed=1 AND failure IS NULL",
                (self.number,),
            )
            if inserted.rowcount != 1:
                raise AuditUnavailable

    def interrupted(self, failure: Incomplete) -> None:
        """Record even an observed exit still queued behind undecided output."""
        if self._failed:
            return
        self._failed = True
        seen = failure.observed
        self._db.execute(
            "UPDATE operations SET failure=?,exit_code=coalesce(exit_code,?),"
            "sandbox_denied=coalesce(sandbox_denied,?) WHERE operation=?",
            (
                failure.reason,
                seen.code if seen else None,
                seen.sandbox_denied if seen else None,
                self.number,
            ),
        )


class Ledger:
    """The controller shares one synchronous writer across its executor connections."""

    def __init__(self, root: Path, *, capacity: int = CAPACITY):
        if type(capacity) is not int or not 65536 <= capacity <= CAPACITY:
            raise AuditUnavailable
        self._db = database(root, "audit.sqlite3")
        try:
            db = self._db
            try:
                bound(db, capacity)
            except ValueError:
                raise AuditUnavailable from None
            db.executescript(_SCHEMA)
        except BaseException:
            self._db.close()
            raise

    def close(self) -> None:
        self._db.close()

    def usage(self) -> Usage:
        return Usage.pages(self._db)

    def rotate(self) -> int:
        """Release a bounded set of finalized operations in completion order."""
        if not self.usage().pressure:
            return 0
        with transaction(self._db):
            if not self.usage().pressure:
                return 0
            # Keep the largest operation number reserved across restarts.
            candidates = self._db.execute(
                """SELECT f.operation FROM finalized f JOIN operations o USING(operation)
                   WHERE o.closed=1 AND o.failure IS NULL
                     AND f.operation < (SELECT max(operation) FROM operations)
                   ORDER BY f.position LIMIT ?""",
                (ROTATION_BATCH,),
            ).fetchall()
            removed = 0
            for row in candidates:
                self._db.execute("DELETE FROM decisions WHERE operation=?", row)
                self._db.execute("DELETE FROM operations WHERE operation=?", row)
                removed += 1
                if not self.usage().pressure:
                    break
            return removed

    def begin(self, identity: str) -> Operation:
        if str(UUID(identity)) != identity:
            raise AuditUnavailable
        self.rotate()
        row = self._db.execute(
            "INSERT INTO operations(identity,started_ns) VALUES (?,?)", (identity, time.time_ns())
        )
        if row.lastrowid is None:
            raise AuditUnavailable
        return Operation(self._db, row.lastrowid)

    def recent(self, identity: str, limit: int = 10) -> list[Summary]:
        if type(limit) is not int or not 1 <= limit <= 100:
            raise AuditUnavailable
        rows = self._db.execute(
            """WITH latest AS (
                  SELECT * FROM operations WHERE identity=? ORDER BY operation DESC LIMIT ?
                )
                SELECT o.operation,o.closed,o.exit_code,o.sandbox_denied,o.failure,
                       coalesce(sum(d.length),0),coalesce(sum(d.masked),0)
                FROM latest o LEFT JOIN decisions d ON o.operation=d.operation
                GROUP BY o.operation ORDER BY o.operation DESC""",
            (identity, limit),
        )
        return [
            Summary(
                number,
                bool(closed),
                code,
                None if denied is None else bool(denied),
                failure,
                size,
                masked,
            )
            for number, closed, code, denied, failure, size, masked in rows
        ]


def maintain(root: Path) -> bool:
    """Use a separate connection off the controller event loop."""
    with closing(Ledger(root)) as ledger:
        ledger.rotate()
        return ledger.usage().pressure
