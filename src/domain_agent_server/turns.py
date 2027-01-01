"""Keep the latest dispatch per thread, without a second copy of conversation data."""

import hashlib
import sqlite3
import time
from dataclasses import dataclass, field, replace
from typing import Literal, cast
from uuid import uuid4

from domain_agent_server import deadline
from domain_agent_server.allowance import Sample
from domain_agent_server.binding import BindingRefused
from domain_agent_server.models import Choice
from domain_agent_server.outcomes import terminal
from domain_agent_server.stock import Message, mapping

TRANSIENT = frozenset(
    ("rateLimitExceeded", "serverOverloaded", "flexUnavailable", "internalServerError")
)
MAX_TRANSIENT_ATTEMPTS = 3

type Observation = Literal[
    "receipt",
    "identity",
    "selection",
    "access",
    "environment",
    "meter",
    "scope",
    "allowance",
    "obligation",
    "history",
    "reservation",
    "suspended",
]

type Source = Literal["interactive", "scheduled", "approval"]


@dataclass(frozen=True)
class Intent:
    thread: str
    identity: str
    choice: Choice
    source: Source
    binding: str | None = None
    request: str | None = None
    inputs: bytes = field(default=b"", repr=False)
    operation: str = field(default_factory=lambda: str(uuid4()))


@dataclass(frozen=True)
class Steer:
    operation: str
    inputs: bytes = field(repr=False)
    acknowledged: bool = False


@dataclass(frozen=True)
class Receipt:
    intent: Intent
    stock: str | None
    state: str
    reason: str | None
    started: int
    ended: int | None
    effects: bool
    message_digest: bytes | None = field(repr=False)
    deadline_seen: bool = False
    scope: bytes | None = field(default=None, repr=False)
    predecessor: str | None = None
    attempts: int = 0
    stopped: bool = False
    steering: tuple[Steer, ...] = ()
    replacement: Literal["requested", "confirmed"] | None = None

    @property
    def has_inputs(self) -> bool:
        return bool(self.intent.inputs) or any(step.inputs for step in self.steering)

    def eligible_at(self) -> int | None:
        if (
            self.state not in ("failed", "interrupted")
            or not self.stock
            or self.ended is None
            or self.stopped
            or self.scope is None
            or self.effects
            or self.has_inputs
        ):
            return None
        if self.state == "interrupted":
            return self.ended + 1 if self.replacement == "confirmed" else None
        if self.reason == "usageLimitExceeded" or (self.reason == "other" and self.deadline_seen):
            return self.ended + 1
        if self.reason not in TRANSIENT or self.attempts >= MAX_TRANSIENT_ATTEMPTS:
            return None
        # Deterministic jitter avoids changing the retry deadline on restart.
        delay = 5 * (2**self.attempts)
        jitter = int.from_bytes(hashlib.sha256(self.intent.operation.encode()).digest()[:2]) % (
            delay // 5 + 1
        )
        return self.ended + delay + jitter

    def confirm(self, page: Message, sample: Sample, now: int) -> None:
        due = self.eligible_at()
        if (
            due is None
            or sample.sampled < due
            or sample.available is not True
            or not sample.current(self.intent.thread, self.intent.choice, now)
            or sample.scope != self.scope
        ):
            raise BindingRefused
        if self.state == "interrupted":
            if self.correlated(page)["status"] != "interrupted":
                raise BindingRefused
        elif self.reason == "other":
            if not self.verified_deadline(page):
                raise BindingRefused
        else:
            row = self.correlated(page)
            if (
                row.get("status") != "failed"
                or mapping(row.get("error")).get("codexErrorInfo") != self.reason
            ):
                raise BindingRefused

    def verified_deadline(self, page: Message) -> bool:
        """Neither text nor hook evidence on its own establishes a cutoff."""
        if not self.deadline_seen or self.state != "failed" or self.reason != "other":
            return False
        return deadline.matches(self._correlated(page))

    def correlated(self, page: Message) -> Message:
        """Only the newest complete, unambiguous stock result can settle a lost reply."""
        return terminal(self._correlated(page))

    def _correlated(self, page: Message) -> Message:
        rows = page.get("data")
        if not isinstance(rows, list) or len(cast(list[object], rows)) != 1:
            raise BindingRefused
        turn = mapping(cast(list[object], rows)[0])
        if self.stock is not None and turn.get("id") != self.stock:
            raise BindingRefused
        values = turn.get("items")
        if (
            self.effects
            or self.has_inputs
            or turn.get("itemsView") != "full"
            or not isinstance(values, list)
        ):
            raise BindingRefused
        items = [mapping(item) for item in cast(list[object], values)]
        if any(
            item.get("type") not in ("userMessage", "agentMessage", "reasoning") for item in items
        ):
            raise BindingRefused
        ids = [item.get("clientId") for item in items if item["type"] == "userMessage"]
        if ids != [self.intent.operation, *(step.operation for step in self.steering)]:
            raise BindingRefused
        return turn


def input_keys(paths: tuple[str, ...]) -> bytes:
    """Hashes index immutable, thread-owned uploads in their original order."""
    return b"".join(hashlib.sha256(path.encode()).digest() for path in paths)


class Turns:
    """Use the assignment database and its exclusive controller lifetime."""

    def __init__(self, db: sqlite3.Connection):
        self._db = db
        db.execute("""
        CREATE TABLE IF NOT EXISTS turn_intents(
            thread TEXT PRIMARY KEY REFERENCES assignments(thread),
            identity TEXT NOT NULL REFERENCES consumed(identity),
            operation TEXT NOT NULL UNIQUE,
            source TEXT NOT NULL CHECK(source IN ('interactive','scheduled','approval')),
            binding TEXT, request TEXT, digest BLOB CHECK(digest IS NULL OR (length(digest)=32 AND source='interactive')),
            model TEXT NOT NULL, effort TEXT NOT NULL,
            inputs BLOB NOT NULL CHECK(length(inputs)%32=0),
            stock TEXT UNIQUE,
            state TEXT NOT NULL CHECK(state IN ('submitting','accepted','completed','interrupted','failed','refused')),
            reason TEXT, started INTEGER NOT NULL, ended INTEGER,
            effects INTEGER NOT NULL DEFAULT 0 CHECK(effects IN (0,1)),
            deadline_seen INTEGER NOT NULL DEFAULT 0 CHECK(deadline_seen IN (0,1)),
            scope BLOB CHECK(scope IS NULL OR length(scope)=32),
            predecessor TEXT, attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 3),
            stopped INTEGER NOT NULL DEFAULT 0 CHECK(stopped IN (0,1)),
            CHECK((binding IS NULL)=(source='interactive')),
            CHECK((request IS NULL)=(source='interactive')),
            CHECK((stock IS NULL)=(state IN ('submitting','refused'))),
            CHECK((ended IS NULL)=(state IN ('submitting','accepted'))),
            CHECK((reason IS NOT NULL)=(state='failed')),
            FOREIGN KEY(thread,digest) REFERENCES messages(thread,digest),
            FOREIGN KEY(binding,request) REFERENCES deliveries(binding,request)
        ) STRICT
        """)
        db.execute(
            "SELECT deadline_seen,scope,predecessor,attempts,stopped FROM turn_intents LIMIT 0"
        )

        db.execute("""
            CREATE TABLE IF NOT EXISTS turn_steers(
                sequence INTEGER PRIMARY KEY,
                thread TEXT NOT NULL REFERENCES turn_intents(thread) ON DELETE CASCADE,
                operation TEXT NOT NULL UNIQUE,
                inputs BLOB NOT NULL CHECK(length(inputs)%32=0),
                acknowledged INTEGER NOT NULL DEFAULT 0 CHECK(acknowledged IN (0,1))
            ) STRICT
        """)
        db.execute("CREATE INDEX IF NOT EXISTS steering_order ON turn_steers(thread,sequence)")
        db.execute("""
            CREATE TABLE IF NOT EXISTS turn_observations(
                thread TEXT PRIMARY KEY REFERENCES turn_intents(thread) ON DELETE CASCADE,
                operation TEXT NOT NULL, state TEXT NOT NULL, observation TEXT NOT NULL
            ) STRICT
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS turn_replacements(
                thread TEXT PRIMARY KEY REFERENCES turn_intents(thread) ON DELETE CASCADE,
                operation TEXT NOT NULL, stock TEXT NOT NULL,
                acknowledged INTEGER NOT NULL CHECK(acknowledged IN (0,1))
            ) STRICT
        """)

    def request_replacement(self, intent: Intent, stock: str) -> bool:
        """Witness the active dispatch before sending a single maintenance interrupt."""
        return (
            self._db.execute(
                """INSERT INTO turn_replacements(thread,operation,stock,acknowledged)
            SELECT thread,operation,stock,0 FROM turn_intents
            WHERE thread=? AND identity=? AND operation=? AND stock=? AND state='accepted'
            AND stopped=0 ON CONFLICT(thread) DO NOTHING""",
                (intent.thread, intent.identity, intent.operation, stock),
            ).rowcount
            == 1
        )

    def acknowledge_replacement(self, intent: Intent, stock: str) -> None:
        # The terminal event can precede the RPC result. Neither one alone is sufficient.
        self._db.execute(
            """UPDATE turn_replacements SET acknowledged=1
            WHERE thread=? AND operation=? AND stock=?""",
            (intent.thread, intent.operation, stock),
        )

    def observe(self, receipt: Receipt, reason: Observation) -> None:
        """Only the last distinct hold for the same operation. Never used to admit work."""
        i = receipt.intent
        self._db.execute(
            """INSERT INTO turn_observations(thread, operation, state, observation)
               SELECT thread, operation, state, ? FROM turn_intents
               WHERE thread=? AND identity=? AND operation=? AND state=? AND (stopped=0 OR ended IS NULL)
               ON CONFLICT(thread) DO UPDATE SET
                 operation=excluded.operation, state=excluded.state, observation=excluded.observation
               WHERE operation!=excluded.operation OR state!=excluded.state OR observation!=excluded.observation""",
            (reason, i.thread, i.identity, i.operation, receipt.state),
        )

    def latest(self, thread: str) -> Receipt | None:
        return self.read(self._db, thread)

    @staticmethod
    def read(db: sqlite3.Connection, thread: str) -> Receipt | None:
        row = db.execute(
            """
            SELECT identity,model,effort,source,binding,request,inputs,operation,
                   stock,state,reason,started,ended,effects,digest,deadline_seen,scope,predecessor,attempts,stopped,
                   (SELECT acknowledged FROM turn_replacements m WHERE m.thread=t.thread
                    AND m.operation=t.operation AND m.stock=t.stock)
            FROM turn_intents t WHERE thread=?""",
            (thread,),
        ).fetchone()
        if not row:
            return None
        intent = Intent(
            thread, row[0], Choice(row[1], row[2]), row[3], row[4], row[5], row[6], row[7]
        )
        return Receipt(
            intent,
            row[8],
            row[9],
            row[10],
            row[11],
            row[12],
            bool(row[13]),
            row[14],
            bool(row[15]),
            row[16],
            row[17],
            row[18],
            bool(row[19]),
            tuple(
                Steer(op, inputs, bool(ack))
                for op, inputs, ack in db.execute(
                    "SELECT operation,inputs,acknowledged FROM turn_steers WHERE thread=? ORDER BY sequence",
                    (thread,),
                )
            ),
            None if row[20] is None else "confirmed" if row[20] else "requested",
        )

    def check_steer(self, intent: Intent, stock: str) -> None:
        latest = self.latest(intent.thread)
        if (
            not latest
            or latest.intent != intent
            or latest.state != "accepted"
            or latest.stock != stock
            or latest.stopped
            or any(not step.acknowledged for step in latest.steering)
        ):
            raise BindingRefused

    def reserve_steer(self, intent: Intent, stock: str, inputs: bytes) -> str:
        if not self._db.in_transaction:
            raise BindingRefused
        self.check_steer(intent, stock)
        operation = str(uuid4())
        self._db.execute(
            "INSERT INTO turn_steers(thread,operation,inputs) VALUES(?,?,?)",
            (intent.thread, operation, inputs),
        )
        return operation

    def acknowledge_steer(self, thread: str, operation: str) -> None:
        if (
            self._db.execute(
                "UPDATE turn_steers SET acknowledged=1 WHERE thread=? AND operation=? AND acknowledged=0",
                (thread, operation),
            ).rowcount
            != 1
        ):
            raise BindingRefused

    def pending(self) -> list[Receipt]:
        return [
            receipt
            for (thread,) in self._db.execute(
                "SELECT thread FROM turn_intents WHERE ended IS NULL"
            )
            if (receipt := self.latest(thread)) is not None
        ]

    def check(self, thread: str, *, interactive: bool) -> None:
        current = self.latest(thread)
        if current and (
            current.ended is None
            or (
                not interactive
                and (
                    current.state == "failed"
                    or (current.state == "interrupted" and current.replacement is not None)
                )
                and not (current.stopped and current.intent.source != "interactive")
            )
        ):
            raise BindingRefused

    def reserve(self, intent: Intent, digest: bytes | None) -> None:
        """Called inside the same transaction as message or delivery deduplication."""
        if not self._db.in_transaction:
            raise BindingRefused
        self.check(intent.thread, interactive=intent.source == "interactive")
        self._db.execute("DELETE FROM turn_intents WHERE thread=?", (intent.thread,))
        self._db.execute(
            """
            INSERT INTO turn_intents(thread,identity,operation,source,binding,request,
                                     model,effort,inputs,digest,state,started)
            VALUES(?,?,?,?,?,?,?,?,?,?,'submitting',?)""",
            (
                intent.thread,
                intent.identity,
                intent.operation,
                intent.source,
                intent.binding,
                intent.request,
                intent.choice.model,
                intent.choice.effort,
                intent.inputs,
                digest,
                int(time.time()),
            ),
        )

    def _update(self, intent: Intent, statement: str, values: tuple[object, ...] = ()) -> None:
        if (
            self._db.execute(
                statement, (*values, intent.thread, intent.identity, intent.operation)
            ).rowcount
            != 1
        ):
            raise BindingRefused

    def monitor(self, intent: Intent, sample: Sample) -> None:
        """Associate a pre-dispatch observation, including an already depleted account."""
        if not sample.current(intent.thread, intent.choice, int(time.time())):
            raise BindingRefused
        self._update(
            intent,
            """UPDATE turn_intents SET scope=? WHERE state='submitting'
              AND scope IS NULL AND thread=? AND identity=? AND operation=?""",
            (sample.scope,),
        )

    def stop(self, thread: str, stock: str) -> None:
        if (
            self._db.execute(
                """UPDATE turn_intents SET stopped=1
                WHERE thread=? AND stock=? AND state IN ('accepted','failed','interrupted')""",
                (thread, stock),
            ).rowcount
            != 1
        ):
            raise BindingRefused

    def advance(self, failed: Receipt, page: Message, sample: Sample) -> Intent:
        """Replace the exact failed receipt and carry its original user or delivery key."""
        if not self._db.in_transaction or self.latest(failed.intent.thread) != failed:
            raise BindingRefused
        now = int(time.time())
        failed.confirm(page, sample, now)
        if (
            failed.reason in TRANSIENT
            and self._db.execute(
                """SELECT 1 FROM turn_intents WHERE scope=? AND attempts>0
                   AND (ended IS NULL OR started>?) LIMIT 1""",
                (sample.scope, now - 5),
            ).fetchone()
        ):
            raise BindingRefused
        # A context-only successor has its own user message and no replayed steering.
        self._db.execute("DELETE FROM turn_replacements WHERE thread=?", (failed.intent.thread,))
        self._db.execute("DELETE FROM turn_steers WHERE thread=?", (failed.intent.thread,))
        next_turn = replace(failed.intent, operation=str(uuid4()))
        attempts = failed.attempts + 1 if failed.reason in TRANSIENT else 0
        self._update(
            failed.intent,
            """UPDATE turn_intents SET predecessor=stock,stock=NULL,operation=?,state='submitting',
              started=?,ended=NULL,reason=NULL,deadline_seen=0,attempts=?
              WHERE state=? AND stopped=0 AND thread=? AND identity=? AND operation=?""",
            (next_turn.operation, now, attempts, failed.state),
        )
        return next_turn

    def accepted(self, intent: Intent, stock: str) -> None:
        self._update(
            intent,
            """UPDATE turn_intents SET stock=?,state='accepted'
            WHERE state='submitting' AND thread=? AND identity=? AND operation=?""",
            (stock,),
        )

    def refused(self, intent: Intent) -> None:
        self._update(
            intent,
            """UPDATE turn_intents SET state='refused',ended=?
            WHERE state='submitting' AND thread=? AND identity=? AND operation=?""",
            (int(time.time()),),
        )

    def effect(self, intent: Intent) -> None:
        self._update(
            intent,
            """UPDATE turn_intents SET effects=1
            WHERE state='accepted' AND thread=? AND identity=? AND operation=?""",
        )

    def finish(self, intent: Intent, report: Message) -> None:
        turn = terminal(report)
        reason = mapping(turn["error"])["codexErrorInfo"] if turn["error"] else None
        self._update(
            intent,
            """UPDATE turn_intents SET state=?,reason=?,ended=?
            WHERE state='accepted' AND stock=? AND thread=? AND identity=? AND operation=?""",
            (turn["status"], reason, int(time.time()), turn["id"]),
        )
