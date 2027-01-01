"""Keep the cancellation evidence of a failed delivery separate from successful delivery."""

import sqlite3
import time
from dataclasses import dataclass
from typing import Literal

from domain_agent_server.binding import BindingRefused
from domain_agent_server.state import transaction
from domain_agent_server.turns import Intent, Receipt

type Reason = Literal["stop", "superseded", "expired", "withdrawn", "owner"]


@dataclass(frozen=True)
class Claim:
    thread: str
    identity: str
    binding: str
    request: str
    operation: str
    source: str
    expires: int | None
    terminal: str | None
    effects: bool
    disposition: str | None
    decision: str | None

    @property
    def scope(self) -> tuple[str, ...]:
        return self.thread, self.identity, self.binding, self.request, self.operation


class Deliveries:
    """One outstanding obligation per thread. A tombstone must never authorize an ack."""

    def __init__(self, db: sqlite3.Connection):
        self.db = db
        db.executescript("""
            CREATE TABLE IF NOT EXISTS delivery_evidence(
                binding TEXT NOT NULL, request TEXT NOT NULL,
                identity TEXT NOT NULL REFERENCES consumed(identity),
                operation TEXT NOT NULL UNIQUE,
                source TEXT NOT NULL CHECK(source IN ('scheduled','approval')),
                expires INTEGER,
                stock TEXT, terminal TEXT CHECK(terminal IN ('failed','interrupted','refused')),
                effects INTEGER NOT NULL DEFAULT 0 CHECK(effects IN (0,1)),
                disposition TEXT CHECK(disposition IN ('stop','superseded','expired','withdrawn','owner')),
                decided INTEGER, decision TEXT UNIQUE,
                PRIMARY KEY(binding,request),
                FOREIGN KEY(binding,request) REFERENCES deliveries(binding,request) ON DELETE CASCADE,
                CHECK((disposition IS NULL)=(decided IS NULL)),
                CHECK((decision IS NOT NULL)=(disposition IS 'owner')),
                CHECK(disposition IS NULL OR (terminal IS NOT NULL AND effects=0)),
                CHECK(expires IS NULL OR source='scheduled')
            ) STRICT;
            CREATE VIEW IF NOT EXISTS open_deliveries AS
            SELECT d.thread,d.binding,d.request FROM deliveries d
            LEFT JOIN delivery_evidence e USING(binding,request)
            WHERE d.completed=0 AND e.disposition IS NULL;
        """)

    def record(self, intent: Intent, expires: int | None) -> None:
        self.db.execute(
            """INSERT INTO delivery_evidence
            (binding,request,identity,operation,source,expires) VALUES(?,?,?,?,?,?)""",
            (
                intent.binding,
                intent.request,
                intent.identity,
                intent.operation,
                intent.source,
                expires,
            ),
        )

    def find(
        self, thread: str, binding: str | None = None, request: str | None = None
    ) -> Claim | None:
        row = self.db.execute(
            """
            SELECT d.thread,e.identity,e.binding,e.request,e.operation,e.source,e.expires,
                   e.terminal,e.effects,e.disposition,e.decision
            FROM deliveries d JOIN delivery_evidence e USING(binding,request)
            WHERE d.thread=? AND d.completed=0 AND
              ((? IS NULL AND e.disposition IS NULL) OR (e.binding=? AND e.request=?))""",
            (thread, binding, binding, request),
        ).fetchone()
        return Claim(*row) if row else None

    def finished(self, receipt: Receipt) -> None:
        i = receipt.intent
        if (
            self.db.execute(
                """UPDATE delivery_evidence SET terminal=?,stock=?,effects=?
            WHERE binding=? AND request=? AND operation=? AND identity=? AND terminal IS NULL""",
                (
                    receipt.state,
                    receipt.stock,
                    receipt.effects or receipt.has_inputs,
                    i.binding,
                    i.request,
                    i.operation,
                    i.identity,
                ),
            ).rowcount
            != 1
        ):
            raise BindingRefused
        if receipt.stopped:
            self.retire(i.thread, "stop")

    def advance(self, receipt: Receipt, child: Intent, expires: int | None) -> None:
        previous = receipt.intent
        if (
            self.db.execute(
                """UPDATE delivery_evidence SET operation=?,stock=NULL,terminal=NULL
          WHERE binding=? AND request=? AND identity=? AND operation=? AND terminal=?
          AND effects=0 AND disposition IS NULL AND (expires IS NULL OR (expires=? AND expires>?))""",
                (
                    child.operation,
                    previous.binding,
                    previous.request,
                    previous.identity,
                    previous.operation,
                    receipt.state,
                    expires,
                    int(time.time()),
                ),
            ).rowcount
            != 1
        ):
            raise BindingRefused

    def status(self, claim: Claim) -> str:
        if claim.disposition:
            return claim.disposition
        if not claim.terminal:
            return "unconfirmed"
        if (
            claim.effects
            or self.db.execute(
                "SELECT 1 FROM ssh_commands WHERE thread=? AND state='unconfirmed' LIMIT 1",
                (claim.thread,),
            ).fetchone()
        ):
            return "effects"
        return "terminal"

    def retire(self, thread: str, why: Reason, *, decision: str | None = None) -> bool:
        """The caller holds the transaction and has verified the reason for cancellation."""
        if not self.db.in_transaction:
            raise BindingRefused
        claim = self.find(thread)
        if not claim or self.status(claim) != "terminal":
            return False
        now = int(time.time())
        if why == "expired" and (claim.expires is None or claim.expires > now):
            return False
        if (
            self.db.execute(
                """UPDATE delivery_evidence SET disposition=?,decided=?,decision=?
                WHERE binding=? AND request=? AND operation=? AND disposition IS NULL""",
                (why, now, decision, claim.binding, claim.request, claim.operation),
            ).rowcount
            != 1
        ):
            raise BindingRefused
        # A subsequent interactive turn may already own the thread.
        self.db.execute(
            """UPDATE turn_intents SET stopped=1 WHERE thread=? AND identity=?
                AND binding=? AND request=? AND operation=? AND ended IS NOT NULL""",
            claim.scope,
        )
        return True

    def cancel(self, claim: Claim, ticket: str) -> None:
        """An explicit, exact operator decision. No guesses from failed owner lookups."""
        with transaction(self.db):
            if self.find(claim.thread, claim.binding, claim.request) != claim:
                raise BindingRefused
            if claim.disposition == "owner" and claim.decision == ticket:
                return
            if claim.disposition or not self.retire(claim.thread, "owner", decision=ticket):
                raise BindingRefused
