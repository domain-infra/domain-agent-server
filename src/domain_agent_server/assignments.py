"""Durable request and domain identity ownership for one client authority."""

import fcntl
import hashlib
import os
import sqlite3
from collections.abc import Iterable
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from domain_agent_server.allowance import Sample
from domain_agent_server.binding import BindingRefused
from domain_agent_server.creations import Creations
from domain_agent_server.deliveries import Claim, Deliveries
from domain_agent_server.models import Choice
from domain_agent_server.preferences import Preferences
from domain_agent_server.repairs import Approval, Repair
from domain_agent_server.replacements import Replacement
from domain_agent_server.state import bound, database, transaction
from domain_agent_server.stock import Message, ProtocolError
from domain_agent_server.submissions import Submission, Submissions
from domain_agent_server.turns import Intent, Receipt, Turns

if TYPE_CHECKING:
    from domain_agent_server.provisioning import KeyStore


def identifier(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ProtocolError
    try:
        if str(UUID(value)) != value:
            raise ProtocolError
    except ValueError:
        raise ProtocolError from None
    return value


class Assignments:
    """Open for the whole controller lifetime. Maintenance requires an idle controller."""

    def __init__(self, root: Path):
        self.root = root
        self._lock = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            try:
                fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise BindingRefused from None
            self._db = database(root, "assignments.sqlite3")
            try:
                bound(self._db, 16 * 1024 * 1024)
                self.preferences = Preferences(self._db)
                self._db.executescript("""
                    CREATE TABLE IF NOT EXISTS binding_checks (
                        ticket TEXT PRIMARY KEY, identity TEXT NOT NULL REFERENCES consumed(identity),
                        thread TEXT NOT NULL REFERENCES assignments(thread),
                        binding TEXT NOT NULL, challenge TEXT NOT NULL REFERENCES contact_turns(challenge),
                        revision TEXT NOT NULL, receipt TEXT NOT NULL UNIQUE
                    ) STRICT;
                    CREATE TABLE IF NOT EXISTS consumed (
                        identity TEXT PRIMARY KEY NOT NULL
                    ) STRICT;
                    CREATE TABLE IF NOT EXISTS assignments (
                        request TEXT PRIMARY KEY NOT NULL,
                        parent TEXT REFERENCES assignments(thread),
                        identity TEXT NOT NULL UNIQUE REFERENCES consumed(identity),
                        thread TEXT UNIQUE, model TEXT, effort TEXT, state TEXT NOT NULL,
                        binding TEXT UNIQUE, challenge TEXT UNIQUE,
                        CHECK ((thread IS NULL)=(binding IS NULL)),
                        CHECK (state!='active' OR challenge IS NOT NULL),
                        CHECK ((thread IS NULL AND model IS NULL AND effort IS NULL) OR
                               (thread IS NOT NULL AND model IS NOT NULL AND effort IS NOT NULL)),
                        CHECK (
                            (thread IS NULL AND state IN ('submitted','abandoned')) OR
                            (thread IS NOT NULL AND state IN ('verifying','active','lost','uncertain'))
                        )
                    ) STRICT;
                    CREATE TABLE IF NOT EXISTS contact_turns (
                        turn TEXT PRIMARY KEY NOT NULL,
                        thread TEXT NOT NULL REFERENCES assignments(thread),
                        challenge TEXT NOT NULL UNIQUE
                    ) STRICT;
                    CREATE INDEX IF NOT EXISTS contact_history ON contact_turns(thread);
                    CREATE TABLE IF NOT EXISTS hosted_repairs (
                        thread TEXT PRIMARY KEY REFERENCES assignments(thread),
                        settings BLOB NOT NULL CHECK(length(settings)=32),
                        destination BLOB NOT NULL CHECK(length(destination)=32),
                        started INTEGER NOT NULL DEFAULT 0 CHECK(started IN (0,1)),
                        witness TEXT UNIQUE REFERENCES contact_turns(challenge),
                        CHECK(witness IS NULL OR started=1)
                    ) STRICT;
                    CREATE TABLE IF NOT EXISTS retirements (
                        thread TEXT PRIMARY KEY REFERENCES assignments(thread),
                        proof BLOB NOT NULL UNIQUE CHECK(length(proof)=32),
                        phase TEXT NOT NULL CHECK(phase IN ('submitted','deleted','retired'))
                    ) STRICT;
                    CREATE TABLE IF NOT EXISTS messages (
                        thread TEXT NOT NULL REFERENCES assignments(thread),
                        digest BLOB NOT NULL,
                        PRIMARY KEY(thread,digest)
                    ) STRICT;
                    CREATE TABLE IF NOT EXISTS ssh_commands (
                        thread TEXT NOT NULL REFERENCES assignments(thread),
                        identity TEXT NOT NULL REFERENCES consumed(identity),
                        request TEXT NOT NULL, lease TEXT NOT NULL,
                        state TEXT NOT NULL CHECK(state IN
                          ('unconfirmed','completed','denied','review_failed','unavailable')),
                        result INTEGER CHECK(result IN (0,1)),
                        CHECK((state='completed')=(result IS NOT NULL)),
                        PRIMARY KEY(thread,request)
                    ) STRICT;
                    CREATE UNIQUE INDEX IF NOT EXISTS uncertain_login
                    ON ssh_commands(identity,lease) WHERE state='unconfirmed';
                    CREATE TABLE IF NOT EXISTS deliveries (
                        binding TEXT NOT NULL, request TEXT NOT NULL,
                        thread TEXT NOT NULL REFERENCES assignments(thread),
                        started INTEGER NOT NULL, completed INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY(binding, request)
                    ) STRICT;
                    CREATE INDEX IF NOT EXISTS by_thread ON deliveries(thread,started);
                    CREATE TABLE IF NOT EXISTS approval_notices (
                        delivery TEXT PRIMARY KEY, digest BLOB NOT NULL,
                        thread TEXT NOT NULL REFERENCES assignments(thread),
                        binding TEXT NOT NULL, challenge TEXT NOT NULL,
                        request TEXT NOT NULL, expires INTEGER NOT NULL,
                        UNIQUE(thread,binding,challenge,request)
                    ) STRICT;
                    CREATE INDEX IF NOT EXISTS notice_expiry ON approval_notices(expires);
                """)
                self.creations = Creations(self._db)
                self.submissions = Submissions(self, self._db)
                self.turns = Turns(self._db)
                self.deliveries = Deliveries(self._db)
            except BaseException:
                self._db.close()
                raise
        except BaseException:
            os.close(self._lock)
            raise

    def close(self) -> None:
        if self._lock != -1:
            try:
                self._db.close()
            finally:
                os.close(self._lock)
                self._lock = -1

    def assigned_thread(self, identity: str) -> str | None:
        row = self._db.execute(
            "SELECT thread FROM assignments WHERE identity=? AND state='active'",
            (identifier(identity),),
        ).fetchone()
        return identifier(row[0]) if row else None

    def accept_approval(
        self,
        thread: str,
        identity: str,
        binding: str,
        challenge: str,
        request: str,
        delivery: str,
        digest: bytes,
        expires: int,
        now: int,
    ) -> bool:
        """Commit an exact transport receipt before signaling the assigned watcher."""
        scope = tuple(map(identifier, (thread, binding, challenge, request)))
        key = identifier(delivery)
        with transaction(self._db):
            if (
                expires <= now
                or len(digest) != 32
                or self.lookup(thread) != identity
                or not self.bound(thread, binding, challenge)
            ):
                raise BindingRefused
            prior = self._db.execute(
                "SELECT digest,thread,binding,challenge,request,expires FROM approval_notices WHERE delivery=?",
                (key,),
            ).fetchone()
            if prior:
                if prior != (digest, *scope, expires):
                    raise BindingRefused
                return False
            self._db.execute("DELETE FROM approval_notices WHERE expires<=?", (now,))
            inserted = self._db.execute(
                "INSERT OR IGNORE INTO approval_notices VALUES(?,?,?,?,?,?,?)",
                (key, digest, *scope, expires),
            )
            if not inserted.rowcount:
                raise BindingRefused
            return True

    def approval_priority(self, thread: str, now: int) -> set[str]:
        """A notification can only prioritize a request in a fresh, authenticated poll."""
        return {
            row[0]
            for row in self._db.execute(
                """SELECT n.request FROM approval_notices n JOIN assignments a
                   ON a.thread=n.thread AND a.binding=n.binding AND a.challenge=n.challenge
                   WHERE n.thread=? AND a.state='active' AND n.expires>?""",
                (identifier(thread), now),
            )
        }

    def binding_check(
        self,
        ticket: str,
        identity: str,
        thread: str,
        binding: str,
        challenge: str,
        revision: str,
        *,
        create: bool,
    ) -> str:
        """Commit a single opaque result under the same lock as assignment withdrawal."""
        ticket = identifier(ticket)
        scope = tuple(map(identifier, (identity, thread, binding, challenge, revision)))
        with transaction(self._db):
            if self.lookup(thread) != identity or not self.bound(thread, binding, challenge):
                raise BindingRefused
            prior = self._db.execute(
                "SELECT identity,thread,binding,challenge,revision,receipt FROM binding_checks WHERE ticket=?",
                (ticket,),
            ).fetchone()
            if prior:
                if prior[:-1] != scope:
                    raise BindingRefused
                return identifier(prior[-1])
            if not create:
                raise BindingRefused
            # Bound checks independently so repeated polling never consumes thread capacity.
            if (
                self._db.execute(
                    "SELECT count(*) FROM binding_checks WHERE identity=?", (identity,)
                ).fetchone()[0]
                >= 256
            ):
                raise BindingRefused
            receipt = str(uuid4())
            self._db.execute(
                "INSERT INTO binding_checks VALUES (?,?,?,?,?,?,?)", (ticket, *scope, receipt)
            )
            return receipt

    def select_model(self, thread: str, choice: Choice) -> None:
        # Switching away then back must not reactivate a pending continuation.
        self._db.execute(
            """UPDATE turn_intents SET stopped=1 WHERE thread=? AND state IN ('failed','interrupted')
            AND (model!=? OR effort!=?)""",
            (identifier(thread), choice.model, choice.effort),
        )
        if (
            self._db.execute(
                "UPDATE assignments SET model=?,effort=? WHERE thread=? AND state='active'",
                (choice.model, choice.effort, identifier(thread)),
            ).rowcount
            != 1
        ):
            raise BindingRefused

    def selected_model(self, thread: str) -> Choice:
        row = self._db.execute(
            "SELECT model,effort FROM assignments WHERE thread=? AND state='active'",
            (identifier(thread),),
        ).fetchone()
        if not row:
            raise BindingRefused
        return Choice(*row)

    def check_message(self, thread: str, key: str) -> None:
        """Refuse duplicates before claiming drafts or staging inputs."""
        if self._db.execute(
            "SELECT 1 FROM messages WHERE thread=? AND digest=?",
            (identifier(thread), hashlib.sha256(key.encode()).digest()),
        ).fetchone():
            raise BindingRefused

    def reserve_message(self, thread: str, key: str) -> bytes:
        """Persist a one-shot receipt before stock sees an interactive request."""
        digest = hashlib.sha256(key.encode()).digest()
        try:
            self._db.execute(
                "INSERT INTO messages(thread,digest) VALUES(?,?)", (identifier(thread), digest)
            )
        except sqlite3.IntegrityError:
            raise BindingRefused from None

        return digest

    def reserve_steer(
        self, intent: Intent, stock: str, message_id: str | None, inputs: bytes
    ) -> str:
        """Commit message deduplication and ordered history evidence before dispatch."""
        with transaction(self._db):
            if self.lookup(intent.thread) != intent.identity:
                raise BindingRefused
            if message_id is not None:
                self.reserve_message(intent.thread, message_id)
            return self.turns.reserve_steer(intent, stock, inputs)

    def reserve_turn(
        self,
        intent: Intent,
        *,
        message_id: str | None = None,
        limit: int = 0,
        now: int = 0,
        sample: Sample | None = None,
        expires: int | None = None,
        queued: Submission | None = None,
    ) -> bool:
        """Commit exactly one dispatch intent before touching stock."""
        with self.submissions.transaction() if queued is not None else transaction(self._db):
            if self.lookup(intent.thread) != intent.identity:
                raise BindingRefused
            digest = None
            if queued is not None:
                if message_id is not None or self.command_pending(intent.thread):
                    raise BindingRefused
                digest = self.submissions.consume(intent, queued)
            elif intent.source == "interactive":
                if message_id is not None:
                    digest = self.reserve_message(intent.thread, message_id)
            elif (
                self.submissions.waiting(intent.thread)
                or not intent.binding
                or not intent.request
                or message_id is not None
            ):
                raise BindingRefused
            elif not self._reserve_delivery(
                intent.thread, intent.binding, intent.request, now, limit
            ):
                return False
            if intent.source == "interactive":
                if expires is not None:
                    raise BindingRefused
                self.deliveries.retire(intent.thread, "superseded")
            else:
                if expires is not None and (
                    intent.source != "scheduled"
                    or type(expires) is not int
                    or not now < expires <= now + 86400
                ):
                    raise BindingRefused
                self.deliveries.record(intent, expires)
            self.turns.reserve(intent, digest)
            if sample is not None:
                self.turns.monitor(intent, sample)
            return True

    def reserve_continuation(
        self, failed: Receipt, page: Message, sample: Sample, *, expires: int | None = None
    ) -> Intent:
        """One atomic successor per failed turn. Never reserve a second wake or command."""
        intent = failed.intent
        thread = intent.thread
        with transaction(self._db):
            if (
                self.lookup(thread) != intent.identity
                or self.selected_model(thread) != intent.choice
            ):
                raise BindingRefused
            if self.command_pending(thread) or self.submissions.waiting(thread):
                raise BindingRefused
            expected = [] if intent.source == "interactive" else [(intent.binding, intent.request)]
            if (
                self._db.execute(
                    "SELECT binding,request FROM open_deliveries WHERE thread=? LIMIT 2",
                    (thread,),
                ).fetchall()
                != expected
            ):
                raise BindingRefused
            child = self.turns.advance(failed, page, sample)
            if intent.source != "interactive":
                self.deliveries.advance(failed, child, expires)
            return child

    def retire_delivery(self, claim: Claim, *, withdrawn: bool = False) -> bool:
        with transaction(self._db):
            if (
                self.lookup(claim.thread) != claim.identity
                or self.deliveries.find(claim.thread) != claim
            ):
                raise BindingRefused
            if claim.source != "scheduled":
                return False
            return self.deliveries.retire(claim.thread, "withdrawn" if withdrawn else "expired")

    def stop_turn(self, thread: str, stock: str) -> None:
        with transaction(self._db):
            self.turns.stop(thread, stock)
            receipt = self.turns.latest(thread)
            if receipt and receipt.ended is not None and receipt.intent.source != "interactive":
                self.deliveries.retire(thread, "stop")

    def refuse_turn(self, intent: Intent) -> None:
        with transaction(self._db):
            self.turns.refused(intent)
            self._failed_delivery(intent)

    def _failed_delivery(self, intent: Intent) -> None:
        if intent.source != "interactive":
            receipt = self.turns.latest(intent.thread)
            if not receipt or receipt.intent != intent:
                raise BindingRefused
            self.deliveries.finished(receipt)

    def _accept(self, intent: Intent, stock: str) -> None:
        if self.lookup(intent.thread) != intent.identity:
            raise BindingRefused
        self.turns.accepted(intent, identifier(stock))
        self.select_model(intent.thread, intent.choice)

    def accept_turn(self, intent: Intent, stock: str) -> None:
        with transaction(self._db):
            self._accept(intent, stock)

    def finish_turn(self, intent: Intent, report: Message, *, recovered: bool = False) -> None:
        """A successful wake and its terminal result share a commit."""
        with transaction(self._db):
            if self.lookup(intent.thread) != intent.identity:
                raise BindingRefused
            if recovered:
                self._accept(intent, identifier(report.get("id")))
            self.turns.finish(intent, report)
            if report["status"] != "completed":
                self._failed_delivery(intent)
            elif intent.binding and intent.request:
                self.complete_delivery(intent.thread, intent.binding, intent.request)

    def command_pending(self, thread: str) -> bool:
        """An uncertain protected command blocks new automatic work on this thread."""
        return (
            self._db.execute(
                "SELECT 1 FROM ssh_commands WHERE thread=? AND state='unconfirmed' LIMIT 1",
                (thread,),
            ).fetchone()
            is not None
        )

    def reserve_ssh(self, thread: str, identity: str, key: str, lease: str) -> None:
        """Persist before acknowledging. Never resume a command from a receipt."""
        if self.lookup(thread) != identity:
            raise BindingRefused
        try:
            self._db.execute(
                """INSERT INTO ssh_commands(thread,identity,request,lease,state)
                   VALUES(?,?,?,?,'unconfirmed')""",
                (thread, identity, identifier(key), identifier(lease)),
            )
        except sqlite3.IntegrityError:
            raise BindingRefused from None

    def finish_ssh(
        self, thread: str, identity: str, key: str, state: str, result: bool | None = None
    ) -> None:
        if (
            self.lookup(thread) != identity
            or self._db.execute(
                """UPDATE ssh_commands SET state=?,result=?
               WHERE thread=? AND identity=? AND request=? AND state='unconfirmed'""",
                (state, result, thread, identity, identifier(key)),
            ).rowcount
            != 1
        ):
            raise BindingRefused

    def ssh_status(self, thread: str, identity: str, key: str) -> tuple[str, bool | None]:
        if self.lookup(thread) != identity:
            raise BindingRefused
        row = self._db.execute(
            "SELECT state,result FROM ssh_commands WHERE thread=? AND identity=? AND request=?",
            (thread, identity, identifier(key)),
        ).fetchone()
        if not row:
            raise BindingRefused
        return row[0], None if row[1] is None else bool(row[1])

    def check_delivery(self, thread: str, binding: str, key: str, now: int, limit: int) -> bool:
        self.lookup(thread)
        prior = self._db.execute(
            "SELECT thread,completed FROM deliveries WHERE binding=? AND request=?",
            (identifier(binding), identifier(key)),
        ).fetchone()
        if prior == (thread, 1):
            return False
        if (
            prior
            or self.command_pending(thread)
            or self._db.execute(
                "SELECT 1 FROM open_deliveries WHERE thread=?", (thread,)
            ).fetchone()
        ):
            raise BindingRefused
        if (
            self._db.execute(
                "SELECT count(*) FROM deliveries WHERE thread=? AND started>?",
                (thread, now - 86400),
            ).fetchone()[0]
            >= limit
        ):
            raise BindingRefused
        return True

    def begin_delivery(self, thread: str, binding: str, key: str, now: int, limit: int) -> bool:
        """Reserve before submission. False means a confirmed turn needs only an ack."""
        with transaction(self._db):
            return self._reserve_delivery(thread, binding, key, now, limit)

    def _reserve_delivery(self, thread: str, binding: str, key: str, now: int, limit: int) -> bool:
        if not self.check_delivery(thread, binding, key, now, limit):
            return False
        self._db.execute(
            "INSERT INTO deliveries(binding,request,thread,started) VALUES(?,?,?,?)",
            (binding, key, thread, now),
        )
        return True

    def complete_delivery(self, thread: str, binding: str, key: str) -> None:
        if self._db.execute(
            "SELECT 1 FROM delivery_evidence WHERE binding=? AND request=? AND disposition IS NOT NULL",
            (binding, key),
        ).fetchone():
            raise BindingRefused
        if (
            self._db.execute(
                "UPDATE deliveries SET completed=1 WHERE thread=? AND binding=? AND request=? AND completed=0",
                (identifier(thread), identifier(binding), identifier(key)),
            ).rowcount
            != 1
        ):
            raise BindingRefused

        self._db.execute(
            "DELETE FROM delivery_evidence WHERE binding=? AND request=?", (binding, key)
        )

    def previous(self, request: str, parent: str | None) -> str | None:
        row = self._db.execute(
            "SELECT parent, thread, state FROM assignments WHERE request=?", (identifier(request),)
        ).fetchone()
        if row is None:
            return None
        if row[0] != parent or row[2] != "active":
            raise BindingRefused
        return identifier(row[1])

    def available(self, authorized: Iterable[str]) -> str:
        for identity in authorized:
            if not self._db.execute(
                "SELECT 1 FROM consumed WHERE identity=?", (identifier(identity),)
            ).fetchone():
                return identity
        raise BindingRefused

    def _consume(self, identity: str) -> None:
        try:
            self._db.execute("INSERT INTO consumed VALUES (?)", (identifier(identity),))
        except sqlite3.IntegrityError:
            raise BindingRefused from None

    def submit(self, request: str, identity: str, parent: str | None) -> None:
        """Commit before any stock call. A crash after this point forbids automatic retry."""
        with transaction(self._db):
            if parent is not None:
                self.lookup(parent)
            if self._db.execute(
                "SELECT 1 FROM creations WHERE request=? UNION ALL SELECT 1 FROM hosted_replacements WHERE issuance=?",
                (identifier(request), request),
            ).fetchone():
                raise BindingRefused
            self._consume(identity)
            try:
                self._db.execute(
                    "INSERT INTO assignments(request, identity, parent, state) VALUES (?,?,?,'submitted')",
                    (identifier(request), identity, parent),
                )
            except sqlite3.IntegrityError:
                raise BindingRefused from None

    def stage(
        self, request: str, identity: str, thread: str, choice: Choice, binding: str
    ) -> None:
        """The stock UUID is irrevocable. Hide this assignment until System verification."""
        try:
            count = self._db.execute(
                """
                UPDATE assignments SET thread=?,model=?,effort=?,binding=?,state='verifying'
                WHERE request=? AND identity=? AND state='submitted'
                AND NOT EXISTS(SELECT 1 FROM creations WHERE thread=?)""",
                (
                    identifier(thread),
                    choice.model,
                    choice.effort,
                    identifier(binding),
                    identifier(request),
                    identifier(identity),
                    thread,
                ),
            ).rowcount
        except sqlite3.IntegrityError:
            raise BindingRefused from None
        if count != 1:
            raise BindingRefused

    def witnessed(self, thread: str, binding: str, challenge: str, turn: str) -> None:
        """Store only the public receipt before transmitting a one-use private proof."""
        try:
            with transaction(self._db):
                count = self._db.execute(
                    """
                    UPDATE assignments SET challenge=?
                    WHERE thread=? AND binding=? AND state='verifying' AND challenge IS NULL""",
                    (identifier(challenge), identifier(thread), identifier(binding)),
                ).rowcount
                if count != 1:
                    raise BindingRefused
                self._db.execute(
                    "INSERT INTO contact_turns(turn,thread,challenge) VALUES(?,?,?)",
                    (identifier(turn), thread, challenge),
                )
        except sqlite3.IntegrityError:
            raise BindingRefused from None

    def verifications(self, thread: str) -> tuple[tuple[str, str], ...]:
        """Retain internal turns across forks and account loss, without granting parent access."""
        rows = self._db.execute(
            """
            WITH RECURSIVE lineage(id) AS (
                VALUES(?)
                UNION
                SELECT parent FROM assignments JOIN lineage ON thread=id WHERE parent IS NOT NULL
            )
            SELECT turn,challenge FROM lineage LEFT JOIN contact_turns ON thread=id""",
            (identifier(thread),),
        )
        return tuple((identifier(turn), identifier(challenge)) for turn, challenge in rows)

    def pending(self, request: str | None = None) -> list[tuple[str, str, str, str]]:
        if request is not None:
            identifier(request)
        return self._db.execute(
            """
            SELECT identity,thread,binding,challenge FROM assignments
            WHERE state='verifying' AND challenge IS NOT NULL AND (? IS NULL OR request=?)""",
            (request, request),
        ).fetchall()

    def activate(self, identity: str, thread: str, binding: str, challenge: str) -> None:
        count = self._db.execute(
            """
            UPDATE assignments SET state='active' WHERE identity=? AND thread=? AND binding=?
            AND challenge=? AND state='verifying' AND EXISTS (
                SELECT 1 FROM contact_turns t WHERE t.thread=assignments.thread
                AND t.challenge=assignments.challenge)""",
            (identifier(identity), identifier(thread), identifier(binding), identifier(challenge)),
        ).rowcount
        if count != 1:
            raise BindingRefused

    def bound(self, thread: str, binding: str, challenge: str | None = None) -> bool:
        row = self._db.execute(
            "SELECT challenge FROM assignments WHERE thread=? AND binding=? AND state='active'",
            (identifier(thread), identifier(binding)),
        ).fetchone()
        return row is not None and (challenge is None or row[0] == identifier(challenge))

    def lookup(self, thread: str) -> str:
        row = self._db.execute(
            "SELECT identity FROM assignments WHERE thread=? AND state='active'",
            (identifier(thread),),
        ).fetchone()
        if row is None:
            raise BindingRefused
        return identifier(row[0])

    def authorize_export(self, request: str, thread: str, identity: str) -> None:
        """The operator already holds the exclusive app lock. Check exact active scope."""
        if self.previous(request, None) != identifier(thread) or self.lookup(thread) != identifier(
            identity
        ):
            raise BindingRefused
        self._settled(thread)

    def repair(self, approval: Approval) -> Repair:
        repair = Repair.load(self._db, approval)
        self._settled(approval.thread)
        self.turns.check(approval.thread, interactive=False)
        return repair

    def _settled(self, thread: str) -> None:
        """Do not transfer a thread with a turn, delivery or SSH command in doubt."""
        self.turns.check(thread, interactive=True)
        if (
            self.submissions.waiting(thread)
            or self._db.execute(
                """SELECT 1 FROM open_deliveries WHERE thread=?
               UNION ALL SELECT 1 FROM ssh_commands WHERE thread=? AND state='unconfirmed'
               LIMIT 1""",
                (thread, thread),
            ).fetchone()
        ):
            raise BindingRefused

    def retirement(self, request: str, thread: str, identity: str, proof: bytes) -> str | None:
        if type(proof) is not bytes or len(proof) != 32:
            raise BindingRefused
        row = self._db.execute(
            """SELECT a.request,a.identity,a.state,r.proof,r.phase
               FROM assignments AS a JOIN retirements AS r USING(thread) WHERE a.thread=?""",
            (identifier(thread),),
        ).fetchone()
        if row is None:
            self.authorize_export(request, thread, identity)
            return None
        if row[:4] != (identifier(request), identifier(identity), "lost", proof):
            raise BindingRefused
        return str(row[4])

    def submit_retirement(self, request: str, thread: str, identity: str, proof: bytes) -> None:
        """Fence access and consume the one stock deletion attempt before dispatch."""
        with transaction(self._db):
            if self.retirement(request, thread, identity, proof) is not None:
                raise BindingRefused
            self.withdraw(request, identity)
            self._db.execute(
                "INSERT INTO retirements(thread,proof,phase) VALUES (?,?,'submitted')",
                (thread, proof),
            )

    def confirm_deletion(self, thread: str, proof: bytes) -> None:
        if (
            self._db.execute(
                "UPDATE retirements SET phase='deleted' WHERE thread=? AND proof=? AND phase='submitted'",
                (identifier(thread), proof),
            ).rowcount
            != 1
        ):
            raise BindingRefused

    def finish_retirement(self, thread: str, proof: bytes) -> None:
        with transaction(self._db):
            if (
                self._db.execute(
                    "UPDATE retirements SET phase='retired' WHERE thread=? AND proof=? AND phase='deleted'",
                    (identifier(thread), proof),
                ).rowcount
                != 1
            ):
                raise BindingRefused
            self._db.execute("DELETE FROM turn_intents WHERE thread=?", (thread,))
            self._db.execute("DELETE FROM messages WHERE thread=?", (thread,))
            self._db.execute("DELETE FROM deliveries WHERE thread=?", (thread,))
            self._db.execute("DELETE FROM ssh_commands WHERE thread=?", (thread,))
            self._db.execute(
                "UPDATE assignments SET model='',effort='' WHERE thread=? AND state='lost'",
                (thread,),
            )

    def withdraw(self, request: str, identity: str) -> None:
        """Record a grantor withdrawal. Never make an uncertain submission reusable."""
        thread = self.assigned_thread(identity)
        if thread and self.submissions.waiting(thread):
            with self.submissions.transaction():
                self._withdraw(request, identity)
                self.submissions.discard(thread)
        else:
            self._withdraw(request, identity)

    def _withdraw(self, request: str, identity: str) -> None:
        if (
            self._db.execute(
                """UPDATE assignments SET state=CASE WHEN thread IS NULL THEN 'abandoned'
                    WHEN state='verifying' THEN 'uncertain' ELSE 'lost' END
               WHERE request=? AND identity=? AND state IN ('submitted','verifying','active')""",
                (identifier(request), identifier(identity)),
            ).rowcount
            != 1
        ):
            raise BindingRefused

    def predecessor(self, request: str, thread: str, lost: str) -> tuple[str, Choice]:
        """Owner maintenance only. Exclude uncertain creation and irrevocable deletion."""
        row = self._db.execute(
            """SELECT binding,model,effort FROM assignments a
            WHERE request=? AND thread=? AND identity=? AND state IN ('active','lost')
            AND EXISTS (SELECT 1 FROM contact_turns t WHERE t.thread=a.thread AND t.challenge=a.challenge)
            AND NOT EXISTS (SELECT 1 FROM retirements r WHERE r.thread=a.thread)""",
            (identifier(request), identifier(thread), identifier(lost)),
        ).fetchone()
        if row is None:
            raise BindingRefused
        self._settled(thread)
        return identifier(row[0]), Choice(row[1], row[2])

    def replacement(self, order: Replacement) -> tuple[Choice, bytes | None]:
        """Only a settled, verified, on-demand assignment can authorize new keys."""
        old = order.prior
        previous, choice = self.predecessor(old.request, old.thread, old.identity)
        self.turns.check(old.thread, interactive=False)
        row = self._db.execute(
            """SELECT r.issuance,r.approval,r.fingerprint FROM assignments a
               JOIN creations c USING(request,thread)
               LEFT JOIN hosted_replacements r ON r.lost=a.identity
               WHERE a.request=? AND a.challenge=? AND c.parent IS a.parent AND c.held=0
               AND NOT EXISTS (SELECT 1 FROM hosted_repairs WHERE thread=a.thread)
               AND NOT EXISTS (SELECT 1 FROM assignments WHERE request=?)
               AND NOT EXISTS (SELECT 1 FROM creations WHERE request=?)
               AND NOT EXISTS (SELECT 1 FROM hosted_replacements WHERE issuance=? AND lost!=a.identity)""",
            (old.request, old.challenge, order.issuance, order.issuance, order.issuance),
        ).fetchone()
        if previous != old.binding or row is None:
            raise BindingRefused
        issuance, digest, fingerprint = row
        if issuance is not None and (issuance != order.issuance or digest != order.digest()):
            raise BindingRefused
        return choice, fingerprint

    def prepare_replacement(self, order: Replacement, store: "KeyStore") -> Message:
        """Persist the old account fence and fresh public key commitment before handoff."""
        _, expected = self.replacement(order)
        keys = store.keys(self.root, order.issuance, create=expected is None)
        old = order.prior
        if expected is None:
            with transaction(self._db):
                if self.replacement(order)[1] is not None:
                    raise BindingRefused
                self._db.execute(
                    """INSERT INTO hosted_replacements(issuance,request,lost,approval,fingerprint)
                       VALUES(?,?,?,?,?)""",
                    (order.issuance, old.request, old.identity, order.digest(), keys.fingerprint),
                )
                self._db.execute(
                    "UPDATE assignments SET state='lost' WHERE request=?", (old.request,)
                )
        elif keys.fingerprint != expected:
            raise BindingRefused
        return order.system_order(keys.setup, keys.login)

    def stage_replacement(
        self,
        request: str,
        thread: str,
        lost: str,
        previous: str,
        identity: str,
        binding: str,
        *,
        order: Replacement | None = None,
    ) -> None:
        """Consume the new identity before enrollment, retaining every previous private turn."""
        with transaction(self._db):
            original, _ = self.predecessor(request, thread, lost)
            if previous != original or previous == identifier(binding):
                raise BindingRefused
            self._consume(identifier(identity))
            if order is None:
                if self._db.execute(
                    "SELECT 1 FROM creations WHERE request=?", (request,)
                ).fetchone():
                    raise BindingRefused
            else:
                old = order.prior
                if (request, thread, lost, previous) != (
                    old.request,
                    old.thread,
                    old.identity,
                    old.binding,
                ):
                    raise BindingRefused
                _, fingerprint = self.replacement(order)
                if (
                    fingerprint is None
                    or self._db.execute(
                        """UPDATE hosted_replacements SET successor=?
                       WHERE issuance=? AND successor IS NULL""",
                        (identity, order.issuance),
                    ).rowcount
                    != 1
                ):
                    raise BindingRefused
                if (
                    self._db.execute(
                        "UPDATE creations SET fingerprint=? WHERE request=? AND held=0",
                        (fingerprint, request),
                    ).rowcount
                    != 1
                ):
                    raise BindingRefused
            self._db.execute("DELETE FROM turn_intents WHERE thread=?", (thread,))
            try:
                changed = self._db.execute(
                    """UPDATE assignments SET identity=?,binding=?,challenge=NULL,state='verifying'
                    WHERE thread=? AND identity=? AND binding=?""",
                    (identity, binding, thread, lost, previous),
                )
            except sqlite3.IntegrityError:
                raise BindingRefused from None
            if changed.rowcount != 1:
                raise BindingRefused
