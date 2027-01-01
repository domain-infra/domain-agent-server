"""Owner-approved repair of one continuing assignment under the offline controller lock."""

import hashlib
import sqlite3
from dataclasses import dataclass
from pathlib import Path

from domain_agent_server.binding import BindingRefused, reference
from domain_agent_server.creations import Recovery
from domain_agent_server.models import Choice
from domain_agent_server.state import transaction
from domain_agent_server.stock import Message, frame


@dataclass(frozen=True, slots=True)
class Approval:
    request: str
    thread: str
    identity: str
    binding: str
    challenge: str
    settings: bytes

    @classmethod
    def read(cls, home: Path, record: bytes) -> "Approval":
        if len(record) > 512 or record.count(b"\n") != 1:
            raise BindingRefused
        return cls.parse(home, frame(record))

    @classmethod
    def parse(cls, home: Path, data: Message) -> "Approval":
        digest = hashlib.sha256((home / "controller.json").read_bytes()).digest()
        if data.pop("settingsSha256", None) != digest.hex() or data.keys() != {
            "request",
            "thread",
            "identity",
            "binding",
            "challenge",
        }:
            raise BindingRefused
        return cls(
            reference(data["request"]),
            reference(data["thread"]),
            reference(data["identity"]),
            reference(data["binding"]),
            reference(data["challenge"]),
            digest,
        )


@dataclass(frozen=True, slots=True)
class Repair:
    """A pending repair hides the assignment from every automatic startup path."""

    db: sqlite3.Connection
    previous: Recovery
    choice: Choice
    settings: bytes
    destination: bytes | None
    started: bool
    witness: str | None

    @classmethod
    def load(cls, db: sqlite3.Connection, approval: Approval) -> "Repair":
        row = db.execute(
            """
            SELECT c.fingerprint,a.model,a.effort,r.destination,r.started,r.witness,s.issuance
            FROM assignments a JOIN creations c USING(request,thread)
            JOIN contact_turns t ON t.thread=a.thread AND t.challenge=a.challenge
            LEFT JOIN hosted_replacements s ON s.request=c.request AND s.successor=a.identity
            LEFT JOIN hosted_repairs r ON r.thread=a.thread
            WHERE c.held=0 AND c.parent IS a.parent
            AND a.request=? AND a.thread=? AND a.identity=? AND a.binding=? AND a.challenge=?
            AND ((a.state='active' AND r.thread IS NULL)
              OR (a.state='uncertain' AND r.settings=?))""",
            (
                approval.request,
                approval.thread,
                approval.identity,
                approval.binding,
                approval.challenge,
                approval.settings,
            ),
        ).fetchone()
        if row is None:
            raise BindingRefused
        fingerprint, model, effort, destination, started, witness, issuance = row
        previous = Recovery(
            approval.request,
            approval.thread,
            fingerprint,
            approval.identity,
            approval.binding,
            approval.challenge,
            issuance=issuance,
        )
        return cls(
            db,
            previous,
            Choice(model, effort),
            approval.settings,
            destination,
            bool(started),
            witness,
        )

    def status(self) -> str:
        if self.witness is not None:
            return "witnessed"
        if self.started:
            return "unconfirmed"
        return "fenced" if self.destination is not None else "eligible"

    def fence(self, destination: bytes) -> None:
        if self.destination is not None:
            if self.destination != destination:
                raise BindingRefused
            return
        with transaction(self.db):
            if (
                self.db.execute(
                    """UPDATE assignments SET state='uncertain'
                WHERE thread=? AND challenge=? AND state='active'""",
                    (self.previous.thread, self.previous.challenge),
                ).rowcount
                != 1
            ):
                raise BindingRefused
            self.db.execute(
                "INSERT INTO hosted_repairs(thread,settings,destination) VALUES(?,?,?)",
                (self.previous.thread, self.settings, destination),
            )

    def begin(self) -> None:
        # Commit before the only contact turn. A missing witness requires intervention.
        if (
            self.db.execute(
                "UPDATE hosted_repairs SET started=1 WHERE thread=? AND started=0",
                (self.previous.thread,),
            ).rowcount
            != 1
        ):
            raise BindingRefused

    def record(self, challenge: str, turn: str) -> None:
        with transaction(self.db):
            self.db.execute(
                "INSERT INTO contact_turns(turn,thread,challenge) VALUES(?,?,?)",
                (reference(turn), self.previous.thread, reference(challenge)),
            )
            if (
                self.db.execute(
                    """UPDATE hosted_repairs SET witness=?
                WHERE thread=? AND started=1 AND witness IS NULL""",
                    (challenge, self.previous.thread),
                ).rowcount
                != 1
            ):
                raise BindingRefused

    def finish(self, fingerprint: bytes, challenge: str) -> None:
        with transaction(self.db):
            if (
                self.db.execute(
                    """DELETE FROM hosted_repairs WHERE thread=? AND settings=? AND destination=?
                AND started=1 AND witness=? AND EXISTS(SELECT 1 FROM contact_turns
                WHERE thread=hosted_repairs.thread AND challenge=hosted_repairs.witness)""",
                    (self.previous.thread, self.settings, fingerprint, reference(challenge)),
                ).rowcount
                != 1
            ):
                raise BindingRefused
            if (
                self.db.execute(
                    "UPDATE creations SET fingerprint=? WHERE request=? AND fingerprint=? AND held=0",
                    (fingerprint, self.previous.request, self.previous.fingerprint),
                ).rowcount
                != 1
            ):
                raise BindingRefused
            if (
                self.db.execute(
                    """UPDATE assignments SET challenge=?, state='active'
                WHERE thread=? AND challenge=? AND state='uncertain'""",
                    (challenge, self.previous.thread, self.previous.challenge),
                ).rowcount
                != 1
            ):
                raise BindingRefused
