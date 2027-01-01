"""Durable boundary between a one-shot stock call and a repeatable System request."""

import sqlite3
from dataclasses import dataclass, field

from domain_agent_server.binding import BindingRefused, reference
from domain_agent_server.models import Choice
from domain_agent_server.state import transaction


@dataclass(frozen=True, slots=True)
class Order:
    request: str
    parent: str | None
    choice: Choice
    thread: str
    fingerprint: bytes


@dataclass(frozen=True, slots=True)
class Credentials:
    # Keep the original creation id for the assignment, including after a fork.
    request: str
    issuance: str | None = field(default=None, kw_only=True)

    @property
    def credential(self) -> str:
        return reference(self.request if self.issuance is None else self.issuance)


@dataclass(frozen=True, slots=True)
class Setup(Credentials):
    thread: str
    fingerprint: bytes
    identity: str
    binding: str


@dataclass(frozen=True, slots=True)
class Recovery(Setup):
    challenge: str


@dataclass(frozen=True, slots=True)
class Removal(Credentials):
    """Public fingerprints for finishing an interrupted, already authorized cleanup."""

    contact: bytes
    identity: bytes
    pin: bytes


class Creations:
    """Shares the assignment lock and transaction. Never store keys or a stock reply."""

    def __init__(self, db: sqlite3.Connection):
        self._db = db
        db.execute("""
            CREATE TABLE IF NOT EXISTS creations (
                request TEXT PRIMARY KEY,
                parent TEXT REFERENCES assignments(thread),
                model TEXT NOT NULL,
                effort TEXT NOT NULL,
                thread TEXT UNIQUE,
                fingerprint BLOB UNIQUE,
                held INTEGER NOT NULL DEFAULT 0 CHECK(held IN (0,1)),
                CHECK ((thread IS NULL)=(fingerprint IS NULL)),
                CHECK (length(fingerprint)=32),
                CHECK (thread!=parent)
            ) STRICT""")

        db.execute("""
            CREATE TABLE IF NOT EXISTS hosted_replacements (
                issuance TEXT PRIMARY KEY,
                request TEXT NOT NULL REFERENCES creations(request),
                lost TEXT UNIQUE NOT NULL REFERENCES consumed(identity),
                approval BLOB UNIQUE NOT NULL CHECK(length(approval)=32),
                fingerprint BLOB UNIQUE NOT NULL CHECK(length(fingerprint)=32),
                successor TEXT UNIQUE REFERENCES consumed(identity),
                CHECK(issuance!=request AND successor!=lost)
            ) STRICT""")
        db.execute("""
            CREATE TABLE IF NOT EXISTS setup_removals (
                request TEXT PRIMARY KEY REFERENCES creations(request),
                contact BLOB NOT NULL CHECK(length(contact)=32),
                identity BLOB NOT NULL CHECK(length(identity)=32),
                pin BLOB NOT NULL CHECK(length(pin)=32)
            ) STRICT""")

    def unfinished(self) -> list[Setup]:
        rows = self._db.execute(
            """SELECT c.request,c.thread,c.fingerprint,a.identity,a.binding,s.issuance
            FROM creations c JOIN assignments a USING(request,thread)
            LEFT JOIN hosted_replacements s ON s.request=c.request AND s.successor=a.identity
            WHERE a.state='verifying' AND a.challenge IS NULL AND c.held=0"""
        )
        return [Setup(*row[:-1], issuance=row[-1]) for row in rows]

    def retire(self, setup: Setup, removal: Removal) -> None:
        """Seal an unwitnessed assignment before touching any of its files."""
        with transaction(self._db):
            count = self._db.execute(
                """UPDATE assignments SET state='uncertain'
                WHERE request=? AND thread=? AND identity=? AND binding=?
                AND state='verifying' AND challenge IS NULL
                AND EXISTS (SELECT 1 FROM creations c WHERE c.request=assignments.request
                  AND c.thread=assignments.thread AND c.fingerprint=? AND c.held=0)""",
                (setup.request, setup.thread, setup.identity, setup.binding, setup.fingerprint),
            ).rowcount
            if (
                count != 1
                or setup.request != removal.request
                or setup.credential != removal.credential
            ):
                raise BindingRefused
            self._db.execute(
                "INSERT INTO setup_removals VALUES (?,?,?,?)",
                (removal.request, removal.contact, removal.identity, removal.pin),
            )

    def removals(self) -> list[Removal]:
        return [
            Removal(*row[:-1], issuance=row[-1])
            for row in self._db.execute(
                """SELECT r.request,r.contact,r.identity,r.pin,s.issuance FROM setup_removals r
            JOIN assignments a USING(request)
            LEFT JOIN hosted_replacements s ON s.request=a.request AND s.successor=a.identity
            WHERE a.state='uncertain' AND a.challenge IS NULL"""
            )
        ]

    def removed(self, removal: Removal) -> None:
        self._db.execute(
            "DELETE FROM setup_removals WHERE request=? AND contact=? AND identity=? AND pin=?",
            (removal.request, removal.contact, removal.identity, removal.pin),
        )

    def begin(self, request: str, parent: str | None, choice: Choice) -> None:
        """A missing stock result after this commit always holds this request."""
        with transaction(self._db):
            if parent is not None:
                self._require_parent(parent)
            try:
                count = self._db.execute(
                    """INSERT INTO creations(request,parent,model,effort)
                    SELECT ?,?,?,? WHERE NOT EXISTS(SELECT 1 FROM assignments WHERE request=?)
                    AND NOT EXISTS(SELECT 1 FROM hosted_replacements WHERE issuance=?)""",
                    (reference(request), parent, choice.model, choice.effort, request, request),
                ).rowcount
            except sqlite3.IntegrityError:
                raise BindingRefused from None
            if count != 1:
                raise BindingRefused

    def _require_parent(self, parent: str) -> None:
        if not self._db.execute(
            "SELECT 1 FROM assignments WHERE thread=? AND state='active'", (reference(parent),)
        ).fetchone():
            raise BindingRefused

    def issued(self, request: str, thread: str, fingerprint: bytes) -> Order:
        """Persist the only permitted reservation before sending anything to the System."""
        try:
            with transaction(self._db):
                count = self._db.execute(
                    """UPDATE creations SET thread=?,fingerprint=? WHERE request=? AND thread IS NULL
                       AND NOT EXISTS(SELECT 1 FROM assignments WHERE thread=?)""",
                    (reference(thread), fingerprint, reference(request), thread),
                ).rowcount
                if count != 1:
                    raise BindingRefused
                return self.order(request)
        except sqlite3.IntegrityError:
            raise BindingRefused from None

    def order(self, request: str) -> Order:
        row = self._db.execute(
            """SELECT c.parent,c.model,c.effort,c.thread,c.fingerprint FROM creations c
            LEFT JOIN assignments a USING(request) WHERE c.request=? AND c.thread IS NOT NULL AND c.held=0
            AND a.request IS NULL""",
            (reference(request),),
        ).fetchone()
        if row is None:
            raise BindingRefused
        if row[0] is not None:
            self._require_parent(row[0])
        return Order(request, row[0], Choice(row[1], row[2]), reference(row[3]), row[4])

    def outstanding(self, request: str | None = None) -> list[str]:
        if request is not None:
            reference(request)
        rows = self._db.execute(
            """SELECT c.request FROM creations c LEFT JOIN assignments a USING(request)
            WHERE a.request IS NULL AND c.held=0 AND c.thread IS NOT NULL AND (? IS NULL OR c.request=?)""",
            (request, request),
        )
        return [reference(row[0]) for row in rows]

    def hold(self, order: Order) -> None:
        """An explicit refusal is terminal for automation, including after restart."""
        with transaction(self._db):
            if self.order(order.request) != order:
                raise BindingRefused
            self._db.execute("UPDATE creations SET held=1 WHERE request=?", (order.request,))

    def accept(self, order: Order, identity: str, binding: str) -> None:
        """Consumption and entry into verification are one irreversible transition."""
        try:
            with transaction(self._db):
                if order != self.order(order.request):
                    raise BindingRefused
                self._db.execute("INSERT INTO consumed VALUES (?)", (reference(identity),))
                self._db.execute(
                    """INSERT INTO assignments(request,parent,thread,model,effort,identity,binding,state)
                    VALUES (?,?,?,?,?,?,?,'verifying')""",
                    (
                        order.request,
                        order.parent,
                        order.thread,
                        order.choice.model,
                        order.choice.effort,
                        identity,
                        reference(binding),
                    ),
                )
        except sqlite3.IntegrityError:
            raise BindingRefused from None

    def recoverable(self, request: str | None = None) -> list[Recovery]:
        """Active users and witnessed but unconfirmed exchanges can be read back."""
        if request is not None:
            reference(request)
        rows = self._db.execute(
            """SELECT c.request,c.thread,c.fingerprint,a.identity,a.binding,a.challenge,s.issuance
            FROM creations c JOIN assignments a USING(request,thread)
            LEFT JOIN hosted_replacements s ON s.request=c.request AND s.successor=a.identity
            WHERE a.state IN ('verifying','active') AND a.challenge IS NOT NULL
            AND (? IS NULL OR c.request=?)""",
            (request, request),
        )
        return [Recovery(*row[:-1], issuance=row[-1]) for row in rows]
