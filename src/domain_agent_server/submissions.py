"""Controller-owned queued submissions. Stock only sees an admitted turn."""

import hashlib
import sqlite3
from collections.abc import Generator
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING
from uuid import uuid4

from domain_agent_server.binding import BindingRefused
from domain_agent_server.models import Choice
from domain_agent_server.redactor import Redactor
from domain_agent_server.state import Usage, bound, database, transaction
from domain_agent_server.stock import FRAME_LIMIT
from domain_agent_server.turns import Intent
from domain_agent_server.uploads import CAPACITY, claim_input

if TYPE_CHECKING:
    from domain_agent_server.assignments import Assignments


@dataclass(frozen=True)
class Submission:
    id: str
    revision: str
    thread: str
    identity: str
    choice: Choice
    predecessor: str | None
    scope: bytes | None = field(repr=False)
    client_id: str = field(repr=False)
    text: str = field(repr=False)

    @property
    def cursor(self) -> str:
        return self.id + "/" + self.revision


class Submissions:
    """Only opaque receipts live in the assignment store. Pending inputs share upload space."""

    def __init__(self, owner: "Assignments", db: sqlite3.Connection):
        self._owner = owner
        self._db = db
        db.executescript("""
            CREATE TABLE IF NOT EXISTS submissions (
                id TEXT PRIMARY KEY,
                thread TEXT NOT NULL,
                identity TEXT NOT NULL REFERENCES consumed(identity),
                ordinal INTEGER NOT NULL,
                revision TEXT NOT NULL,
                model TEXT NOT NULL,
                effort TEXT NOT NULL,
                predecessor TEXT,
                scope BLOB CHECK(length(scope)=32),
                digest BLOB NOT NULL,
                content BLOB NOT NULL CHECK(length(content)=32),
                UNIQUE(thread, digest),
                FOREIGN KEY(thread, digest) REFERENCES messages(thread, digest)
            ) STRICT;
            CREATE INDEX IF NOT EXISTS submission_order ON submissions(thread,ordinal);
        """)

    @contextmanager
    def transaction(self) -> Generator[None]:
        """Commit dispatch and input removal together using SQLite rollback journals."""
        root = self._owner.root
        db = self._db
        try:
            with closing(database(root, "uploads.sqlite3", mode="rw")):
                path = (root / "uploads.sqlite3").as_uri() + "?mode=rw"
                db.execute("ATTACH DATABASE ? AS drafts", (path,))
            try:
                bound(db, CAPACITY, schema="drafts")
                db.execute("PRAGMA drafts.secure_delete=ON")
                with transaction(db):
                    yield
            finally:
                db.execute("DETACH DATABASE drafts")
        except sqlite3.Error:
            raise BindingRefused from None

    def waiting(self, thread: str) -> bool:
        return (
            self._db.execute(
                "SELECT 1 FROM submissions WHERE thread=? LIMIT 1", (thread,)
            ).fetchone()
            is not None
        )

    def _read(self, thread: str, key: str) -> Submission:
        row = self._db.execute(
            """SELECT s.revision,s.identity,s.model,s.effort,s.predecessor,s.scope,s.digest,s.content,i.client_id,i.body
               FROM submissions AS s JOIN drafts.queued_inputs AS i ON i.id=s.id
               WHERE s.thread=? AND s.id=?""",
            (thread, key),
        ).fetchone()
        if row is None:
            raise BindingRefused
        rev, user, model, effort, previous, scope, digest, content, client, text = row
        if (
            self._owner.lookup(thread) != user
            or hashlib.sha256(client.encode()).digest() != digest
            or hashlib.sha256(text.encode()).digest() != content
        ):
            raise BindingRefused
        return Submission(
            key, rev, thread, user, Choice(model, effort), previous, scope, client, text
        )

    def add(
        self,
        thread: str,
        identity: str,
        client: str,
        text: str,
        rules: Redactor,
        *,
        scope: bytes | None = None,
    ) -> Submission:
        with self.transaction():
            if (
                not client
                or not text
                or self._owner.lookup(thread) != identity
                or Usage.pages(self._db).pressure
            ):
                raise BindingRefused
            choice = self._owner.selected_model(thread)
            latest = self._owner.turns.latest(thread)
            key = str(uuid4())
            digest = self._owner.reserve_message(thread, client)
            claim_input(self._db, thread, text, rules)
            self._db.execute(
                """INSERT INTO submissions(id,thread,identity,ordinal,revision,model,effort,predecessor,scope,digest,content)
                   SELECT ?,?,?,COALESCE(MAX(ordinal),0)+1,?,?,?,?,?,?,? FROM submissions WHERE thread=?""",
                (
                    key,
                    thread,
                    identity,
                    str(uuid4()),
                    choice.model,
                    choice.effort,
                    latest.intent.operation if latest else None,
                    scope,
                    digest,
                    hashlib.sha256(text.encode()).digest(),
                    thread,
                ),
            )
            self._db.execute("INSERT INTO drafts.queued_inputs VALUES(?,?,?)", (key, client, text))
            return self._read(thread, key)

    def update(self, thread: str, key: str, text: str, rules: Redactor) -> Submission:
        with self.transaction():
            if not text:
                raise BindingRefused
            self._read(thread, key)
            claim_input(self._db, thread, text, rules)
            self._db.execute("UPDATE drafts.queued_inputs SET body=? WHERE id=?", (text, key))
            self._db.execute(
                "UPDATE submissions SET revision=?,content=? WHERE id=?",
                (str(uuid4()), hashlib.sha256(text.encode()).digest(), key),
            )
            return self._read(thread, key)

    def _remove(self, thread: str, key: str) -> None:
        if (
            not self._db.in_transaction
            or self._db.execute(
                "DELETE FROM submissions WHERE thread=? AND id=?", (thread, key)
            ).rowcount
            != 1
        ):
            raise BindingRefused
        if self._db.execute("DELETE FROM drafts.queued_inputs WHERE id=?", (key,)).rowcount != 1:
            raise BindingRefused

    def delete(self, thread: str, key: str) -> bool:
        with self.transaction():
            if not self._db.execute(
                "SELECT 1 FROM submissions WHERE thread=? AND id=?", (thread, key)
            ).fetchone():
                return False
            self._read(thread, key)
            self._remove(thread, key)
            return True

    def reorder(self, thread: str, keys: list[str]) -> None:
        with transaction(self._db):
            user = self._owner.lookup(thread)
            count = self._db.execute(
                "SELECT count(*) FROM submissions WHERE thread=?", (thread,)
            ).fetchone()[0]
            if len(set(keys)) != len(keys) or count != len(keys):
                raise BindingRefused
            for i, key in enumerate(keys, 1):
                if (
                    self._db.execute(
                        "UPDATE submissions SET ordinal=?,revision=? WHERE thread=? AND identity=? AND id=?",
                        (i, str(uuid4()), thread, user, key),
                    ).rowcount
                    != 1
                ):
                    raise BindingRefused

    def page(self, thread: str, cursor: str | None, limit: int) -> tuple[list[Submission], bool]:
        with self.transaction():
            self._owner.lookup(thread)
            if type(limit) is not int or not 1 <= limit <= 128:
                raise BindingRefused
            start = 0
            if cursor is not None:
                key, _, rev = cursor.partition("/")
                row = self._db.execute(
                    "SELECT ordinal FROM submissions WHERE thread=? AND id=? AND revision=?",
                    (thread, key, rev),
                ).fetchone()
                if not row:
                    raise BindingRefused
                start = row[0]
            rows = self._db.execute(
                "SELECT id FROM submissions WHERE thread=? AND ordinal>? ORDER BY ordinal LIMIT ?",
                (thread, start, limit + 1),
            ).fetchall()
            result: list[Submission] = []
            size = 0
            for (key,) in rows[:limit]:
                item = self._read(thread, key)
                size += len(item.text.encode())
                if result and size > FRAME_LIMIT:
                    break
                result.append(item)
            return result, len(result) < len(rows)

    def select(self, thread: str, key: str | None) -> Submission:
        with self.transaction():
            if key is None:
                row = self._db.execute(
                    "SELECT id FROM submissions WHERE thread=? ORDER BY ordinal LIMIT 1", (thread,)
                ).fetchone()
                if not row:
                    raise BindingRefused
                key = str(row[0])
            return self._read(thread, key)

    def ready(self, item: Submission) -> bool:
        """Only a clean end of the expected predecessor permits automatic handoff."""
        prior = self._owner.turns.latest(item.thread)
        if (
            self._owner.command_pending(item.thread)
            or self._owner.selected_model(item.thread) != item.choice
        ):
            return False
        if prior is None:
            return item.predecessor is None
        return (
            prior.intent.operation == item.predecessor
            and prior.intent.identity == item.identity
            and prior.state == "completed"
            and not prior.stopped
            and all(steer.acknowledged for steer in prior.steering)
        )

    def consume(self, intent: Intent, item: Submission) -> bytes:
        """Match what was staged, including edits and reorders during SSH verification."""
        if (
            intent.source != "interactive"
            or item.identity != intent.identity
            or item.thread != intent.thread
            or item.choice != intent.choice
            or self._owner.selected_model(item.thread) != item.choice
            or self._read(intent.thread, item.id) != item
        ):
            raise BindingRefused
        self._remove(intent.thread, item.id)
        # Only advance other messages waiting on the same predecessor.
        self._db.execute(
            "UPDATE submissions SET predecessor=? WHERE thread=? AND predecessor IS ?",
            (intent.operation, intent.thread, item.predecessor),
        )
        return hashlib.sha256(item.client_id.encode()).digest()

    def discard(self, thread: str) -> None:
        """Revoke outstanding work along with the withdrawing assignment."""
        if not self._db.in_transaction:
            raise BindingRefused
        self._db.execute(
            "DELETE FROM drafts.queued_inputs WHERE id IN (SELECT id FROM submissions WHERE thread=?)",
            (thread,),
        )
        self._db.execute("DELETE FROM submissions WHERE thread=?", (thread,))
