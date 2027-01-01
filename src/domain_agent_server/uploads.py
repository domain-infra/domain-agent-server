"""Private virtual upload root for one authenticated client authority."""

import base64
import sqlite3
import time
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path, PurePosixPath
from uuid import UUID

from domain_agent_server.attachments import (
    LIMIT,
    ROOT,
    AttachmentRefused,
    Batch,
    Upload,
    prepare,
    references,
)
from domain_agent_server.files import FileRefused, admitted, original
from domain_agent_server.redactor import Redactor
from domain_agent_server.state import Usage, bound, database, transaction
from domain_agent_server.stock import Message

BASE = PurePosixPath(ROOT)
CAPACITY = 64 * 2**20
ENTRIES = 1024
DRAFT_MS = 24 * 60 * 60 * 1000
_SCHEMA = """
CREATE TABLE IF NOT EXISTS nodes (
    path TEXT PRIMARY KEY NOT NULL,
    parent TEXT NOT NULL,
    created INTEGER NOT NULL,
    body BLOB,
    thread TEXT,
    CHECK(body IS NOT NULL OR thread IS NULL)
) STRICT;
CREATE INDEX IF NOT EXISTS children ON nodes(parent);
CREATE TABLE IF NOT EXISTS queued_inputs (
    id TEXT PRIMARY KEY NOT NULL,
    client_id TEXT NOT NULL,
    body TEXT NOT NULL
) STRICT;
"""


class UploadRefused(Exception):
    """No client data crosses the refusal boundary."""


def client_path(value: object) -> PurePosixPath:
    if not isinstance(value, str) or not value.isprintable() or len(value.encode()) > 4096:
        raise UploadRefused
    path = PurePosixPath(value)
    if not path.is_relative_to(BASE) or str(path) != value or ".." in path.parts:
        raise UploadRefused
    parts = path.relative_to(BASE).parts
    if len(parts) > 8 or any(len(name.encode()) > 255 for name in parts):
        raise UploadRefused
    return path


def now() -> int:
    return time.time_ns() // 1_000_000


def claimed(root: Path, thread: str, rules: Redactor) -> Iterator[Upload]:
    """An exclusive owner export cannot prune drafts or initialize a missing store."""
    if str(UUID(thread)) != thread:
        raise UploadRefused
    with closing(database(root, "uploads.sqlite3", mode="ro")) as db:
        total = 0
        for index, (path, body) in enumerate(
            db.execute("SELECT path,body FROM nodes WHERE thread=? ORDER BY path", (thread,))
        ):
            total += len(body)
            if index >= ENTRIES or total > CAPACITY:
                raise UploadRefused
            client_path(path)
            admitted(path.encode(), rules)
            yield Upload(thread, path, admitted(body, rules))


def _remove(db: sqlite3.Connection, thread: str) -> None:
    if str(UUID(thread)) != thread:
        raise UploadRefused
    with transaction(db):
        parents = {
            str(row[0])
            for row in db.execute("SELECT DISTINCT parent FROM nodes WHERE thread=?", (thread,))
        }
        db.execute("DELETE FROM nodes WHERE thread=?", (thread,))
        for parent in sorted(parents, key=lambda p: len(PurePosixPath(p).parts), reverse=True):
            folder = client_path(parent)
            while folder != BASE:
                removed = db.execute(
                    "DELETE FROM nodes WHERE path=? AND body IS NULL AND NOT EXISTS(SELECT 1 FROM nodes WHERE parent=?)",
                    (str(folder), str(folder)),
                )
                if not removed.rowcount:
                    break
                folder = folder.parent


def retire_claimed(root: Path, thread: str) -> None:
    """Remove only this thread's files, without aging unrelated drafts."""
    with closing(database(root, "uploads.sqlite3", mode="rw")) as db:
        bound(db, CAPACITY)
        db.execute("PRAGMA secure_delete=ON")
        _remove(db, thread)


def _prune(db: sqlite3.Connection, cutoff: int) -> None:
    db.execute(
        "DELETE FROM nodes WHERE thread IS NULL AND body IS NOT NULL AND created<=?", (cutoff,)
    )
    for _ in range(8):
        if not db.execute(
            "DELETE FROM nodes WHERE body IS NULL AND parent!='' AND created<=? "
            "AND path NOT IN (SELECT parent FROM nodes)",
            (cutoff,),
        ).rowcount:
            break


def maintain(root: Path) -> bool:
    """Age drafts without client traffic. Never initialize a missing store."""
    with closing(database(root, "uploads.sqlite3", mode="rw")) as db:
        bound(db, CAPACITY)
        db.execute("PRAGMA secure_delete=ON")
        with transaction(db):
            _prune(db, now() - DRAFT_MS)
            entries = int(db.execute("SELECT count(*) FROM nodes WHERE parent!=''").fetchone()[0])
            return Usage(entries, ENTRIES).pressure or Usage.pages(db).pressure


class UploadStore:
    """One app-private directory per authenticated client. No host filesystem RPCs."""

    def __init__(self, root: Path, rules: Redactor):
        self.root = root
        self._rules = rules
        self._db = database(root, "uploads.sqlite3")
        try:
            bound(self._db, CAPACITY)
            self._db.execute("PRAGMA secure_delete=ON")
            self._db.executescript(_SCHEMA)
            self._db.execute(
                "INSERT OR IGNORE INTO nodes VALUES(?,?,?,NULL,NULL)", (str(BASE), "", now())
            )
            self.collect()
        except BaseException:
            self.close()
            raise

    @property
    def rules(self) -> Redactor:
        return self._rules

    def close(self) -> None:
        self._db.close()

    def collect(self) -> None:
        with transaction(self._db):
            _prune(self._db, now() - DRAFT_MS)

    def retire(self, thread: str) -> None:
        """For the app retirement workflow, after preserving selected state."""
        _remove(self._db, thread)

    def _ensure_directory(self, path: PurePosixPath, create: bool) -> None:
        current = BASE
        for part in path.relative_to(BASE).parts:
            current = current / part
            row = self._db.execute(
                "SELECT body IS NULL FROM nodes WHERE path=?", (str(current),)
            ).fetchone()
            if row is not None:
                if not row[0]:
                    raise UploadRefused
                continue
            if not create and current != path:
                raise UploadRefused
            self._insert(current, None)

    def _insert(self, path: PurePosixPath, body: bytes | None) -> None:
        if self._db.execute("SELECT count(*) FROM nodes").fetchone()[0] >= ENTRIES + 1:
            raise UploadRefused
        self._db.execute(
            "INSERT INTO nodes VALUES(?,?,?,?,NULL)", (str(path), str(path.parent), now(), body)
        )

    def _write(self, path: PurePosixPath, data: bytes) -> None:
        current = self._db.execute("SELECT body FROM nodes WHERE path=?", (str(path),)).fetchone()
        if current is not None:
            if current[0] != data:
                raise UploadRefused
            return
        if not self._db.execute(
            "SELECT 1 FROM nodes WHERE path=? AND body IS NULL", (str(path.parent),)
        ).fetchone():
            raise UploadRefused
        self._insert(path, data)

    def _request(self, method: str, params: Message) -> Message:
        path = client_path(params.get("path"))
        admitted(str(path).encode(), self._rules)
        if method == "fs/createDirectory" and params.keys() <= {"path", "recursive"}:
            recurse = params.get("recursive")
            if recurse is not None and type(recurse) is not bool:
                raise UploadRefused
            self._ensure_directory(path, recurse is not False)
            return {}
        if method == "fs/writeFile" and set(params) == {"path", "dataBase64"}:
            self._write(path, original(params["dataBase64"], self._rules))
            return {}
        if set(params) != {"path"}:
            raise UploadRefused
        row = self._db.execute(
            "SELECT created,body FROM nodes WHERE path=?", (str(path),)
        ).fetchone()
        if row is None:
            raise UploadRefused
        created, body = row
        if method == "fs/readFile" and body is not None:
            return {"dataBase64": base64.b64encode(admitted(body, self._rules)).decode("ascii")}
        if method == "fs/readDirectory" and body is None:
            children = self._db.execute(
                "SELECT path,body IS NULL FROM nodes WHERE parent=? ORDER BY path", (str(path),)
            )
            entries: list[Message] = []
            for child, is_dir in children:
                admitted(child.encode(), self._rules)
                entries.append(
                    {
                        "fileName": PurePosixPath(child).name,
                        "isDirectory": bool(is_dir),
                        "isFile": not is_dir,
                    }
                )
            return {"entries": entries}
        if method == "fs/getMetadata":
            return {
                "createdAtMs": created,
                "modifiedAtMs": created,
                "isDirectory": body is None,
                "isFile": body is not None,
                "isSymlink": False,
                "sizeBytes": len(body) if body is not None else 0,
            }
        raise UploadRefused

    def request(self, method: str, params: Message) -> Message:
        """Only the authenticated client control plane may call this interface."""
        try:
            with transaction(self._db):
                _prune(self._db, now() - DRAFT_MS)
                return self._request(method, params)
        except (sqlite3.Error, FileRefused, UnicodeError):
            raise UploadRefused from None

    def claim(self, thread: str, text: str) -> Batch:
        """Associate every file with exactly one thread before creating a remote copy."""
        try:
            with transaction(self._db):
                return claim_input(self._db, thread, text, self._rules)
        except sqlite3.Error:
            raise AttachmentRefused from None


def claim_input(db: sqlite3.Connection, thread: str, text: str, rules: Redactor) -> Batch:
    """Claim inside the caller's transaction, including a queued submission change."""
    if not db.in_transaction:
        raise AttachmentRefused
    paths = references(text)
    if not paths:
        return Batch(text, (), ())
    try:
        if str(UUID(thread)) != thread:
            raise AttachmentRefused
        _prune(db, now() - DRAFT_MS)
        uploads: list[Upload] = []
        total = 0
        for path in paths:
            client_path(path)
            admitted(path.encode(), rules)
            row = db.execute(
                "SELECT body FROM nodes WHERE path=? AND body IS NOT NULL AND (thread IS NULL OR thread=?)",
                (path, thread),
            ).fetchone()
            if row is None:
                raise AttachmentRefused
            total += len(row[0])
            if total > LIMIT:
                raise AttachmentRefused
            uploads.append(Upload(thread, path, admitted(row[0], rules)))
            db.execute("UPDATE nodes SET thread=? WHERE path=?", (thread, path))
        return prepare(thread, text, tuple(uploads))
    except (sqlite3.Error, UploadRefused, FileRefused, ValueError):
        raise AttachmentRefused from None
