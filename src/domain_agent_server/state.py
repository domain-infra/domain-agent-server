"""App-owned private SQLite files. The deployment provides a protected parent."""

import os
import sqlite3
import stat
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from domain_agent_server.binding import BindingRefused


def database(
    root: Path,
    filename: Literal["assignments.sqlite3", "audit.sqlite3", "uploads.sqlite3"],
    *,
    mode: Literal["rwc", "ro", "rw"] = "rwc",
) -> sqlite3.Connection:
    if filename not in ("assignments.sqlite3", "audit.sqlite3", "uploads.sqlite3"):
        raise BindingRefused
    info = root.lstat()
    if (
        root.resolve(strict=True) != root
        or info.st_uid != os.geteuid()
        or not stat.S_ISDIR(info.st_mode)
        or info.st_mode & 0o077
    ):
        raise BindingRefused
    path = root / filename
    flags = {"ro": os.O_RDONLY, "rw": os.O_RDWR, "rwc": os.O_RDWR | os.O_CREAT}[mode]
    fd = os.open(
        path,
        flags | os.O_NOFOLLOW | os.O_NONBLOCK,
        0o600,
    )
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o077
            or info.st_nlink != 1
        ):
            raise BindingRefused
    finally:
        os.close(fd)
    return sqlite3.connect(path.as_uri() + "?mode=" + mode, uri=True, timeout=2, autocommit=True)


@contextmanager
def transaction(db: sqlite3.Connection) -> Generator[None, None, None]:
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
        db.execute("COMMIT")
    finally:
        if db.in_transaction:
            db.execute("ROLLBACK")


def bound(
    db: sqlite3.Connection, capacity: int, *, schema: Literal["main", "drafts"] = "main"
) -> None:
    if schema not in ("main", "drafts"):
        raise ValueError
    if db.execute(f"PRAGMA {schema}.journal_mode=DELETE").fetchone()[0] != "delete":
        raise ValueError
    db.execute(f"PRAGMA {schema}.synchronous=FULL")
    db.execute("PRAGMA foreign_keys=ON")
    size = int(db.execute(f"PRAGMA {schema}.page_size").fetchone()[0])
    pages = capacity // size
    if db.execute(f"PRAGMA {schema}.max_page_count={pages}").fetchone()[0] != pages:
        raise ValueError


@dataclass(frozen=True)
class Usage:
    used: int
    capacity: int

    @property
    def pressure(self) -> bool:
        return self.used * 4 >= self.capacity * 3

    @classmethod
    def pages(cls, db: sqlite3.Connection) -> "Usage":
        """Report allocated pages that SQLite cannot already reuse."""
        size = int(db.execute("PRAGMA page_size").fetchone()[0])
        pages = int(db.execute("PRAGMA page_count").fetchone()[0])
        free = int(db.execute("PRAGMA freelist_count").fetchone()[0])
        limit = int(db.execute("PRAGMA max_page_count").fetchone()[0])
        return cls((pages - free) * size, limit * size)
