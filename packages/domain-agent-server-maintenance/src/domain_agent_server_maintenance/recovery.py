"""Controller owner operations. Never merge restored state into an active home."""

import base64
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import stat
import sys
import tempfile
import time
import zipfile
from collections.abc import Generator
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

from domain_config import table, text
from domain_recovery.operations import protected, provisioned
from domain_recovery.restic import Repository, private_folder
from domain_recovery.snapshots import MAX_CATALOG, Catalog, Snapshot

from domain_agent_server_maintenance import checkpoint as checkpoint
from domain_agent_server_maintenance.activation import (
    HOME,
    SERVICE,
    UNIT,
    Refusal,
    Release,
    administration,
    controller,
    property_value,
    publish,
    require,
    systemctl,
    verify,
)

DATABASES = {
    "assignments.sqlite3": (
        "assignments",
        "creations",
        "preferences",
        "hosted_repairs",
        "hosted_replacements",
        "approval_notices",
        "setup_removals",
        "consumed",
        "contact_turns",
        "binding_checks",
        "deliveries",
        "delivery_evidence",
        "ssh_commands",
        "messages",
        "submissions",
        "turn_intents",
        "turn_steers",
        "turn_observations",
        "turn_replacements",
        "retirements",
    ),
    "audit.sqlite3": ("operations", "decisions", "finalized"),
    "uploads.sqlite3": ("nodes", "queued_inputs"),
}
# A present table alone cannot establish the version of the recovery contract.
ASSIGNMENT_COLUMNS = {
    "turn_intents": {"deadline_seen", "scope", "predecessor", "attempts", "stopped"},
    "turn_observations": {"thread", "operation", "state", "observation"},
    "turn_replacements": {"thread", "operation", "stock", "acknowledged"},
    "approval_notices": {
        "delivery",
        "digest",
        "thread",
        "binding",
        "challenge",
        "request",
        "expires",
    },
    "hosted_repairs": {"thread", "settings", "destination", "started", "witness"},
    "hosted_replacements": {"issuance", "request", "lost", "approval", "fingerprint", "successor"},
}
INPUTS = (
    "controller.json",
    "literals.json",
    "controller.sha256",
    ".codex/config.toml",
    ".codex/environments.toml",
)


def validate(root: Path) -> None:
    """Inspect only structure and consistency. Do not open a writable controller store."""
    private_folder(root)
    private_folder(root / ".codex")
    device = root.stat().st_dev
    for path in root.rglob("*"):
        checkpoint.check_entry(path, device)
    for name in (*INPUTS, *DATABASES):
        info = (root / name).lstat()
        require(info.st_mode == stat.S_IFREG | 0o600 and info.st_size > 0, "state")
    for name, tables in DATABASES.items():
        for suffix in ("-journal", "-wal", "-shm"):
            require(not os.path.lexists(root / (name + suffix)), "state")
        uri = (root / name).as_uri() + "?mode=ro&immutable=1"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            require(db.execute("PRAGMA integrity_check(1)").fetchone() == ("ok",), "state")
            require(db.execute("PRAGMA foreign_key_check").fetchone() is None, "state")
            found = {
                row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")
            }
            require(set(tables) <= found, "state")
            if name == "assignments.sqlite3":
                for table_name, columns in ASSIGNMENT_COLUMNS.items():
                    info_rows = db.execute("SELECT name FROM pragma_table_info(?)", (table_name,))
                    require(columns <= {row[0] for row in info_rows}, "state")
                require(
                    db.execute(
                        """SELECT 1 FROM assignments a WHERE (a.challenge IS NOT NULL OR a.state IN ('active','lost'))
                    AND NOT EXISTS(SELECT 1 FROM contact_turns t WHERE t.thread=a.thread AND t.challenge=a.challenge)
                    LIMIT 1"""
                    ).fetchone()
                    is None,
                    "state",
                )

    # Pending content and its authorization receipt must come from the same snapshot.
    uri = (root / "assignments.sqlite3").as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute(
            "ATTACH DATABASE ? AS drafts",
            ((root / "uploads.sqlite3").as_uri() + "?mode=ro&immutable=1",),
        )
        require(
            db.execute(
                """SELECT 1 FROM drafts.queued_inputs i LEFT JOIN submissions s USING(id)
               WHERE s.id IS NULL LIMIT 1"""
            ).fetchone()
            is None,
            "state",
        )
        for digest, content, client, body, user, assigned, state in db.execute(
            """SELECT s.digest,s.content,i.client_id,i.body,s.identity,a.identity,a.state
               FROM submissions s JOIN assignments a ON s.thread=a.thread
               LEFT JOIN drafts.queued_inputs i ON s.id=i.id"""
        ):
            require(
                state == "active"
                and user == assigned
                and isinstance(body, str)
                and isinstance(client, str)
                and hashlib.sha256(client.encode()).digest() == digest
                and hashlib.sha256(body.encode()).digest() == content,
                "state",
            )


@contextmanager
def exclusive_state(home: Path) -> Generator[None]:
    """Match the lifetime controller lock without opening or migrating any database."""
    private_folder(home)
    fd = os.open(home, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def inactive() -> None:
    require(
        property_value("ActiveState") == "inactive" and property_value("MainPID") == "0",
        "active controller",
    )


def export(release: Release, destination: Path, *, drain: bool) -> None:
    """Validate and upload only after the controller has resumed."""
    home = HOME.absolute()
    verify(release.path, release.archive)
    verify(UNIT, release.service)
    verify(release.companion, release.maintenance)
    require(
        property_value("FragmentPath") == str(UNIT.absolute())
        and property_value("NeedDaemonReload") == "no",
        "foreign unit",
    )
    running = property_value("ActiveState") == "active"
    if running and not drain:
        checkpoint.take(release, destination)
        validate(destination)
        require(controller(release.path, "prepared", home=destination), "inputs")
        return
    if running:
        release.live()
        systemctl("stop", SERVICE)
    inactive()
    try:
        with exclusive_state(home):
            require(controller(release.path, "prepared"), "inputs")
            validate(home)
            shutil.copytree(home, destination, symlinks=True)
            validate(destination)
            inactive()
    finally:
        if running:
            inactive()
            verify(release.path, release.archive)
            verify(UNIT, release.service)
            systemctl("start", SERVICE)
            for _ in range(30):
                if release.healthy():
                    break
                time.sleep(1)
            release.live()


def backup(repo: Repository, release: Release, revision: str, *, drain: bool) -> Catalog:
    require(release.path.name == revision + ".pyz", "release")
    private_folder(repo.scratch)
    with administration(), tempfile.TemporaryDirectory(dir=repo.scratch) as private:
        source = Path(private) / "controller"
        export(release, source, drain=drain)
        # Use a sibling for restic scratch so the export never contains its own work files.
        scratch = Path(private) / "restic"
        scratch.mkdir(mode=0o700)
        _, catalog = replace(repo, scratch=scratch).backup(source, revision)
        return catalog


@dataclass(frozen=True)
class Replacement:
    """A separately approved configuration for a fenced, vacant target."""

    release: Release
    settings_sha256: str

    def check(self, parent: Path) -> bytes:
        home = HOME.absolute()
        require(
            not os.path.lexists(home)
            and home.parent.resolve(strict=True) == home.parent
            and home.parent.stat().st_dev == parent.stat().st_dev,
            "state",
        )
        require(
            not os.path.lexists(UNIT)
            and property_value("LoadState") == "not-found"
            and property_value("ActiveState") == "inactive",
            "active controller",
        )
        current = protected(parent / "controller.json", 2**21)
        require(hashlib.sha256(current).hexdigest() == self.settings_sha256, "inputs")
        return current

    def prepare(self, stage: Path, settings: bytes) -> None:
        publish(stage / "controller.json", settings)
        # Only an ordinary deployment may prepare launch policy for the new home.
        (stage / "controller.sha256").unlink()
        (stage / ".codex/environments.toml").unlink()
        probe = stage.parent / "controller.pyz"
        publish(probe, self.release.archive)
        require(controller(probe, "check", home=stage), "inputs")


def restore(
    repo: Repository,
    approved: Catalog,
    revision: str,
    identifier: str | None,
    *,
    replacement: Replacement | None = None,
) -> Snapshot:
    """Verify a fresh export. Never activate a service or trust a previous staging tree."""
    selected = approved.select(identifier)
    require(selected.revision == revision, "release")
    parent = repo.scratch.parent
    private_folder(parent)
    destination = parent / "restored" if replacement is None else HOME.absolute()
    with administration():
        require(not os.path.lexists(destination), "state")
        settings = b""
        if replacement is not None:
            require(
                identifier is not None and replacement.release.path.name == revision + ".pyz",
                "release",
            )
            settings = replacement.check(parent)
        with tempfile.TemporaryDirectory(dir=parent) as private:
            stage = Path(private) / "controller"
            require(repo.restore(approved, stage, identifier) == selected, "state")
            validate(stage)
            if replacement is not None:
                replacement.prepare(stage, settings)
                replacement.check(parent)
            destination.mkdir(mode=0o700)
            try:
                stage.rename(destination)
            except OSError:
                destination.rmdir()
                raise
    return selected


def run() -> bytes:
    require(
        sys.flags.isolated == 1
        and os.geteuid() == os.getuid() > 0
        and sys.version_info >= (3, 12),
        "account",
    )
    os.umask(0o077)
    os.chdir(Path.home())
    archive = Path(sys.argv[0])
    require(archive.is_absolute(), "release")
    with zipfile.ZipFile(archive) as package:
        metadata = table(json.loads(package.read("release.json")))
    revision = text(metadata["revision"])
    release = Release(
        revision,
        text(metadata["archive"]),
        text(metadata["digest"]),
        text(metadata["unit"]),
        base64.b64encode(archive.read_bytes()).decode("ascii"),
    )
    if len(sys.argv) == 5 and sys.argv[1] == "capture":
        require(archive == release.companion.absolute(), "release")
        checkpoint.capture(sys.argv[2], sys.argv[3], sys.argv[4])
        return b""
    repo = provisioned(Path.home() / ".local/share/domain-agent-server-recovery")
    match sys.argv[1:]:
        case ["backup"] | ["backup", "--drain"]:
            return backup(repo, release, revision, drain=len(sys.argv) == 3).encode()
        case ["snapshots"]:
            return repo.snapshots().encode()
        case ["install-reconciled", identifier, settings_sha256]:
            approved = Catalog.parse(sys.stdin.buffer.read(MAX_CATALOG + 1))
            item = restore(
                repo,
                approved,
                revision,
                identifier,
                replacement=Replacement(release, settings_sha256),
            )
            return item.identifier.encode("ascii")
        case ["restore"] | ["restore", _]:
            approved = Catalog.parse(sys.stdin.buffer.read(MAX_CATALOG + 1))
            item = restore(repo, approved, revision, sys.argv[2] if len(sys.argv) == 3 else None)
            return item.identifier.encode("ascii")
        case _:
            raise Refusal("operation")


def main() -> None:
    try:
        sys.stdout.buffer.write(run())
    except Refusal as exc:
        raise SystemExit(f"Controller operation refused ({exc})") from None
    except Exception:
        raise SystemExit("Controller operation refused (recovery)") from None
