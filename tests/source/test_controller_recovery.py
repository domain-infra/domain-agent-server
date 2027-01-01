"""Only synthetic controller state, real database layouts and inert storage doubles."""

import base64
import hashlib
import io
import os
import shutil
import sqlite3
import subprocess
import zipfile
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import pytest
from domain_config import Invalid, Location
from domain_devtools.administration import Revision
from domain_devtools.repository import check_task
from domain_recovery.operations import preserve
from domain_recovery.restic import Repository
from domain_recovery.snapshots import Catalog, Snapshot

from domain_agent_server.assignments import Assignments
from domain_agent_server.audit import Ledger
from domain_agent_server.models import Choice
from domain_agent_server.redactor import Redactor
from domain_agent_server.uploads import UploadStore
from domain_agent_server_maintenance import activation as app
from domain_agent_server_maintenance import checkpoint as checkpoint
from domain_agent_server_maintenance import recovery as owner
from tools import recovery
from tools.runtime import maintenance_program

REVISION = "1" * 40
ITEM = Snapshot("a" * 64, "2026-12-01T01:01:01.000000000Z", REVISION, "c" * 64)
CATALOG = Catalog("example", "b" * 32, (ITEM,))


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    tmp_path.chmod(0o700)
    monkeypatch.chdir(tmp_path)
    root = app.HOME.absolute()
    root.mkdir(parents=True, mode=0o700)
    (root / ".codex").mkdir(mode=0o700)
    for entry in owner.INPUTS:
        path = root / entry
        path.write_bytes(b"synthetic")
        path.chmod(0o600)
    with (
        closing(Assignments(root)),
        closing(Ledger(root)),
        closing(UploadStore(root, Redactor([b"synthetic"]))),
    ):
        pass
    owner.validate(root)
    return root


@pytest.fixture
def release(home: Path) -> app.Release:
    data = b"synthetic"
    item = app.Release(
        REVISION,
        base64.b64encode(data).decode(),
        hashlib.sha256(data).hexdigest(),
        "@REVISION@",
        "YQ==",
    )
    app.ROOT.mkdir(mode=0o700, parents=True)
    app.UNIT.parent.mkdir(parents=True)
    app.publish(item.path, item.archive)
    app.publish(item.companion, item.maintenance)
    app.publish(app.UNIT, item.service)
    return item


@pytest.fixture
def storage(tmp_path: Path) -> Repository:
    work = tmp_path / "scratch"
    work.mkdir(mode=0o700)
    return Repository(
        "example",
        "b" * 32,
        Location("https://store.example", "bucket"),
        Path("/usr/local/bin/restic"),
        tmp_path / "grant",
        tmp_path / "password",
        work,
        60,
    )


def test_lock_exclusion_matches_deploy_and_controller(home: Path):
    with (
        app.administration(),
        pytest.raises(app.Refusal, match="concurrent operation"),
        app.administration(),
    ):
        pass
    with closing(Assignments(home)), pytest.raises(BlockingIOError), owner.exclusive_state(home):
        pass


@pytest.mark.parametrize(
    "damage",
    [
        "database",
        "missing",
        "link",
        "alias",
        "private",
        "journal",
        "fifo",
        "verification",
        "turn-intents",
        "deadline-column",
        "continuation-column",
        "delivery-evidence",
    ],
)
def test_unrecoverable_input_fails_closed(home: Path, damage: str):
    source = home / "assignments.sqlite3"
    if damage == "database":
        source.write_bytes(b"invalid")
    if damage == "missing":
        (home / "literals.json").unlink()
    if damage == "link":
        (home / "alias").symlink_to(home.parent)
    if damage == "alias":
        (home / "alias").hardlink_to(source)
    if damage == "private":
        source.chmod(0o644)
    if damage == "journal":
        (home / "uploads.sqlite3-journal").touch()
    if damage == "fifo":
        os.mkfifo(home / "pipe")

    if damage == "continuation-column":
        with closing(sqlite3.connect(source)) as db:
            db.execute("ALTER TABLE turn_intents DROP COLUMN stopped")
    if damage == "deadline-column":
        with closing(sqlite3.connect(source)) as db:
            db.execute("ALTER TABLE turn_intents DROP COLUMN deadline_seen")
    if damage == "delivery-evidence":
        with closing(sqlite3.connect(source)) as db:
            db.execute("DROP TABLE delivery_evidence")
    if damage == "turn-intents":
        with closing(sqlite3.connect(source)) as db:
            db.execute("DROP TABLE turn_intents")
    if damage == "verification":
        with closing(sqlite3.connect(source)) as db:
            db.execute("DROP TABLE contact_turns")
    with pytest.raises((app.Refusal, FileNotFoundError, sqlite3.DatabaseError)):
        owner.validate(home)


def test_refuse_unverified_controller_before_checkpoint(tmp_path: Path, release: app.Release):
    props = {
        "FragmentPath": str(app.UNIT.absolute()),
        "NeedDaemonReload": "no",
        "ActiveState": "active",
    }
    with (
        patch.object(owner, "property_value", side_effect=props.__getitem__),
        patch.object(owner, "systemctl") as service,
        patch.object(checkpoint, "take") as capture,
    ):
        props["FragmentPath"] = "/foreign"
        for drain in (False, True):
            with pytest.raises(app.Refusal, match="foreign unit"):
                owner.export(release, tmp_path / "stage", drain=drain)
        capture.assert_not_called()
        service.assert_not_called()


@pytest.mark.parametrize("case", ["busy", "interrupted", "replaced", "bad-input", "journal"])
def test_live_backup_resumes_before_validation_and_storage(
    release: app.Release, storage: Repository, case: str, monkeypatch: pytest.MonkeyPatch
):
    props = {
        "FragmentPath": str(app.UNIT.absolute()),
        "NeedDaemonReload": "no",
        "ActiveState": "active",
    }
    monkeypatch.setattr(checkpoint, "SCRATCH", storage.scratch)
    original = "a" * 32
    generation = original
    events: list[str] = []

    def show(*args: str) -> str:
        assert args[:2] == ("show", app.SERVICE)
        state = "frozen" if events[-1] == "freeze" else "running"
        return f"InvocationID={generation}\nMainPID=45\nActiveState=active\nFreezerState={state}"

    def run(args: list[str], **options: object) -> subprocess.CompletedProcess[bytes]:
        nonlocal generation
        assert args[0] == "/usr/bin/systemd-run" and "--user" in args and "--wait" in args
        assert "--property=RuntimeMaxSec=10s" in args and options["timeout"] == 35
        assert f"--property=ExecStartPre=/usr/bin/systemctl --user freeze {app.SERVICE}" in args
        assert f"--property=ExecStopPost=/usr/bin/systemctl --user thaw {app.SERVICE}" in args
        assert args[-5:-2] == [str(release.companion.absolute()), "capture", original]
        events.append("freeze")
        try:
            if case == "interrupted":
                return subprocess.CompletedProcess(args, 1)
            checkpoint.capture(original, args[-2], args[-1])
        finally:
            events.append("thaw")
        if case == "replaced":
            generation = "b" * 32
        return subprocess.CompletedProcess(args, 0)

    def prepared(archive: Path, action: str, *, home: Path) -> bool:
        assert archive == release.path and action == "prepared"
        assert events[-2:] == ["thaw", "live"] and home != app.HOME.absolute()
        events.append("prepared")
        return case != "bad-input"

    def transfer(source: Path, revision: str) -> tuple[Snapshot, Catalog]:
        assert events == ["live", "freeze", "thaw", "live", "prepared"]
        assert revision == REVISION
        owner.validate(source)
        events.append("storage")
        return ITEM, CATALOG

    if case == "journal":
        (app.HOME / "assignments.sqlite3-journal").touch(mode=0o600)
    with (
        patch.object(owner, "property_value", side_effect=props.__getitem__),
        patch.object(owner, "systemctl") as service,
        patch.object(owner, "controller", side_effect=prepared),
        patch.object(release, "live", side_effect=lambda: events.append("live")),
        patch.object(checkpoint, "systemctl", side_effect=show),
        patch.object(subprocess, "run", side_effect=run),
        patch.object(Repository, "backup", side_effect=transfer),
        owner.exclusive_state(app.HOME.absolute()),
    ):
        if case == "busy":
            assert owner.backup(storage, release, REVISION, drain=False) == CATALOG
            assert events[-1] == "storage"
        else:
            with pytest.raises(app.Refusal):
                owner.backup(storage, release, REVISION, drain=False)
            assert "storage" not in events
        assert events.count("thaw") == 1
        service.assert_not_called()
    assert not list(storage.scratch.iterdir())


@pytest.mark.parametrize("damage", ["slot", "nonempty", "link", "fifo", "hardlink", "thaw"])
def test_capture_refuses_foreign_or_unstable_state(
    home: Path, storage: Repository, damage: str, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(checkpoint, "SCRATCH", storage.scratch)
    target = storage.scratch / "slot"
    target.mkdir(mode=0o700)
    stamp = checkpoint.slot(target)
    if damage == "slot":
        stamp += "1"
    if damage == "nonempty":
        (target / "existing").touch(mode=0o600)
    if damage == "link":
        (home / "link").symlink_to(storage.scratch)
    if damage == "fifo":
        os.mkfifo(home / "fifo", mode=0o600)
    if damage == "hardlink":
        os.link(home / "controller.json", home / "second")
    generation = "c" * 32
    with (
        patch.object(checkpoint, "instance", side_effect=[generation, "d" * 32]),
        pytest.raises(app.Refusal),
    ):
        checkpoint.capture(generation, target.name, stamp)
    assert (target / "controller").exists() == (damage == "thaw")


@pytest.mark.parametrize("case", ["stock", "wrong", "missing", "extra", "nonempty", "elsewhere"])
def test_only_transient_stock_launchers_are_omitted(
    home: Path, storage: Repository, monkeypatch: pytest.MonkeyPatch, case: str
):
    monkeypatch.setattr(checkpoint, "SCRATCH", storage.scratch)
    target = storage.scratch / "slot"
    target.mkdir(mode=0o700)
    (home / "controller.json").write_bytes(b'{"package":"/opt/fixture"}')
    temporary = home / ".codex/tmp"
    temporary.mkdir(mode=0o700)
    root = home / "other" if case == "elsewhere" else temporary / "arg0-linux"
    root.mkdir(mode=0o700)
    folder = root / "codex-ABC123"
    folder.mkdir(mode=0o700)
    keep = root / "keep"
    keep.touch(mode=0o600)
    keep.write_bytes(b"retain")
    lock = folder / ".lock"
    lock.touch(mode=0o600)
    for name in ("apply_patch", "applypatch", "codex-linux-sandbox"):
        (folder / name).symlink_to("/opt/fixture/bin/codex")
    if case in {"wrong", "missing"}:
        (folder / "apply_patch").unlink()
        if case == "wrong":
            (folder / "apply_patch").symlink_to("/opt/other/bin/codex")
    if case == "extra":
        (folder / "other").touch()
    if case == "nonempty":
        lock.write_bytes(b"data")
    invocation = "a" * 32
    with patch.object(checkpoint, "instance", return_value=invocation):
        stamp = checkpoint.slot(target)
        if case == "stock":
            checkpoint.capture(invocation, target.name, stamp)
            copy = target / "controller"
            owner.validate(copy)
            assert not (copy / folder.relative_to(home)).exists()
            assert (copy / root.relative_to(home) / "keep").read_bytes() == b"retain"
        else:
            with pytest.raises(app.Refusal):
                checkpoint.capture(invocation, target.name, stamp)
    assert (folder / "applypatch").is_symlink()


@pytest.mark.parametrize("interruption", [True, False])
def test_drained_export_recovers_before_storage_even_if_interrupted(
    release: app.Release, storage: Repository, interruption: bool
):
    props = {
        "FragmentPath": str(app.UNIT.absolute()),
        "NeedDaemonReload": "no",
        "ActiveState": "active",
        "MainPID": "44",
    }
    actions: list[str] = []

    def service(action: str, unit: str) -> str:
        assert unit == app.SERVICE
        actions.append(action)
        props.update(
            ActiveState="active" if action == "start" else "inactive",
            MainPID="0" if action == "stop" else "45",
        )
        return ""

    def transfer(source: Path, revision: str) -> tuple[Snapshot, Catalog]:
        assert actions == ["stop", "start"] and revision == REVISION
        assert source != app.HOME.absolute()
        owner.validate(source)
        actions.append("backup")
        return ITEM, CATALOG

    with (
        patch.object(owner, "property_value", side_effect=props.__getitem__),
        patch.object(owner, "systemctl", side_effect=service),
        patch.object(owner, "controller", return_value=True),
        patch.object(release, "live"),
        patch.object(release, "healthy", return_value=True),
        patch.object(Repository, "backup", side_effect=transfer),
    ):
        if interruption:
            with patch.object(shutil, "copytree", side_effect=OSError), pytest.raises(OSError):
                owner.backup(storage, release, REVISION, drain=True)
            assert actions == ["stop", "start"]
        else:
            assert owner.backup(storage, release, REVISION, drain=True) == CATALOG
            assert actions == ["stop", "start", "backup"]
    assert not list(storage.scratch.iterdir())


def test_restore_is_inert_and_cannot_replace_controller(home: Path, storage: Repository):
    def materialize(catalog: Catalog, destination: Path, identifier: str | None) -> Snapshot:
        assert catalog == CATALOG and identifier is None
        shutil.copytree(home, destination)
        return ITEM

    with (
        patch.object(Repository, "restore", side_effect=materialize) as transfer,
        patch.object(owner, "systemctl") as service,
    ):
        with pytest.raises(app.Refusal, match="release"):
            owner.restore(storage, CATALOG, "2" * 40, None)
        transfer.assert_not_called()
        assert owner.restore(storage, CATALOG, REVISION, None) == ITEM
        with pytest.raises(app.Refusal, match="state"):
            owner.restore(storage, CATALOG, REVISION, ITEM.identifier)
        transfer.assert_called_once()
        service.assert_not_called()
    owner.validate(storage.scratch.parent / "restored")
    owner.validate(home)


def test_recovery_inventory_covers_every_controller_table(home: Path):
    """A writable open would silently recreate missing tables before use."""
    for name, required in owner.DATABASES.items():
        with closing(sqlite3.connect((home / name).as_uri() + "?mode=ro", uri=True)) as db:
            tables = db.execute(
                "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )
            assert {row[0] for row in tables} == set(required)


@pytest.mark.parametrize(
    "table",
    [
        "approval_notices",
        "hosted_replacements",
        "hosted_repairs",
        "turn_observations",
        "turn_replacements",
        "preferences",
        "finalized",
    ],
)
def test_incomplete_restore_never_publishes(home: Path, storage: Repository, table: str):
    def damaged(_catalog: Catalog, target: Path, _identifier: str | None) -> Snapshot:
        shutil.copytree(home, target)
        name = "audit.sqlite3" if table == "finalized" else "assignments.sqlite3"
        with closing(sqlite3.connect(target / name)) as db:
            db.execute(f"DROP TABLE {table}")
        return ITEM

    with (
        patch.object(Repository, "restore", side_effect=damaged),
        pytest.raises(app.Refusal, match="state"),
    ):
        owner.restore(storage, CATALOG, REVISION, ITEM.identifier)
    assert not (storage.scratch.parent / "restored").exists()
    owner.validate(home)


@pytest.mark.parametrize(
    ("table", "column"),
    [
        ("approval_notices", "digest"),
        ("hosted_repairs", "settings"),
        ("hosted_replacements", "fingerprint"),
        ("turn_observations", "operation"),
        ("turn_replacements", "acknowledged"),
    ],
)
def test_incomplete_recovery_columns_refused(home: Path, table: str, column: str):
    source = home / "assignments.sqlite3"
    with closing(sqlite3.connect(source)) as db:
        db.execute(f"ALTER TABLE {table} RENAME COLUMN {column} TO obsolete")
    before = source.read_bytes()
    with pytest.raises(app.Refusal, match="state"):
        owner.validate(home)
    assert source.read_bytes() == before


def test_damaged_restore_does_not_publish(home: Path, storage: Repository):
    def damaged(_catalog: Catalog, target: Path, _identifier: str | None) -> Snapshot:
        shutil.copytree(home, target)
        (target / "audit.sqlite3").unlink()
        return ITEM

    with (
        patch.object(Repository, "restore", side_effect=damaged),
        pytest.raises(FileNotFoundError),
    ):
        owner.restore(storage, CATALOG, REVISION, None)
    assert not (storage.scratch.parent / "restored").exists()


@pytest.mark.parametrize("change", ["digest", "revision", "mode", "destination"])
def test_controller_selection_before_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str
):
    tmp_path.chmod(0o700)
    path = tmp_path / "catalog"
    preserve(path, CATALOG)
    digest = "0" * 64 if change == "digest" else hashlib.sha256(CATALOG.encode()).hexdigest()
    revision = Revision(tmp_path, "2" * 40 if change == "revision" else REVISION)
    if change == "mode":
        path.chmod(0o644)
    args = ["backup"] if change == "destination" else ["restore", "--sha256", digest]
    monkeypatch.setattr(
        "sys.argv",
        [
            "recovery",
            *args,
            "--target",
            "example",
            "--wheel",
            "fixture.whl",
            "--catalog",
            str(path),
        ],
    )
    with (
        patch.object(Revision, "current", return_value=revision),
        patch.object(recovery, "package", return_value={"maintenance": "YQ=="}),
        patch("domain_recovery.maintenance.invoke") as dispatch,
        pytest.raises(Invalid),
    ):
        recovery.main()
    dispatch.assert_not_called()


def test_controller_refusal_categories():
    assert "Controller operation refused (active controller)" in recovery.REFUSALS
    assert "Controller operation refused (state)" in recovery.REFUSALS
    assert "Controller operation refused (recovery)" in recovery.REFUSALS


def test_deterministic_companion_and_tasks():
    root = Path(__file__).resolve().parents[2]
    for task in ("backup", "snapshots", "restore"):
        check_task(root, task)
    revision = Revision(root, REVISION)

    def read(path: str) -> str:
        return (root / path).read_text()

    def files(first: str, *others: str) -> list[str]:
        return [
            str(f.relative_to(root))
            for name in (first, *others)
            for f in ([root / name] if (root / name).is_file() else (root / name).rglob("*"))
            if f.is_file() and "__pycache__" not in f.parts
        ]

    with (
        patch.object(Revision, "read", side_effect=read),
        patch.object(Revision, "files", side_effect=files),
    ):
        program = maintenance_program(revision, {"revision": REVISION})
        assert program == maintenance_program(revision, {"revision": REVISION})
    with zipfile.ZipFile(io.BytesIO(program)) as archive:
        assert {
            "__main__.py",
            "domain_recovery/restic.py",
            "domain_recovery/operations.py",
            "domain_recovery/process.py",
            "domain_agent_server_maintenance/recovery.py",
            "domain_agent_server_maintenance/checkpoint.py",
        } <= set(archive.namelist())
        assert all("devtools" not in name for name in archive.namelist())


@pytest.mark.parametrize(
    "scenario",
    [
        "fresh",
        "occupied",
        "dangling",
        "installed",
        "active",
        "wrong-pin",
        "no-snapshot",
        "wrong-release",
        "broad-settings",
        "invalid-inputs",
        "changed",
        "occupied-late",
        "started-late",
        "linked-settings",
    ],
)
def test_reconciled_replacement(
    home: Path, storage: Repository, release: app.Release, scenario: str
):
    source = home.rename(storage.scratch.parent / "original")
    app.UNIT.unlink()
    settings = storage.scratch.parent / "controller.json"
    current = b"new-owner-config"
    app.publish(settings, current)
    pin = hashlib.sha256(current).hexdigest()
    identifier = ITEM.identifier
    if scenario == "occupied":
        home.mkdir()
    if scenario == "dangling":
        home.symlink_to("missing")
    if scenario == "installed":
        app.publish(app.UNIT, release.service)
    if scenario == "wrong-pin":
        pin = "0" * 64
    if scenario == "wrong-release":
        release.path = release.path.with_name("other.pyz")
    if scenario == "broad-settings":
        settings.chmod(0o640)
    if scenario == "linked-settings":
        (settings.parent / "alias").hardlink_to(settings)

    active = scenario == "active"

    def property_value(key: str) -> str:
        return {"LoadState": "not-found", "ActiveState": "active" if active else "inactive"}[key]

    def transfer(catalog: Catalog, target: Path, snapshot: str) -> Snapshot:
        nonlocal active
        assert (catalog, snapshot) == (CATALOG, identifier)
        shutil.copytree(source, target)
        if scenario == "changed":
            app.publish(settings, b"changed")
        if scenario == "occupied-late":
            home.mkdir()
        if scenario == "started-late":
            active = True
        return ITEM

    def attempt() -> Snapshot:
        return owner.restore(
            storage,
            CATALOG,
            REVISION,
            None if scenario == "no-snapshot" else identifier,
            replacement=owner.Replacement(release, pin),
        )

    with (
        patch.object(Repository, "restore", side_effect=transfer) as fetch,
        patch.object(owner, "property_value", side_effect=property_value),
        patch.object(owner, "controller", return_value=scenario != "invalid-inputs") as probe,
        patch.object(owner, "systemctl") as service,
    ):
        if scenario == "fresh":
            assert attempt() == ITEM
            probe.assert_called_once()
            assert probe.call_args.args[1] == "check"
            assert probe.call_args.kwargs["home"] != home
            assert (home / "controller.json").read_bytes() == current
            assert (home / "audit.sqlite3").read_bytes() == (source / "audit.sqlite3").read_bytes()
            assert not (home / "controller.sha256").exists()
            assert not (home / ".codex/environments.toml").exists()
            with pytest.raises(app.Refusal, match="state"):
                attempt()
            fetch.assert_called_once()
        else:
            with pytest.raises((app.Refusal, Invalid)):
                attempt()
            if scenario in ("occupied", "occupied-late"):
                assert home.is_dir() and not list(home.iterdir())
            elif scenario == "dangling":
                assert home.is_symlink()
            else:
                assert not os.path.lexists(home)
            if scenario not in ("invalid-inputs", "changed", "occupied-late", "started-late"):
                fetch.assert_not_called()
        service.assert_not_called()
    owner.validate(source)
    assert not (storage.scratch.parent / "restored").exists()


def test_install_requires_selected_snapshot_and_current_settings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    tmp_path.chmod(0o700)
    path = tmp_path / "catalog"
    preserve(path, CATALOG)
    digest = hashlib.sha256(CATALOG.encode()).hexdigest()
    args = [
        "recovery",
        "restore",
        "--target",
        "example",
        "--wheel",
        "example.whl",
        "--catalog",
        str(path),
        "--sha256",
        digest,
        "--install-reconciled",
        "e" * 64,
    ]
    monkeypatch.setattr("sys.argv", args)
    with (
        patch.object(Revision, "current", return_value=Revision(tmp_path, REVISION)),
        patch.object(recovery, "package", return_value={"maintenance": "YQ=="}),
        patch.object(recovery, "invoke", return_value=ITEM.identifier.encode()) as dispatch,
    ):
        with pytest.raises(SystemExit) as missing:
            recovery.main()
        assert missing.value.code == 2
        dispatch.assert_not_called()
        args.extend(["--snapshot", "d" * 64])
        with pytest.raises(Invalid):
            recovery.main()
        dispatch.assert_not_called()
        args[-1] = ITEM.identifier
        recovery.main()
        dispatch.assert_called_once()
        assert dispatch.call_args.args[2:] == (
            ["install-reconciled", ITEM.identifier, "e" * 64],
            CATALOG.encode(),
        )
        dispatch.return_value = b"other"
        with pytest.raises(Invalid):
            recovery.main()
        assert dispatch.call_count == 2


def test_missing_witness_refuses_controller_restore(home: Path):
    from uuid import uuid4

    request, identity, thread, binding, challenge, turn = (str(uuid4()) for _ in range(6))
    with closing(Assignments(home)) as store:
        store.submit(request, identity, None)
        store.stage(request, identity, thread, Choice("fixture", "normal"), binding)
        store.witnessed(thread, binding, challenge, turn)
        store.activate(identity, thread, binding, challenge)
    owner.validate(home)
    with closing(sqlite3.connect(home / "assignments.sqlite3")) as db:
        db.execute("DELETE FROM contact_turns")
        db.commit()
    with pytest.raises(app.Refusal):
        owner.validate(home)


@pytest.mark.parametrize("mutation", ["missing", "orphan", "swapped", "changed"])
def test_submissions_restore_requires_paired_state(home: Path, mutation: str):
    from uuid import uuid4

    from tools.synthetic import seed

    request, identity, thread = (str(uuid4()) for _ in range(3))
    with closing(Assignments(home)) as db:
        db.submit(request, identity, None)
        seed(db, request, identity, thread, Choice("fixture", "high"))
        db.submissions.add(thread, identity, "key", "fixture", Redactor([]))
    owner.validate(home)
    with closing(sqlite3.connect(home / "uploads.sqlite3", autocommit=True)) as store:
        store.execute(
            {
                "missing": "DELETE FROM queued_inputs",
                "orphan": "INSERT INTO queued_inputs VALUES('orphan','orphan','orphan')",
                "swapped": "UPDATE queued_inputs SET client_id='another'",
                "changed": "UPDATE queued_inputs SET body='replaced'",
            }[mutation]
        )
    with pytest.raises(app.Refusal):
        owner.validate(home)
