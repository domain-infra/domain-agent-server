"""Native filesystem requests use a private virtual namespace and atomic claims."""

import asyncio
import base64
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from uuid import UUID

import pytest

from domain_agent_server import uploads
from domain_agent_server.attachments import HEADER, LIMIT, REQUEST, AttachmentRefused
from domain_agent_server.redactor import Redactor
from domain_agent_server.uploads import DRAFT_MS, UploadRefused, UploadStore

ONE = str(UUID(int=1))
TWO = str(UUID(int=2))
FOLDER = "/tmp/codex-remote-attachments/draft/guest"
FILE = FOLDER + "/1-example.bin"
SECOND = FOLDER + "/2-other.bin"
RULES = Redactor([b"fixture-rule"])
DATA = b"\xff\x00\x0a*"


def write(store: UploadStore, path: str = FILE, data: bytes = DATA) -> None:
    assert store.request("fs/createDirectory", {"path": FOLDER}) == {}
    assert (
        store.request(
            "fs/writeFile", {"path": path, "dataBase64": base64.b64encode(data).decode("ascii")}
        )
        == {}
    )


def prompt(*paths: str) -> str:
    return "\n".join([HEADER, *(f"## example: {path}" for path in paths), REQUEST, "test"])


def test_draft_and_restart_then_retire(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(UploadStore(tmp_path, RULES)) as store:
        write(store)
        write(store)
        assert store.request("fs/readDirectory", {"path": FOLDER}) == {
            "entries": [{"fileName": "1-example.bin", "isDirectory": False, "isFile": True}]
        }
        info = store.request("fs/getMetadata", {"path": FILE})
        assert (
            info["sizeBytes"] == len(DATA)
            and info["isSymlink"] is False
            and info["isFile"] is True
        )
        assert store.claim(ONE, prompt(FILE)).bodies == (DATA,)
        with pytest.raises(UploadRefused):
            write(store, FILE, b"different")
    with closing(UploadStore(tmp_path, RULES)) as store:
        assert store.request("fs/readFile", {"path": FILE}) == {
            "dataBase64": base64.b64encode(DATA).decode()
        }
        assert store.claim(ONE, prompt(FILE)).bodies == (DATA,)
        with pytest.raises(AttachmentRefused):
            store.claim(TWO, prompt(FILE))
        store.retire(TWO)
        assert store.claim(ONE, prompt(FILE)).bodies == (DATA,)
        store.retire(ONE)
        with pytest.raises(UploadRefused):
            store.request("fs/readFile", {"path": FILE})
    assert (tmp_path / "uploads.sqlite3").stat().st_mode & 0o777 == 0o600
    assert not (tmp_path / "draft").exists()


def test_separate_client_roots_and_new_rule_deny_readback(tmp_path: Path):
    tmp_path.chmod(0o700)
    other = tmp_path / "other"
    other.mkdir(mode=0o700)
    with (
        closing(UploadStore(tmp_path, RULES)) as original,
        closing(UploadStore(other, RULES)) as peer,
    ):
        write(original)
        with pytest.raises(AttachmentRefused):
            peer.claim(ONE, prompt(FILE))
        with pytest.raises(UploadRefused):
            peer.request("fs/readFile", {"path": FILE})
        write(peer, FILE, b"other")
        assert peer.claim(TWO, prompt(FILE)).bodies == (b"other",)
        assert original.claim(ONE, prompt(FILE)).bodies == (DATA,)
    with closing(UploadStore(tmp_path, Redactor([DATA]))) as changed:
        with pytest.raises(UploadRefused):
            changed.request("fs/readFile", {"path": FILE})
        with pytest.raises(AttachmentRefused):
            changed.claim(ONE, prompt(FILE))


def test_transactional_claims_and_missing_file_rollback(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(UploadStore(tmp_path, RULES)) as store:
        write(store)
        with pytest.raises(AttachmentRefused):
            store.claim(ONE, prompt(FILE, SECOND))
        assert store.claim(TWO, prompt(FILE)).bodies == (DATA,)
        write(store, SECOND, b"")
        with pytest.raises(AttachmentRefused):
            store.claim(ONE, prompt(SECOND, FILE))
        assert store.claim(TWO, prompt(SECOND, FILE)).bodies == (b"", DATA)


def test_competing_threads_only_one_winner(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(UploadStore(tmp_path, RULES)) as store:
        write(store)
    barrier = threading.Barrier(2, timeout=10)

    def submit(thread: str) -> bool:
        with closing(UploadStore(tmp_path, RULES)) as connection:
            barrier.wait()
            try:
                return connection.claim(thread, prompt(FILE)).bodies == (DATA,)
            except AttachmentRefused:
                return False

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(submit, (ONE, TWO))) == [False, True]


def test_collection_and_quota_keep_claimed_originals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(uploads, "now", lambda: 1)
    monkeypatch.setattr(uploads, "ENTRIES", 4)
    with closing(UploadStore(tmp_path, RULES)) as store:
        write(store)
        write(store, SECOND)
        store.claim(ONE, prompt(FILE))
        with pytest.raises(UploadRefused):
            write(store, FOLDER + "/3")
        monkeypatch.setattr(uploads, "now", lambda: 1 + DRAFT_MS)
        store.collect()
        with pytest.raises(UploadRefused):
            store.request("fs/readFile", {"path": SECOND})
        assert store.claim(ONE, prompt(FILE)).bodies == (DATA,)
        write(store, FOLDER + "/3")
        store.retire(ONE)
        assert store.claim(TWO, prompt(FOLDER + "/3")).bodies == (DATA,)


@pytest.mark.parametrize(
    "path",
    [
        "relative",
        "/etc/passwd",
        "/tmp/codex-remote-attachments-other/input",
        FOLDER + "/../file",
        FOLDER + "//input",
        FILE + "\x00",
        FILE + "/",
        FOLDER + "/.",
        FOLDER + "/" + "x" * 256,
        FOLDER + ("/a" * 8),
    ],
)
def test_no_noncanonical_or_host_paths(tmp_path: Path, path: str):
    tmp_path.chmod(0o700)
    with closing(UploadStore(tmp_path, RULES)) as store, pytest.raises(UploadRefused):
        store.request("fs/createDirectory", {"path": path})


def test_exact_method_and_data_checks(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(UploadStore(tmp_path, RULES)) as store:
        for method, params in [
            ("fs/createDirectory", {"path": FOLDER, "recursive": False}),
            ("fs/createDirectory", {"path": FOLDER, "recursive": 1}),
            ("fs/writeFile", {"path": FILE, "dataBase64": "AQ=="}),
            ("fs/remove", {"path": FILE}),
            ("fs/readFile", {"path": FILE, "environment": "other"}),
        ]:
            with pytest.raises(UploadRefused):
                store.request(method, dict(params))
        write(store, FILE)
        with pytest.raises(UploadRefused):
            store.request("fs/createDirectory", {"path": FILE + "/child"})
        for data in ("AA==\n", "AB==", "not base64", False):
            with pytest.raises(UploadRefused):
                store.request("fs/writeFile", {"path": SECOND, "dataBase64": data})
        for blocked in (b"before fixture-rule after", b"x" * (LIMIT + 1)):
            with pytest.raises(UploadRefused):
                write(store, SECOND, blocked)
        assert not store.claim(ONE, "a prose reference to " + FILE).bodies


def test_refuse_mixing_assignment_and_client_stores(tmp_path: Path):
    from typing import cast

    from domain_agent_server.assignments import Assignments
    from domain_agent_server.binding import BindingRefused
    from domain_agent_server.models import Catalog
    from domain_agent_server.server import Channel
    from domain_agent_server.threads import Threads

    tmp_path.chmod(0o700)
    other = tmp_path / "other"
    other.mkdir(mode=0o700)
    with (
        closing(UploadStore(other, RULES)) as store,
        closing(Assignments(tmp_path)) as assignments,
        pytest.raises(BindingRefused),
    ):
        Threads(cast(Channel, object()), cast(Catalog, object()), assignments, [], uploads=store)


def test_full_database_preserves_existing_claim(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(uploads, "CAPACITY", 65536)
    with closing(UploadStore(tmp_path, RULES)) as store:
        write(store)
        store.claim(ONE, prompt(FILE))
        with pytest.raises(UploadRefused):
            write(store, SECOND, b"." * 65536)
        with pytest.raises(UploadRefused):
            store.request("fs/readFile", {"path": SECOND})
        assert store.claim(ONE, prompt(FILE)).bodies == (DATA,)
    assert (tmp_path / "uploads.sqlite3").stat().st_size <= 65536


def test_controller_collects_idle_drafts_at_expiry_and_keeps_live_claims(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    from domain_agent_server import controller

    tmp_path.chmod(0o700)
    clock = 10
    monkeypatch.setattr(uploads, "now", lambda: clock)
    monkeypatch.setattr(uploads, "ENTRIES", 8)
    with closing(UploadStore(tmp_path, RULES)) as store:
        write(store)
        write(store, SECOND)
        store.claim(ONE, prompt(FILE))
        expired = FOLDER + "/expire/empty"
        store.request("fs/createDirectory", {"path": expired})
        clock += 1
        newer = FOLDER + "/new"
        write(store, newer)
        clock = 10 + DRAFT_MS - 1
        assert uploads.maintain(tmp_path)
        clock += 1

        async def sweep() -> None:
            stop = asyncio.Event()
            original = uploads.maintain
            loop = asyncio.get_running_loop()

            def collect(home: Path) -> bool:
                assert threading.current_thread() != threading.main_thread()
                try:
                    return original(home)
                finally:
                    loop.call_soon_threadsafe(stop.set)

            monkeypatch.setattr(controller, "maintain_uploads", collect)
            await asyncio.wait_for(controller.watch_storage(tmp_path, stop), timeout=5)

        asyncio.run(sweep())
        assert capsys.readouterr().err == ""
        with closing(sqlite3.connect(tmp_path / "uploads.sqlite3")) as db:
            paths = {row[0] for row in db.execute("SELECT path FROM nodes")}
            assert FILE in paths and newer in paths
            assert SECOND not in paths and expired not in paths and FOLDER + "/expire" not in paths
        clock += DRAFT_MS
        assert not uploads.maintain(tmp_path)
        assert store.claim(ONE, prompt(FILE)).bodies == (DATA,)
        with pytest.raises(AttachmentRefused):
            store.claim(TWO, prompt(FILE))
        with pytest.raises(UploadRefused):
            store.request("fs/getMetadata", {"path": newer})


def test_upload_page_pressure_clears_after_automatic_reclamation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    tmp_path.chmod(0o700)
    clock = 10
    monkeypatch.setattr(uploads, "now", lambda: clock)
    monkeypatch.setattr(uploads, "CAPACITY", 131072)
    with closing(UploadStore(tmp_path, RULES)) as store:
        write(store, FILE, b"y" * 96000)
        assert uploads.maintain(tmp_path)
        clock += DRAFT_MS
        assert not uploads.maintain(tmp_path)
        write(store, SECOND, b"z" * 96000)
        assert uploads.maintain(tmp_path)
        assert (tmp_path / "uploads.sqlite3").stat().st_size <= 131072


def test_upload_collection_requires_existing_state_and_rolls_back_on_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    tmp_path.chmod(0o700)
    path = tmp_path / "uploads.sqlite3"
    with pytest.raises(FileNotFoundError):
        uploads.maintain(tmp_path)
    assert not path.exists()
    clock = 10
    monkeypatch.setattr(uploads, "now", lambda: clock)
    with closing(UploadStore(tmp_path, RULES)) as store, closing(sqlite3.connect(path)) as db:
        write(store)
        clock += DRAFT_MS
        db.execute("""CREATE TRIGGER stop BEFORE DELETE ON nodes WHEN OLD.body IS NULL
          BEGIN SELECT RAISE(ABORT, 'synthetic'); END""")
        with pytest.raises(sqlite3.IntegrityError):
            uploads.maintain(tmp_path)
        assert db.execute("SELECT count(*) FROM nodes WHERE path=?", (FILE,)).fetchone() == (1,)
        db.execute("DROP TRIGGER stop")
        assert not uploads.maintain(tmp_path)
        assert db.execute("SELECT count(*) FROM nodes").fetchone() == (1,)
