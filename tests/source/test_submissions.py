"""Durability boundaries for the controller's private pending inputs."""

import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import uuid4

import pytest

from domain_agent_server.assignments import Assignments
from domain_agent_server.attachments import HEADER, REQUEST, ROOT, AttachmentRefused
from domain_agent_server.binding import BindingRefused
from domain_agent_server.models import Choice
from domain_agent_server.redactor import Redactor
from domain_agent_server.turns import Intent
from domain_agent_server.uploads import UploadStore
from tools.synthetic import seed

USER, THREAD, REQUEST_ID, OTHER, PEER = (str(uuid4()) for _ in range(5))
MODEL = Choice("fixture", "high")
RULES = Redactor([b"private-marker"])
TEXT = "private queued text"
CLIENT = "private client key"


def provision(db: Assignments) -> None:
    for request, user, thread in ((REQUEST_ID, USER, THREAD), (str(uuid4()), OTHER, PEER)):
        db.submit(request, user, None)
        seed(db, request, user, thread, MODEL)


def test_submissions_survive_restart_and_move_into_one_receipt(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db, closing(UploadStore(tmp_path, RULES)):
        provision(db)
        q = db.submissions
        first = q.add(THREAD, USER, CLIENT, TEXT, RULES)
        assert q.select(THREAD, None) == first
        assert "private" not in repr(first)
        with pytest.raises(BindingRefused):
            db.check_message(THREAD, CLIENT)
        with pytest.raises(BindingRefused):
            q.add(THREAD, USER, CLIENT, "duplicate", RULES)
        with pytest.raises(BindingRefused):
            q.add(THREAD, OTHER, "new", TEXT, RULES)
        with pytest.raises(BindingRefused):
            q.select(PEER, first.id)
        with pytest.raises(BindingRefused):
            db.authorize_export(REQUEST_ID, THREAD, USER)
        assert not q.delete(PEER, first.id)
        assert not q.waiting(PEER)
        assert db.submissions.page(THREAD, None, 1) == ([first], False)
        raw = (tmp_path / "assignments.sqlite3").read_bytes()
        assert TEXT.encode() not in raw and CLIENT.encode() not in raw
    with closing(Assignments(tmp_path)) as db, closing(UploadStore(tmp_path, RULES)):
        assert db.submissions.select(THREAD, first.id) == first
        intent = Intent(THREAD, USER, MODEL, "interactive")
        assert db.reserve_turn(intent, queued=first)
        assert not db.submissions.waiting(THREAD)
        assert TEXT.encode() not in (tmp_path / "uploads.sqlite3").read_bytes()
    with closing(Assignments(tmp_path)) as db, closing(UploadStore(tmp_path, RULES)):
        [receipt] = db.turns.pending()
        assert (
            receipt.intent == intent
            and receipt.message_digest == hashlib.sha256(CLIENT.encode()).digest()
        )
        assert not db.submissions.waiting(THREAD)
        with pytest.raises(BindingRefused):
            db.reserve_turn(intent, queued=first)
        with pytest.raises(BindingRefused):
            db.check_message(THREAD, CLIENT)


@pytest.mark.parametrize(
    "change", ["edit", "reorder", "delete", "lost", "other", "model", "pending"]
)
def test_submissions_recheck_before_dispatch(tmp_path: Path, change: str):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db, closing(UploadStore(tmp_path, RULES)):
        provision(db)
        q = db.submissions
        first = q.add(THREAD, USER, CLIENT, TEXT, RULES)
        second = q.add(THREAD, USER, "next", "later", RULES)
        assert q.page(THREAD, None, 1) == ([first], True)
        assert q.page(THREAD, first.cursor, 1) == ([second], False)
        with pytest.raises(BindingRefused):
            q.page(PEER, first.cursor, 1)
        with pytest.raises(BindingRefused):
            q.reorder(THREAD, [first.id, first.id])
        with pytest.raises(BindingRefused):
            q.reorder(THREAD, [second.id, str(uuid4())])
        assert q.page(THREAD, None, 2) == ([first, second], False)
        intent = Intent(THREAD, USER, MODEL, "interactive")
        if change == "edit":
            newer = q.update(THREAD, first.id, "changed", RULES)
            assert newer.text == "changed" and newer.client_id == first.client_id
            q.update(THREAD, first.id, TEXT, RULES)
        elif change == "reorder":
            q.reorder(THREAD, [second.id, first.id])
            assert q.select(THREAD, None).id == second.id
        elif change == "delete":
            assert q.delete(THREAD, first.id)
            assert not q.delete(THREAD, first.id)
        elif change == "lost":
            with pytest.raises(BindingRefused):
                db.withdraw(str(uuid4()), USER)
            assert q.select(THREAD, None) == first
            db.withdraw(REQUEST_ID, USER)
            assert not q.waiting(THREAD)
            assert TEXT.encode() not in (tmp_path / "uploads.sqlite3").read_bytes()
        elif change == "other":
            intent = Intent(PEER, OTHER, MODEL, "interactive")
        elif change == "model":
            intent = Intent(THREAD, USER, Choice("different", "high"), "interactive")
        else:
            assert db.reserve_turn(intent)
        with pytest.raises(BindingRefused):
            db.reserve_turn(intent, queued=first)
        with pytest.raises(BindingRefused):
            db.check_message(THREAD, CLIENT)
        if change in ("edit", "reorder", "delete", "lost"):
            with pytest.raises(BindingRefused):
                q.page(THREAD, first.cursor, 1)
        else:
            assert q.select(THREAD, first.id) == first


def test_submissions_rollback_attachments_and_message_together(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db, closing(UploadStore(tmp_path, RULES)) as store:
        provision(db)
        path = ROOT + "synthetic/input"
        text = f"{HEADER}\n## file: {path}\n{REQUEST}\ncheck"
        store.request("fs/createDirectory", {"path": ROOT + "synthetic"})
        store.request("fs/writeFile", {"path": path, "dataBase64": "YWJj"})
        with closing(sqlite3.connect(tmp_path / "uploads.sqlite3", autocommit=True)) as test:
            test.execute(
                "CREATE TRIGGER hold BEFORE INSERT ON queued_inputs BEGIN SELECT RAISE(ABORT,'held'); END"
            )
            with pytest.raises(BindingRefused):
                db.submissions.add(THREAD, USER, CLIENT, text, RULES)
            assert not db.submissions.waiting(THREAD)
            db.check_message(THREAD, CLIENT)
            assert test.execute("SELECT thread FROM nodes WHERE path=?", (path,)).fetchone() == (
                None,
            )
            test.execute("DROP TRIGGER hold")
            item = db.submissions.add(THREAD, USER, CLIENT, text, RULES)
            with pytest.raises(AttachmentRefused):
                db.submissions.add(PEER, OTHER, CLIENT, text, RULES)
            db.check_message(PEER, CLIENT)
            assert store.claim(THREAD, item.text).bodies == (b"abc",)
            test.execute("UPDATE queued_inputs SET body='wrong'")
            with pytest.raises(BindingRefused):
                db.submissions.select(THREAD, item.id)


@pytest.mark.parametrize("case", ["clean", "stop", "interrupted", "superseded", "choice"])
def test_submissions_require_exact_predecessor(tmp_path: Path, case: str):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db, closing(UploadStore(tmp_path, RULES)):
        provision(db)
        q = db.submissions
        intent = Intent(THREAD, USER, MODEL, "interactive")
        assert db.reserve_turn(intent)
        stock = str(uuid4())
        db.accept_turn(intent, stock)
        first = q.add(THREAD, USER, CLIENT, TEXT, RULES)
        second = q.add(THREAD, USER, "another", "later", RULES)
        assert not q.ready(first)
        if case == "stop":
            db.stop_turn(THREAD, stock)
        db.finish_turn(
            intent,
            {"id": stock, "status": "interrupted" if case == "interrupted" else "completed"},
        )
        if case == "choice":
            db.select_model(THREAD, Choice("new", "low"))
        if case == "superseded":
            newer = Intent(THREAD, USER, MODEL, "interactive")
            stock = str(uuid4())
            assert db.reserve_turn(newer)
            db.accept_turn(newer, stock)
            db.finish_turn(newer, {"id": stock, "status": "completed"})
        assert q.ready(first) == (case == "clean")
        if case == "clean":
            next_turn = Intent(THREAD, USER, MODEL, "interactive")
            assert db.reserve_turn(next_turn, queued=first)
            new_head = q.select(THREAD, None)
            assert new_head.id == second.id and new_head.predecessor == next_turn.operation
            assert not q.ready(new_head)
            stock = str(uuid4())
            db.accept_turn(next_turn, stock)
            db.finish_turn(next_turn, {"id": stock, "status": "completed"})
            assert q.ready(new_head)
