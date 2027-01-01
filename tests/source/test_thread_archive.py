"""All records, identifiers and upload bytes here are synthetic."""

import asyncio
import json
import subprocess
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, closing
from pathlib import Path
from uuid import UUID

import pytest
from domain_archive import Description, Limits, Receipt, Record

from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import BindingRefused
from domain_agent_server.conversations import Projection
from domain_agent_server.files import FileRefused
from domain_agent_server.models import Choice
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Refused
from domain_agent_server.stock import Message, ProtocolError
from domain_agent_server.uploads import UploadStore, claimed, retire_claimed
from tools import thread_retirement as lifecycle
from tools.qualify_threads import fixture_upload
from tools.synthetic import seed
from tools.thread_archive import Selection, collect
from tools.transcript import transcript


def test_recovery_reader_does_not_require_controller_transport():
    root = Path(__file__).resolve().parents[2]
    subprocess.run(
        [
            sys.executable,
            "-IB",
            "-c",
            "import sys; sys.path.insert(0, sys.argv[1]); "
            "sys.modules['websockets'] = sys.modules['domain_delegation'] = None; "
            "from tools.thread_retirement import recover",
            str(root),
        ],
        check=True,
    )


def key(number: int) -> str:
    return str(UUID(int=number))


FIRST = Selection(key(1), key(2), key(3))
SECOND = Selection(key(4), key(5), key(6))
RULES = Redactor([b"fixture-marker"])
CHOICE = Choice("sample", "low")


def attach(db: Assignments, row: Selection, parent: str | None = None) -> None:
    db.submit(row.request, row.identity, parent)
    seed(db, row.request, row.identity, row.thread, CHOICE)


@pytest.mark.parametrize("case", ["request", "thread", "identity", "fork", "lost", "wake", "ssh"])
def test_exclusive_export_authority(tmp_path: Path, case: str):
    with closing(Assignments(tmp_path)) as db:
        attach(db, FIRST)
        attach(db, SECOND, FIRST.thread if case == "fork" else None)
        FIRST.check(db)
        with pytest.raises(BindingRefused):
            Assignments(tmp_path)
        target = FIRST
        if case == "request":
            target = Selection(SECOND.request, FIRST.thread, FIRST.identity)
        elif case == "thread":
            target = Selection(FIRST.request, SECOND.thread, FIRST.identity)
        elif case == "identity":
            target = Selection(FIRST.request, FIRST.thread, SECOND.identity)
        elif case == "fork":
            target = SECOND
        elif case == "lost":
            db.withdraw(FIRST.request, FIRST.identity)
        elif case == "wake":
            assert db.begin_delivery(FIRST.thread, key(7), key(8), 100, 3)
        elif case == "ssh":
            db.reserve_ssh(FIRST.thread, FIRST.identity, key(9), key(10))
        with pytest.raises(BindingRefused):
            target.check(db)
        (FIRST if case == "fork" else SECOND).check(db)


class Stock:
    def __init__(self, case: str = ""):
        self.case = case
        self.pages = 0

    async def call(self, method: str, params: Message) -> Message:
        assert params["threadId"] == FIRST.thread
        if method == "thread/read":
            assert params["includeTurns"] is False
            return {
                "thread": {
                    "id": SECOND.thread if self.case == "other" else FIRST.thread,
                    "status": {"type": "active" if self.case == "active" else "notLoaded"},
                    "ephemeral": self.case == "temporary",
                    "updatedAt": 100 + int(self.case == "change" and self.pages > 0),
                    "forkedFromId": SECOND.thread if self.case == "fork" else None,
                    "preview": "private-preview",
                }
            }
        assert method == "thread/turns/list" and params["itemsView"] == "full"
        assert params["sortDirection"] == "asc"
        self.pages += 1
        assert self.pages <= 2 and params.get("cursor") == ("next" if self.pages == 2 else None)
        row: Message = {
            "id": key(21 if self.case == "duplicate" else 20 + self.pages),
            "status": "inProgress" if self.case == "busy" else "completed",
            "itemsView": "summary" if self.case == "partial" else "full",
            "items": [
                {
                    "type": "userMessage",
                    "content": [
                        {"type": "text", "text": "fixture-"},
                        {"type": "text", "text": "marker"},
                    ],
                },
                {
                    "type": "commandExecution",
                    "command": "private-command",
                    "aggregatedOutput": "private-output",
                },
                {"type": "dynamicToolCall", "arguments": "private-token"},
                {
                    "type": "agentMessage",
                    "text": f"response {self.pages} fixture-marker",
                    "id": "private-item",
                },
            ],
        }
        page: Message = {"data": [] if self.case == "empty" else [row]}
        if self.case != "missing":
            page["nextCursor"] = "next" if self.pages == 1 or self.case == "repeat" else None
        return page


@pytest.mark.parametrize(
    "case",
    [
        "change",
        "other",
        "active",
        "temporary",
        "fork",
        "duplicate",
        "busy",
        "partial",
        "empty",
        "missing",
        "repeat",
    ],
)
def test_refuse_ambiguous_history(case: str):
    async def exercise():
        return [v async for v in transcript(Stock(case), FIRST.thread, Projection(RULES))]

    with pytest.raises(ProtocolError):
        asyncio.run(exercise())


def test_selected_messages_and_exact_files(tmp_path: Path):
    source = tmp_path / "selection"
    source.mkdir(mode=0o700)
    with closing(Assignments(tmp_path)) as db:
        attach(db, FIRST)
        attach(db, SECOND)
        with closing(UploadStore(tmp_path, RULES)) as uploads:
            for i, row in enumerate((FIRST, SECOND)):
                uploads.claim(row.thread, fixture_upload(uploads, "input", i, write=True))
            fixture_upload(uploads, "draft", 2, write=True)
        before = (tmp_path / "uploads.sqlite3").read_bytes()
        asyncio.run(collect(Stock(), db, FIRST, RULES, source))
        assert before == (tmp_path / "uploads.sqlite3").read_bytes()
        with pytest.raises(FileRefused):
            list(claimed(tmp_path, FIRST.thread, Redactor([bytes([255, 0])])))
    assert [p.name for p in (source / "files").iterdir()] == ["0001.bin"]
    assert (source / "files/0001.bin").read_bytes() == bytes([255, 0, 4])
    data = (source / "conversation.jsonl").read_text()
    assert "fixture-marker" not in data and "private-" not in data
    assert FIRST.identity not in data and SECOND.thread not in data
    rows = [json.loads(line) for line in data.splitlines()]
    assert [r["turn"] for r in rows] == [1, 2]
    assert rows[1]["messages"] == [
        {"role": "user", "text": "*" * 14},
        {"role": "assistant", "text": "response 2 " + "*" * 14},
    ]
    entries = json.loads((source / "attachments.json").read_text())
    assert len(entries) == 1 and entries[0]["name"] == "input.bin"


def test_missing_store_never_becomes_empty_export(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        list(claimed(tmp_path, FIRST.thread, RULES))
    assert not list(tmp_path.iterdir())


class Deletion(Stock):
    count = 0
    fault = ""

    async def call(self, method: str, params: Message) -> Message:
        if method == "thread/delete":
            assert params == {"threadId": FIRST.thread, "savedSideChatIds": []}
            self.count += 1
            if self.fault == "lost":
                raise TimeoutError
            return {}
        if self.count and method == "thread/read":
            if self.fault == "visible":
                return {}
            raise Refused(-32600, False)
        return await super().call(method, params)


@pytest.mark.parametrize(
    "fault", ["held", "mismatch", "expired", "no-access", "lost", "visible", "cleanup", "complete"]
)
def test_restartable_retirement(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str):
    home = tmp_path / "app"
    home.mkdir(mode=0o700)
    scratch = tmp_path / "recovery"
    scratch.mkdir(mode=0o700)
    stock = Deletion()
    limits = Limits(64, 1024**2, 1024**2)
    info = Description(
        UUID(int=70), "agent-thread", FIRST.thread, 10, 11 if fault == "expired" else None
    )
    record = Record(info, Receipt(100, "a" * 64))
    source = tmp_path / "source"
    source.mkdir(mode=0o700)
    with closing(Assignments(home)) as store, closing(UploadStore(home, RULES)) as uploads:
        attach(store, FIRST)
        attach(store, SECOND)
        uploads.claim(FIRST.thread, fixture_upload(uploads, "one", 0, write=True))
        uploads.claim(SECOND.thread, fixture_upload(uploads, "two", 1, write=True))
        fixture_upload(uploads, "draft", 2, write=True)
        asyncio.run(collect(Stock(), store, FIRST, RULES, source))
    manifest = lifecycle.fingerprint(source, record, limits, scratch)
    proof = lifecycle.Recovery(record, b"x" * 32 if fault == "mismatch" else manifest)
    stock.fault = fault

    @asynccontextmanager
    async def channel(*args: object, **kwargs: object) -> AsyncGenerator[Deletion]:
        yield stock

    monkeypatch.setattr(lifecycle, "control", channel)

    async def retire() -> None:
        await lifecycle.retire(
            home=home,
            package=tmp_path,
            authorized=frozenset([FIRST.identity]) if fault == "held" else frozenset(),
            rules=RULES,
            selection=FIRST,
            limits=limits,
            work=scratch,
            withdrawn=lambda item: item == FIRST and fault != "no-access",
            recovery=lambda _: proof,
        )

    if fault in ("held", "mismatch", "expired", "no-access"):
        with pytest.raises(lifecycle.RetirementRefused):
            asyncio.run(retire())
        assert stock.count == 0
        with closing(Assignments(home)) as store:
            FIRST.check(store)
        assert len(list(claimed(home, FIRST.thread, RULES))) == 1
        return

    if fault != "complete":
        with monkeypatch.context() as patch:
            if fault == "cleanup":

                def interrupted(root: Path, thread: str) -> None:
                    retire_claimed(root, thread)
                    raise OSError

                patch.setattr(lifecycle, "retire_claimed", interrupted)
            with pytest.raises(lifecycle.RetirementRefused):
                asyncio.run(retire())
        stock.fault = ""
        if fault == "lost":
            with pytest.raises(lifecycle.RetirementRefused):
                asyncio.run(retire())
        else:
            asyncio.run(retire())
    else:
        asyncio.run(retire())
    if fault != "lost":
        asyncio.run(retire())
    assert stock.count == 1
    assert len(list(claimed(home, FIRST.thread, RULES))) == int(fault == "lost")
    assert len(list(claimed(home, SECOND.thread, RULES))) == 1
    with closing(UploadStore(home, RULES)) as uploads:
        fixture_upload(uploads, "draft", 2, write=False)
    with closing(Assignments(home)) as store:
        assert store.assigned_thread(FIRST.identity) is None
        assert store.retirement(FIRST.request, FIRST.thread, FIRST.identity, proof.pin(FIRST)) == (
            "submitted" if fault == "lost" else "retired"
        )
        with pytest.raises(BindingRefused):
            store.retirement(FIRST.request, FIRST.thread, FIRST.identity, b"x" * 32)
        with pytest.raises(BindingRefused):
            store.begin_delivery(FIRST.thread, key(22), key(23), 200, 4)
        with pytest.raises(BindingRefused):
            store.lookup(FIRST.thread)
        with pytest.raises(BindingRefused):
            store.submit(key(30), key(31), FIRST.thread)
        with pytest.raises(BindingRefused):
            store.predecessor(FIRST.request, FIRST.thread, FIRST.identity)
        assert store.available([FIRST.identity, key(33)]) == key(33)
        SECOND.check(store)
    assert not list(scratch.iterdir())


def test_export_omits_verification_only_page_and_renumbers(tmp_path: Path):
    source = tmp_path / "selection"
    source.mkdir(mode=0o700)
    with closing(Assignments(tmp_path)) as db:
        db.submit(FIRST.request, FIRST.identity, None)
        db.stage(FIRST.request, FIRST.identity, FIRST.thread, CHOICE, key(10))
        db.witnessed(FIRST.thread, key(10), key(11), key(21))
        db.activate(FIRST.identity, FIRST.thread, key(10), key(11))
        with closing(UploadStore(tmp_path, RULES)):
            asyncio.run(collect(Stock(), db, FIRST, RULES, source))
    rows = [json.loads(line) for line in (source / "conversation.jsonl").read_text().splitlines()]
    assert [r["turn"] for r in rows] == [1]
    assert rows[0]["messages"][-1]["text"] == "response 2 " + "*" * 14
