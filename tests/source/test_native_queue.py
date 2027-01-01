"""Native client queue checks on one in-memory stock pipe. No provider, login or host."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import closing
from pathlib import Path
from typing import cast

import pytest

from domain_agent_server import approval_wakes, client_queue, contact
from domain_agent_server.allowance import Sample, Usage
from domain_agent_server.assignments import Assignments, identifier
from domain_agent_server.binding import BindingRefused, DomainUser
from domain_agent_server.models import Choice
from domain_agent_server.native import Client, Session, decode, encode
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import Message, mapping
from domain_agent_server.threads import Threads, selection
from domain_agent_server.uploads import UploadStore
from tests.source import test_threads as fixtures

denied = fixtures.denied
uid = fixtures.uid
THREAD = uid(51)
OWNER = fixtures.user(1)
EMPTY: Message = {"data": [], "nextCursor": None}


class Meter(Usage):
    def __init__(self):
        self.state = "ready"

    async def read(self, thread: str, choice: Choice) -> Sample | None:
        if self.state == "missing":
            return None
        return await fixtures.usage_reader(
            allowed=self.state != "spent",
            account="other" if self.state == "changed" else "fixture",
        ).read(thread, choice)


class Setup:
    def __init__(self, db: Assignments, uploads: UploadStore, monkeypatch: pytest.MonkeyPatch):
        self.pipe = fixtures.Pipe()
        self.db = db
        self.meter = Meter()
        self.app = Threads(
            self.pipe.transport, fixtures.models, db, [OWNER], uploads=uploads, usage=self.meter
        )
        self.client = Client({}, fixtures.models, uploads, self.app)
        self.stock: Message = EMPTY
        self.verified = asyncio.Event()
        self.proceed = asyncio.Event()
        self.proceed.set()
        self.changed = False
        call = self.pipe.transport.call

        async def stock(method: str, params: Message) -> Message:
            if method.startswith("thread/queue/"):
                assert method == client_queue.LIST
                assert params == {"threadId": THREAD, "limit": 1}
                return self.stock
            return await call(method, params)

        async def verified(user: DomainUser, thread: str) -> str:
            assert user == OWNER and thread == THREAD
            self.verified.set()
            await self.proceed.wait()
            return uid(999) if self.changed else db.verifications(thread)[0][1]

        async def poll(user: DomainUser) -> approval_wakes.Poll:
            assert user == OWNER
            return approval_wakes.Poll((), False)

        monkeypatch.setattr(self.pipe.transport, "call", stock)
        monkeypatch.setattr(contact, "verified", verified)
        monkeypatch.setattr(approval_wakes, "poll", poll)

    async def create(self) -> None:
        task = asyncio.create_task(self.app.create(request=uid(31)))
        self.pipe.send(fixtures.reply(await self.pipe.expect("thread/start"), 51))
        assert await task == THREAD


class Peer:
    def __init__(self, app: Setup):
        self.session = Session(app.client)
        self.frames: list[Message] = []
        self.broken = False
        self.serial = 1

    def publish(self, line: str) -> None:
        frame = decode(line)
        if self.broken and "method" in frame:
            raise BrokenPipeError
        self.frames.append(frame)

    def events(self) -> list[object]:
        return [f["method"] for f in self.frames if "method" in f]

    async def connect(self) -> None:
        await self.session.dispatch(
            encode(
                {
                    "method": "initialize",
                    "id": 1,
                    "params": {"clientInfo": {"name": "lab", "version": "1"}},
                }
            ),
            self.publish,
        )
        assert self.frames.pop() == {"id": 1, "result": {}}

    async def call(self, method: str, *, refuse: bool = False, **args: object) -> Message:
        self.serial += 1
        serial = self.serial
        start = len(self.frames)
        await self.session.dispatch(
            encode(
                {
                    "id": serial,
                    "method": "thread/queue/" + method,
                    "params": {"threadId": THREAD, **args},
                }
            ),
            self.publish,
        )
        [response] = [f for f in self.frames[start:] if f.get("id") == serial]
        if refuse:
            assert response == {
                "id": serial,
                "error": {"code": -32602, "message": "REQUEST_REFUSED"},
            }
            return {}
        return mapping(response["result"])

    async def add(self, key: str, text: str) -> str:
        result = await self.call("add", clientUserMessageId=key, input=body(text))
        item = mapping(result["queuedSubmission"])
        assert item["clientUserMessageId"] == key
        return identifier(item["id"])


def body(text: str) -> list[Message]:
    return [{"type": "text", "text": text, "text_elements": []}]


def exercise(
    path: Path, patch: pytest.MonkeyPatch, run: Callable[[Setup], Awaitable[None]]
) -> None:
    path.chmod(0o700)

    async def main(db: Assignments, uploads: UploadStore):
        async with asyncio.timeout(6):
            setup = Setup(db, uploads, patch)
            await setup.create()
            await run(setup)

    with (
        closing(Assignments(path)) as db,
        closing(UploadStore(path, Redactor([b"hide-this"]))) as uploads,
    ):
        asyncio.run(main(db, uploads))


def test_native_queue_updates_pages_redaction_and_manual_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def run(lab: Setup):
        writer, reader, detached, broken = [Peer(lab) for _ in range(4)]
        for peer in (writer, reader, detached, broken):
            await peer.connect()
            assert await peer.call("list") == EMPTY
        detached.session.close()
        broken.broken = True
        a = await writer.add("draft-a", "secret hide-this")
        b = await writer.add("draft-b", "second")
        assert reader.frames[-1] == {
            "method": "thread/queue/changed",
            "params": {"threadId": THREAD},
        }
        assert reader.events() == ["thread/queue/changed"] * 2 and not detached.events()
        first = await reader.call("list", limit=1)
        assert len(cast(list[object], first["data"])) == 1
        assert "hide-this" not in encode(first)
        assert "hide-this" not in str(writer.frames)
        second = await reader.call("list", cursor=first["nextCursor"])
        assert second == {
            "data": [{"id": b, "clientUserMessageId": "draft-b", "input": body("second")}],
            "nextCursor": None,
        }
        await writer.call("reorder", queuedSubmissionIds=[a, a], refuse=True)
        await writer.call("reorder", queuedSubmissionIds=[b, a])
        await reader.call("list", cursor=first["nextCursor"], refuse=True)
        await reader.call("update", input=body("revised"), queuedSubmissionId=b)
        assert await writer.call("delete", queuedSubmissionId=a) == {"deleted": True}
        assert await writer.call("delete", queuedSubmissionId=a) == {"deleted": False}
        await writer.call("add", clientUserMessageId="draft-a", input=body("again"), refuse=True)
        await writer.call("start", queuedSubmissionId=a, refuse=True)
        start = asyncio.create_task(writer.call("start", queuedSubmissionId=b))
        await lab.pipe.start(71)
        params = mapping(lab.pipe.calls[-1]["params"])
        assert params["input"] == [{"type": "text", "text": "revised"}]
        assert params["environments"] == selection(OWNER)
        assert params["model"] == "fixture-model" and params["effort"] == "normal"
        assert params["approvalsReviewer"] == "auto_review"
        lab.pipe.send(fixtures.end(51, 71))
        assert mapping((await start)["turn"])["id"] == uid(71)
        for peer in (reader, writer):
            assert peer.events() == ["thread/queue/changed"] * 6 + [
                "turn/started",
                "turn/completed",
            ]
        assert not detached.events() and not broken.events()
        assert await reader.call("list") == EMPTY
        await reader.call("start", refuse=True)
        assert not lab.pipe.written.qsize()

    exercise(tmp_path, monkeypatch, run)


@pytest.mark.parametrize(
    "state",
    [
        "clean",
        "stop",
        "spent",
        "changed",
        "missing",
        "binding",
        "edit",
        "delete",
        "shutdown",
        "model",
        "denied",
        "stock",
    ],
)
def test_native_queue_auto_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, state: str, denied: set[str]
):
    async def run(lab: Setup):
        peer = Peer(lab)
        await peer.connect()
        ready = asyncio.Event()
        active = asyncio.create_task(lab.app.turn(THREAD, "one", on_started=lambda _: ready.set()))
        await lab.pipe.start(71)
        await ready.wait()
        item = await peer.add("next", "work")
        await peer.call("start", refuse=True)
        if state == "stop":
            lab.db.stop_turn(THREAD, uid(71))
        lab.pipe.send(fixtures.end(51, 71))
        await active
        lab.meter.state = state
        stop = asyncio.Event()
        if state == "model":
            lab.db.select_model(THREAD, Choice("future-model", "new"))
        if state == "denied":
            denied.add(OWNER.identity)
        if state == "stock":
            lab.stock = {"data": [{"id": uid(52)}]}
        if state == "binding":
            lab.changed = True
        if state in ("edit", "delete", "shutdown"):
            lab.proceed.clear()
        task = asyncio.create_task(lab.app.start_queued(THREAD, None, stop=stop))
        if not lab.proceed.is_set():
            await lab.verified.wait()
            if state == "shutdown":
                stop.set()
            elif state == "edit":
                await peer.call("update", queuedSubmissionId=item, input=body("new"))
            else:
                await peer.call("delete", queuedSubmissionId=item)
            lab.proceed.set()
        if state == "clean":
            await lab.pipe.start(72)
            lab.pipe.send(fixtures.end(51, 72))
            assert (await task)["id"] == uid(72)
            assert not lab.db.submissions.waiting(THREAD)
            assert peer.events() == ["thread/queue/changed", "turn/started", "turn/completed"]
        else:
            with pytest.raises(BindingRefused):
                await task
            assert lab.db.submissions.waiting(THREAD) == (state != "delete")
            if state == "edit":
                assert lab.db.submissions.select(THREAD, None).text == "new"
        assert lab.pipe.written.empty()

    exercise(tmp_path, monkeypatch, run)


def test_native_queue_restart_fifo_drain(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    async def before(setup: Setup):
        peer = Peer(setup)
        await peer.connect()
        a = await peer.add("first", "one")
        b = await peer.add("second", "two")
        await peer.call("reorder", queuedSubmissionIds=[b, a])
        peer.session.close()

    async def after(db: Assignments, uploads: UploadStore):
        async with asyncio.timeout(5):
            lab = Setup(db, uploads, monkeypatch)
            peer = Peer(lab)
            await peer.connect()
            await peer.call("list")
            stop = asyncio.Event()
            reports: list[str] = []
            task = asyncio.create_task(
                lab.app.watch_wakes(stop, lambda _, stage: reports.append(stage), interval=300)
            )
            lab.pipe.send(fixtures.reply(await lab.pipe.expect("thread/resume"), 51))
            for index, text in enumerate(("two", "one"), 71):
                await lab.pipe.start(index)
                assert mapping(lab.pipe.calls[-1]["params"])["input"] == [
                    {"type": "text", "text": text}
                ]
                if index == 72:
                    stop.set()
                    assert not task.done()
                lab.pipe.send(fixtures.end(51, index))
            await task
            assert reports == ["queued", "queued"]
            assert peer.events() == ["thread/queue/changed", "turn/started", "turn/completed"] * 2
            assert not db.submissions.waiting(THREAD)
            assert lab.pipe.written.empty()

    exercise(tmp_path, monkeypatch, before)
    with (
        closing(Assignments(tmp_path)) as db,
        closing(UploadStore(tmp_path, Redactor([]))) as uploads,
    ):
        asyncio.run(after(db, uploads))


def test_native_queue_watches_after_interactive_turn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def run(lab: Setup):
        peer = Peer(lab)
        await peer.connect()
        active = asyncio.create_task(lab.app.turn(THREAD, "work"))
        await lab.pipe.start(71)
        stop = asyncio.Event()
        watcher = asyncio.create_task(
            lab.app.watch_wakes(stop, lambda _, stage: stop.set(), interval=300)
        )
        await peer.add("queued", "continue")
        await asyncio.sleep(0)
        assert lab.pipe.written.empty()
        lab.pipe.send(fixtures.end(51, 71))
        await active
        await lab.pipe.start(72)
        lab.pipe.send(fixtures.end(51, 72))
        await watcher
        assert peer.events() == ["thread/queue/changed", "turn/started", "turn/completed"]

    exercise(tmp_path, monkeypatch, run)


def test_native_queue_request_boundary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    async def run(lab: Setup):
        peer = Peer(lab)
        await peer.connect()
        args: Message = {"clientUserMessageId": "one", "input": body("draft")}
        invalid: list[Message] = [
            {"threadId": uid(99)},
            {"input": []},
            {"input": body("")},
            {"input": body("bad") * 2},
            {"input": [{"type": "image", "url": "file:///tmp"}]},
            {"clientUserMessageId": None},
            {"clientUserMessageId": "hide-this"},
            {"responsesapiClientMetadata": {"private": "value"}},
            {"environments": []},
            {"approvalPolicy": "never"},
            {"model": "future-model"},
        ]
        for case in invalid:
            await peer.call("add", refuse=True, **(args | case))
        await peer.call("list", cursor="bad", refuse=True)
        await peer.call("list", limit=True, refuse=True)
        await peer.call("start", effort="extended", refuse=True)
        await peer.call("reorder", queuedSubmissionIds=None, refuse=True)
        lab.stock = {"data": [], "nextCursor": "extra"}
        await peer.call("add", refuse=True, **args)
        lab.stock = EMPTY
        assert not lab.db.submissions.waiting(THREAD)
        monkeypatch.setattr(client_queue, "PAGE_BYTES", 3072)
        await peer.call("add", clientUserMessageId="large", input=body('"' * 520), refuse=True)
        await peer.call("add", clientUserMessageId="unicode", input=body("界" * 200), refuse=True)
        for index in range(4):
            await peer.add(str(index), '"' * 450)
        page = await peer.call("list", limit=100000)
        count = len(cast(list[object], page["data"]))
        assert 0 < count < 4 and page["nextCursor"]
        next_page = await peer.call("list", cursor=page["nextCursor"])
        assert next_page["nextCursor"] is None
        assert len(cast(list[object], next_page["data"])) == 4 - count

    exercise(tmp_path, monkeypatch, run)


@pytest.mark.parametrize("case", ["complete", "oversize", "withdraw", "uncertain"])
def test_native_queue_staged_attachment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
):
    from collections.abc import AsyncGenerator
    from contextlib import asynccontextmanager

    from domain_agent_server import server
    from domain_agent_server.attachments import HEADER, REQUEST, ROOT, Batch

    path = ROOT + "synthetic/draft"
    prompt = f"{HEADER}\n## example: {path}\n{REQUEST}\ncheck"
    entered = asyncio.Event()
    release = asyncio.Event()
    done = asyncio.Event()

    @asynccontextmanager
    async def stage(owner: DomainUser, batch: Batch) -> AsyncGenerator[str]:
        assert owner == OWNER and batch.bodies == (b"abc",)
        entered.set()
        await release.wait()
        try:
            yield batch.render(Path("/run/domain-inputs") / owner.identity / ("1" * 32))
        finally:
            done.set()

    monkeypatch.setattr("domain_agent_server.threads.deliver", stage)

    async def run(lab: Setup):
        peer = Peer(lab)
        await peer.connect()
        store = lab.client.uploads
        store.request("fs/createDirectory", {"path": ROOT + "synthetic"})
        store.request("fs/writeFile", {"path": path, "dataBase64": "YWJj"})
        item = await peer.add("draft", prompt)
        task = asyncio.create_task(peer.call("start", refuse=case != "complete"))
        await entered.wait()
        if case == "withdraw":
            await peer.call("delete", queuedSubmissionId=item)
        if case == "oversize":
            monkeypatch.setattr(server, "FRAME_LIMIT", 120)
        release.set()
        if case == "complete":
            await lab.pipe.start(71)
            assert "/run/domain-inputs/" in str(lab.pipe.calls[-1])
            assert path not in str(lab.pipe.calls[-1]) and not done.is_set()
            lab.pipe.send(fixtures.end(51, 71))
        if case == "uncertain":
            await lab.pipe.expect("turn/start")
            lab.pipe.reader.feed_eof()
        await task
        assert done.is_set() and lab.pipe.written.empty()
        assert lab.db.submissions.waiting(THREAD) == (case == "oversize")
        latest = lab.db.turns.latest(THREAD)
        if case in ("complete", "uncertain"):
            assert latest and latest.has_inputs
            assert latest.state == ("completed" if case == "complete" else "submitting")
            assert not await lab.app.continue_once(THREAD, asyncio.Event())
        else:
            assert latest is None
        assert "/run/domain-inputs/" not in str(peer.frames)

    exercise(tmp_path, monkeypatch, run)
