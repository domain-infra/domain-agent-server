"""Private setup frames stay apart from the new stock thread and public assignment view."""

import asyncio
import json
import secrets
import time
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager, closing
from dataclasses import replace
from pathlib import Path
from typing import cast
from uuid import uuid4

import pytest

from domain_agent_server import controller, review
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import BindingRefused, DomainUser, bindings, reference
from domain_agent_server.models import Catalog
from domain_agent_server.server import Channel
from domain_agent_server.settings import Settings
from domain_agent_server.stock import Message, ProtocolError, frame, mapping
from domain_agent_server.threads import Threads

UID, THREAD, BINDING, VERSION, TURN, REQUEST = (str(uuid4()) for _ in range(6))
USER = DomainUser(
    UID, "synthetic", "fixture", 2222, Path("/keys"), Path("/app"), contact_binding=BINDING
)
MODELS = Catalog(
    [
        {
            "id": "fixture",
            "model": "fixture",
            "isDefault": True,
            "hidden": False,
            "supportedReasoningEfforts": [{"reasoningEffort": "normal"}],
            "defaultReasoningEffort": "normal",
        }
    ]
)
LOST, PREVIOUS, ORIGINAL_TURN = (str(uuid4()) for _ in range(3))
SCOPE: Message = {"version": 1, "identity": UID, "binding": BINDING}
TARGET = SCOPE | {"thread": THREAD}


def wire(data: Message) -> bytes:
    return json.dumps(data).encode("ascii") + b"\n"


class Writer:
    def __init__(self, callback: Callable[[Message], None]):
        self.callback = callback

    def write(self, line: bytes) -> None:
        self.callback(frame(line))

    async def drain(self) -> None:
        pass


class Owner:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self.proof = secrets.token_hex(32)
        self.version: str | None = None
        self.drop = False
        self.reply: Message = {}
        self.accepted = False

    @asynccontextmanager
    async def setup(
        self, user: DomainUser
    ) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
        assert user == USER
        reader = asyncio.StreamReader()

        def respond(data: Message):
            action = data.get("action")
            assert type(action) is str
            self.calls.append(action)
            if action == "available":
                assert data == dict(SCOPE, action=action)
                answer = data
            elif action == "replacement":
                assert data == dict(TARGET, action=action, previous=PREVIOUS)
                answer = data | self.reply
            elif action == "register":
                assert data == dict(TARGET, action=action)
                answer = (
                    dict(
                        TARGET,
                        action="verify",
                        challenge=VERSION,
                        proof=self.proof,
                        expires=int(time.time()) + 240,
                    )
                    | self.reply
                )
            elif action == "ack":
                assert data.pop("proof", None) == self.proof
                assert data == dict(TARGET, action=action, turn=TURN, challenge=VERSION)
                self.accepted = True
                self.version = VERSION
                if self.drop:
                    reader.feed_eof()
                    return
                answer = dict(data, action="verified")
            elif action == "status":
                assert data == dict(TARGET, action=action)
                answer = (
                    dict(TARGET, action="verified", challenge=self.version)
                    if self.version
                    else dict(TARGET, action="pending")
                )
            else:
                raise AssertionError
            reader.feed_data(wire(answer))

        yield reader, cast(asyncio.StreamWriter, Writer(respond))


@pytest.fixture
def owner(monkeypatch: pytest.MonkeyPatch) -> Owner:
    endpoint = Owner()

    async def verify(self: DomainUser, *, fresh: bool = False):
        if not endpoint.accepted:
            raise BindingRefused

    def setup(user: DomainUser):
        return endpoint.setup(user)

    monkeypatch.setattr(DomainUser, "setup", setup)
    monkeypatch.setattr(DomainUser, "verify", verify)
    return endpoint


def stock(
    sent: list[Message],
    *,
    items: list[Message] | None = None,
    thread: str = THREAD,
    turn: str = TURN,
    status: str = "completed",
) -> Channel:
    reader = asyncio.StreamReader()
    if items is None:
        items = [{"type": "agentMessage", "text": "Acknowledged " + VERSION}]
    lines: list[Message] = [
        {"id": 1, "result": dict(review.settings(), thread={"id": THREAD})},
        {"id": 2, "result": {"data": []}},
        {"id": 3, "result": {"turn": {"id": TURN}}},
        *[
            {
                "method": "item/completed",
                "params": {"threadId": thread, "turnId": turn, "item": item},
            }
            for item in items
        ],
        {
            "method": "turn/completed",
            "params": {
                "threadId": thread,
                "turn": {
                    "id": turn,
                    "status": status,
                    "items": [],
                    "error": {"message": "private"} if status == "failed" else None,
                },
            },
        },
    ]
    for msg in lines:
        reader.feed_data(wire(msg))
    reader.feed_eof()
    return Channel(reader, cast(asyncio.StreamWriter, Writer(sent.append)), lambda _: None)


def test_only_completed_exact_turn_activates(tmp_path: Path, owner: Owner):
    async def run():
        tmp_path.chmod(0o700)
        sent: list[Message] = []
        with closing(Assignments(tmp_path)) as db:
            app = Threads(stock(sent), MODELS, db, [USER])
            assert await app.create(request=REQUEST) == THREAD
            assert owner.calls == ["available", "register", "ack"]
            assert db.lookup(THREAD) == UID and db.bound(THREAD, BINDING) and not db.pending()
            assert [call["method"] for call in sent] == [
                "thread/start",
                "mcpServerStatus/list",
                "turn/start",
            ]
            assert mapping(sent[0]["params"])["environments"] == []
            params = mapping(sent[-1]["params"])
            assert params["threadId"] == THREAD and params["environments"] == []
            assert params["sandboxPolicy"] == {"type": "readOnly", "networkAccess": False}
            assert all(params[k] == v for k, v in review.settings().items())
            assert params["input"] == [
                {
                    "type": "text",
                    "text": "Contact verification. Reply only with Acknowledged " + VERSION,
                }
            ]
            assert owner.proof not in json.dumps(sent)
            assert owner.proof.encode() not in (tmp_path / "assignments.sqlite3").read_bytes()
            assert await app.create(request=REQUEST) == THREAD and len(sent) == 3
            wrong = Threads(stock(sent), MODELS, db, [replace(USER, contact_binding=str(uuid4()))])
            with pytest.raises(BindingRefused):
                await wrong.create(request=REQUEST)

    asyncio.run(run())


@pytest.mark.parametrize(
    "case",
    [
        "wrong-thread",
        "wrong-turn",
        "wrong-text",
        "tool",
        "duplicate",
        "missing",
        "failed",
        "interrupted",
    ],
)
def test_ambiguous_or_unsafe_reply_stays_private(tmp_path: Path, owner: Owner, case: str):
    async def run():
        tmp_path.chmod(0o700)
        sent: list[Message] = []
        items: list[Message] = [{"type": "agentMessage", "text": "Acknowledged " + VERSION}]
        if case == "wrong-text":
            items[0]["text"] = "accepted"
        if case == "tool":
            items.insert(0, {"type": "commandExecution"})
        if case == "duplicate":
            items *= 2
        if case == "missing":
            items.clear()
        channel = stock(
            sent,
            items=items,
            thread=str(uuid4()) if case == "wrong-thread" else THREAD,
            turn=str(uuid4()) if case == "wrong-turn" else TURN,
            status=case if case in ("failed", "interrupted") else "completed",
        )
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel, MODELS, db, [USER])
            with pytest.raises((BindingRefused, ProtocolError)):
                await app.create(request=REQUEST)
            assert not owner.accepted and not db.pending()
            assert not db.assigned_thread(UID)
            with pytest.raises(BindingRefused):
                db.lookup(THREAD)
            with pytest.raises(BindingRefused):
                await app.create(request=REQUEST)
            assert len(sent) == 3

    asyncio.run(run())


@pytest.mark.parametrize(
    "reply",
    [
        {"identity": str(uuid4())},
        {"thread": str(uuid4())},
        {"binding": str(uuid4())},
        {"proof": "x"},
        {"version": True},
        {"action": "verified"},
        {"expires": 1},
        {"expires": False},
        {"challenge": "invalid"},
        {"extra": "forbidden"},
    ],
)
def test_bad_private_exchange_never_starts_a_turn(tmp_path: Path, owner: Owner, reply: Message):
    async def run():
        tmp_path.chmod(0o700)
        owner.reply = reply
        sent: list[Message] = []
        with closing(Assignments(tmp_path)) as db:
            app = Threads(stock(sent), MODELS, db, [USER])
            with pytest.raises(BindingRefused):
                await app.create(request=REQUEST)
            assert not owner.accepted and not db.assigned_thread(UID)
            assert [call["method"] for call in sent] == ["thread/start"]

    asyncio.run(run())


def test_restart_requires_a_known_verified_version_and_never_resends(tmp_path: Path, owner: Owner):
    async def run():
        tmp_path.chmod(0o700)
        owner.drop = True
        sent: list[Message] = []
        with closing(Assignments(tmp_path)) as db:
            app = Threads(stock(sent), MODELS, db, [USER])
            with pytest.raises(BindingRefused):
                await app.create(request=REQUEST)
            assert db.pending() == [(UID, THREAD, BINDING, VERSION)]
            assert not db.assigned_thread(UID)
            with pytest.raises(BindingRefused):
                db.witnessed(THREAD, BINDING, VERSION, str(uuid4()))
        fresh: list[Message] = []
        with closing(Assignments(tmp_path)) as db:
            app = Threads(stock(fresh), MODELS, db, [USER])
            for mismatch in (None, str(uuid4())):
                owner.version = mismatch
                await app.reconcile()
                assert not db.assigned_thread(UID)
            owner.version = VERSION
            await app.reconcile()
            assert db.assigned_thread(UID) == THREAD and not fresh
            assert owner.calls == ["available", "register", "ack", "status", "status", "status"]

    asyncio.run(run())


def test_binding_uniqueness_and_opaque_references():
    with pytest.raises(BindingRefused):
        bindings(
            [USER, replace(USER, name="other", credentials=Path("/other"), identity=str(uuid4()))]
        )
    for value in (
        "",
        "00000000-0000-0000-0000-000000000000",
        "A0000000-0000-0000-0000-000000000000",
        True,
    ):
        with pytest.raises(BindingRefused):
            reference(value)


@pytest.mark.parametrize(
    "case", ["wrong-owner", "wrong-thread", "wrong-reply", "lost-reply", "ok"]
)
def test_replacement_verification_and_reconciliation(tmp_path: Path, owner: Owner, case: str):
    async def run():
        tmp_path.chmod(0o700)
        sent: list[Message] = []
        params = {"request": REQUEST, "thread": THREAD, "lost": LOST, "successor": UID}
        with closing(Assignments(tmp_path)) as db:
            db.submit(REQUEST, LOST, None)
            db.stage(REQUEST, LOST, THREAD, MODELS.default, PREVIOUS)
            challenge = str(uuid4())
            db.witnessed(THREAD, PREVIOUS, challenge, ORIGINAL_TURN)
            db.activate(LOST, THREAD, PREVIOUS, challenge)
            app = Threads(stock(sent), MODELS, db, [USER])
            if case.startswith("wrong"):
                replies: dict[str, Message] = {
                    "wrong-owner": {"previous": BINDING},
                    "wrong-thread": {"thread": UID},
                    "wrong-reply": {"action": "available"},
                }
                owner.reply = replies[case]
                with pytest.raises(BindingRefused):
                    await app.replace_lost(**params)
                assert owner.calls == ["replacement"] and sent == []
                assert db.lookup(THREAD) == LOST
                return
            owner.drop = case == "lost-reply"
            if owner.drop:
                with pytest.raises(BindingRefused):
                    await app.replace_lost(**params)
                assert db.pending() == [(UID, THREAD, BINDING, VERSION)]
                assert not db.assigned_thread(UID) and not db.assigned_thread(LOST)
            else:
                await app.replace_lost(**params)
                assert db.lookup(THREAD) == UID
            assert owner.calls == ["replacement", "register", "ack"]
            assert [c["method"] for c in sent] == [
                "thread/resume",
                "mcpServerStatus/list",
                "turn/start",
            ]
            assert mapping(sent[0]["params"])["excludeTurns"] is True
            assert mapping(sent[-1]["params"])["environments"] == []
            assert owner.proof not in str(sent)
        with closing(Assignments(tmp_path)) as db:
            app = Threads(stock(sent), MODELS, db, [USER])
            if owner.drop:
                owner.version = str(uuid4())
                await app.reconcile()
                assert not db.assigned_thread(UID)
                owner.version = VERSION
            await app.reconcile()
            assert db.lookup(THREAD) == UID and db.bound(THREAD, BINDING)
            assert {t for t, _ in db.verifications(THREAD)} == {ORIGINAL_TURN, TURN}
            with pytest.raises(BindingRefused):
                await app.replace_lost(**params)
            assert len(sent) == 3

    asyncio.run(run())


@pytest.mark.parametrize(
    "case", ["extra", "invalid", "long", "duplicate", "truncated", "multiple-lines"]
)
def test_maintenance_reads_one_bounded_record(tmp_path: Path, case: str):
    packet: Message = {"request": REQUEST, "thread": THREAD, "lost": LOST, "successor": UID}
    damaged = {
        "extra": wire(packet | {"binding": BINDING}),
        "invalid": wire(packet | {"thread": True}),
        "long": b" " * 513 + wire(packet),
        "duplicate": wire(packet) + wire(packet),
        "truncated": wire(packet)[:-1],
        "multiple-lines": wire(packet) + b"\n",
    }
    with closing(Assignments(tmp_path)) as db, pytest.raises((ProtocolError, BindingRefused)):
        asyncio.run(controller.recover_thread(cast(Settings, None), db, damaged[case]))
