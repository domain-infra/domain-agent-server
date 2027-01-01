"""Stock control simulation. No service, credentials, or network in source CI."""

import asyncio
import hashlib
import json
import sqlite3
import time
from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import cast
from uuid import uuid4

import pytest

from domain_agent_server import approval_wakes, contact, controller, conversations, deadline, wakes
from domain_agent_server.allowance import Usage
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import ApprovalReference, BindingRefused, DomainUser, WakeCommand
from domain_agent_server.models import Catalog, Choice
from domain_agent_server.native import Client, Session, decode, encode
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Channel, Launcher, Refused, check_home, policy_for
from domain_agent_server.stock import Message, ProtocolError, frame, mapping
from domain_agent_server.supervision import supervision_status
from domain_agent_server.threads import Threads, selection
from domain_agent_server.turns import Intent, Source, input_keys
from domain_agent_server.uploads import UploadStore
from tools.synthetic import seed


def record(name: str, *, default: bool = False, hidden: bool = False) -> Message:
    return {
        "id": name,
        "model": name,
        "isDefault": default,
        "hidden": hidden,
        "supportedReasoningEfforts": [
            {"reasoningEffort": v} for v in (["normal", "extended"] if default else ["new"])
        ],
        "defaultReasoningEffort": "normal" if default else "new",
        "futureField": {"tiers": ["extra"]},
    }


models = Catalog(
    [record("fixture-model", default=True), record("future-model"), record("other", hidden=True)]
)


def uid(i: int) -> str:
    return f"00000000-0000-4000-8000-{i:012d}"


def user(i: int) -> DomainUser:
    return DomainUser(
        uid(i),
        f"example{i}",
        "system",
        22,
        Path(f"/keys/{i}"),
        Path("/opt/stock"),
        contact_binding="10000000" + uid(i)[8:],
    )


def test_no_replay_or_cross_request_after_restart(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        db.submit(uid(31), uid(1), None)
        db.submit(uid(32), uid(2), None)
        with pytest.raises(BindingRefused):
            seed(db, uid(31), uid(2), uid(51), models.default)
        seed(db, uid(31), uid(1), uid(51), models.default)
        with pytest.raises(BindingRefused):
            seed(db, uid(32), uid(2), uid(51), models.default)
        with pytest.raises(BindingRefused):
            Assignments(tmp_path)
    with closing(Assignments(tmp_path)) as db:
        assert db.previous(uid(31), None) == uid(51)
        assert db.lookup(uid(51)) == uid(1)
        with pytest.raises(BindingRefused):
            db.previous(uid(31), uid(51))
        with pytest.raises(BindingRefused):
            db.previous(uid(32), None)
        with pytest.raises(BindingRefused):
            db.submit(uid(31), uid(3), None)
        with pytest.raises(BindingRefused):
            db.submit(uid(33), uid(1), None)
        db.withdraw(uid(32), uid(2))
        with pytest.raises(BindingRefused):
            seed(db, uid(32), uid(2), uid(53), models.default)
        with pytest.raises(BindingRefused):
            db.previous(uid(32), None)
        assert db.available(map(uid, range(1, 4))) == uid(3)


@pytest.fixture(autouse=True)
def denied(monkeypatch: pytest.MonkeyPatch) -> set[str]:
    refused: set[str] = set()

    async def verify(self: DomainUser, *, fresh: bool = False):
        if self.identity in refused or (fresh and self.name == "privileged"):
            raise BindingRefused

    async def available(user: DomainUser):
        await user.verify(fresh=True)

    async def verified(user: DomainUser, thread: str) -> str:
        return str(uuid4())

    async def enroll(
        user: DomainUser,
        control: Channel,
        thread: str,
        choice: Choice,
        record: Callable[[str, str], None],
    ) -> str:
        version = str(uuid4())
        record(version, str(uuid4()))
        return version

    monkeypatch.setattr(contact, "available", available)
    monkeypatch.setattr(contact, "verified", verified)
    monkeypatch.setattr(contact, "enroll", enroll)
    monkeypatch.setattr(DomainUser, "verify", verify)
    return refused


def test_private_assignment_store(tmp_path: Path):
    tmp_path.chmod(0o755)
    with pytest.raises(BindingRefused):
        Assignments(tmp_path)
    tmp_path.chmod(0o700)
    path = tmp_path / "assignments.sqlite3"
    path.touch()
    path.chmod(0o640)
    with pytest.raises(BindingRefused):
        Assignments(tmp_path)
    path.chmod(0o600)
    path.write_bytes(b"unrecognized")
    with pytest.raises(sqlite3.DatabaseError):
        Assignments(tmp_path)
    path.unlink()
    path.symlink_to(tmp_path / "other")
    with pytest.raises(OSError):
        Assignments(tmp_path)
    assert not (tmp_path / "other").exists()


def test_exact_launcher_set(tmp_path: Path):
    tmp_path.chmod(0o700)
    state = tmp_path / ".codex"
    state.mkdir(mode=0o700)
    policy = state / "environments.toml"
    launcher = Launcher(uid(1), Path("/fixture"), ("arg",))
    policy.write_bytes(policy_for((launcher,)))
    policy.chmod(0o600)
    check_home(tmp_path, (launcher,))
    with pytest.raises(ValueError):
        check_home(tmp_path)
    with pytest.raises(ValueError):
        check_home(tmp_path, (replace(launcher, args=("other",)),))
    with pytest.raises(ValueError):
        policy_for((launcher, launcher))
    with pytest.raises(ValueError):
        policy_for((replace(launcher, identity="local"),))
    with pytest.raises(ValueError):
        policy_for((replace(launcher, program=Path("relative")),))


class Writer:
    def __init__(self):
        self.calls: list[Message] = []

    def write(self, line: bytes) -> None:
        self.calls.append(frame(line))

    async def drain(self) -> None:
        pass

    def is_closing(self) -> bool:
        return False


class FixtureChannel(Channel):
    """Normal turn simulations use the verified empty inventory."""

    async def require_no_mcp(self, thread: str | None = None) -> None:
        assert thread is not None


def channel(messages: list[Message], writer: Writer) -> Channel:
    reader = asyncio.StreamReader()
    for message in messages:
        reader.feed_data(json.dumps(message).encode() + b"\n")
    reader.feed_eof()
    return FixtureChannel(reader, cast(asyncio.StreamWriter, writer), lambda _: None)


REVIEW = {"approvalPolicy": "on-request", "approvalsReviewer": "auto_review"}


def reply(index: int, thread: int) -> Message:
    return {"id": index, "result": {**REVIEW, "thread": {"id": uid(thread)}}}


def end(thread: int, turn: int, status: str = "completed") -> Message:
    return {
        "method": "turn/completed",
        "params": {
            "threadId": uid(thread),
            "turn": {"id": uid(turn), "status": status, "items": []},
        },
    }


def test_creation_fork_restart_and_explicit_turn_routing(tmp_path: Path):
    async def run(db: Assignments):
        users = [user(1), replace(user(2), network_access=True)]
        sent = Writer()
        app = Threads(
            channel(
                [
                    reply(1, 51),
                    reply(2, 52),
                    {"id": 3, "result": {"turn": {"id": uid(72)}}},
                    end(52, 72),
                ],
                sent,
            ),
            models,
            db,
            users,
        )
        parent = await app.create(request=uid(31))
        child = await app.create(request=uid(32), parent=parent)
        await app.turn(child, "synthetic", model="future-model")
        assert mapping(sent.calls[0]["params"])["environments"] == []
        assert sent.calls[1]["method"] == "thread/fork"
        assert mapping(sent.calls[1]["params"])["threadId"] == parent
        params = mapping(sent.calls[2]["params"])
        assert params["threadId"] == child and params["environments"] == selection(users[1])
        assert params["model"] == "future-model"
        assert params["sandboxPolicy"] == {"type": "readOnly", "networkAccess": True}
        resumed = Threads(
            channel(
                [reply(1, 51), {"id": 2, "result": {"turn": {"id": uid(73)}}}, end(51, 73)], sent
            ),
            models,
            db,
            users[:1],
        )
        with pytest.raises(BindingRefused):
            await resumed.turn(parent, "before resume")
        with pytest.raises(BindingRefused):
            await resumed.resume(child)
        await resumed.resume(parent)
        await resumed.turn(parent, "after restart")
        assert len(sent.calls) == 5
        for call in sent.calls:
            assert REVIEW.items() <= mapping(call["params"]).items()
        assert "sandboxPolicy" not in mapping(sent.calls[-1]["params"])
        assert mapping(sent.calls[-1]["params"])["environments"] == selection(users[0])

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


@pytest.mark.parametrize("step", ["start", "fork", "resume"])
@pytest.mark.parametrize(
    "change", [{"approvalPolicy": "never"}, {"approvalsReviewer": "user"}, {}]
)
def test_refuse_policy_drift(tmp_path: Path, step: str, change: Message):
    async def run(db: Assignments):
        sent = Writer()
        first = step == "start"
        bad = reply(1 if first else 2, 52 if step == "fork" else 51)
        result = mapping(bad["result"])
        if change:
            result.update(change)
        else:
            del result["approvalsReviewer"]
        app = Threads(
            channel([bad] if first else [reply(1, 51), bad], sent), models, db, [user(1), user(2)]
        )
        parent = None if first else await app.create(request=uid(31))
        with pytest.raises(ProtocolError):
            if step == "resume":
                await app.resume(uid(51))
            else:
                await app.create(request=uid(32), parent=parent)
        target = uid(52 if step == "fork" else 51)
        if step != "resume":
            with pytest.raises(BindingRefused):
                db.lookup(target)
        with pytest.raises(BindingRefused):
            await app.turn(target, "synthetic")
        assert len(sent.calls) == (1 if first else 2)

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


def test_reject_aliases_and_lost_creation_without_replay(tmp_path: Path):
    async def run(db: Assignments):
        sent = Writer()
        transport = channel([], sent)
        for other in (
            user(1),
            replace(user(2), credentials=user(1).credentials),
            replace(user(2), name=user(1).name),
        ):
            with pytest.raises(BindingRefused):
                Threads(transport, models, db, [user(1), other])
        app = Threads(transport, models, db, [user(1)])
        with pytest.raises(BindingRefused):
            await app.create(request=uid(31), parent=uid(9))
        with pytest.raises(ProtocolError):
            await app.create(request=uid(31))
        with pytest.raises(BindingRefused):
            await app.create(request=uid(31))
        with pytest.raises(BindingRefused):
            await app.create(request=uid(32))
        assert len(sent.calls) == 1

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


def test_retry_before_submission_and_dedup_after_restart(tmp_path: Path, denied: set[str]):
    async def run():
        sent = Writer()
        users = [user(1), user(2)]
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([reply(1, 51)], sent), models, db, users)
            denied.add(uid(1))
            with pytest.raises(BindingRefused):
                await app.create(request=uid(31))
            assert not sent.calls
            denied.clear()
            assert await app.create(request=uid(31)) == uid(51)
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([], sent), models, db, users[::-1])
            assert await app.create(request=uid(31)) == uid(51)
            with pytest.raises(BindingRefused):
                await app.turn(uid(51), "no implicit resume")
            denied.add(uid(1))
            with pytest.raises(BindingRefused):
                await app.create(request=uid(31))
            with pytest.raises(BindingRefused):
                await app.create(request=uid(32), parent=uid(51))
            with pytest.raises(BindingRefused):
                await app.resume(uid(51))
            assert db.available([uid(2)]) == uid(2)
            assert len(sent.calls) == 1

    tmp_path.chmod(0o700)
    asyncio.run(run())


def test_removed_launcher_refuses_locally_before_retirement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """A stale client must not consume the peer's shared SSH admission budget."""
    tmp_path.chmod(0o700)
    peer = user(2)
    retired, live = uid(51), uid(52)
    probes: list[str] = []

    async def verify(self: DomainUser, *, fresh: bool = False):
        probes.append(self.identity)
        assert self == peer

    monkeypatch.setattr(DomainUser, "verify", verify)
    with closing(Assignments(tmp_path)) as db:
        for i, thread in enumerate((retired, live), 1):
            db.submit(uid(30 + i), uid(i), None)
            seed(db, uid(30 + i), uid(i), thread, models.default)

    async def exercise():
        sent = Writer()
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([reply(1, 52)], sent), models, db, [peer])
            for _ in range(3):
                with pytest.raises(BindingRefused):
                    await app.read(retired, turns=False)
                with pytest.raises(BindingRefused):
                    await app.resume(retired)
                with pytest.raises(BindingRefused):
                    await app.wake(retired)
            with pytest.raises(BindingRefused):
                await app.create(request=uid(31))
            assert not probes and not sent.calls
            assert db.assigned_thread(uid(1)) == retired
            await app.read(live, turns=False)
            assert probes == [peer.identity]
            assert [call["method"] for call in sent.calls] == ["thread/read"]

    asyncio.run(exercise())


def test_lost_user_requires_new_explicit_grant_and_resume(
    tmp_path: Path, denied: set[str], monkeypatch: pytest.MonkeyPatch
):
    checks: list[str] = []

    async def replacement(candidate: DomainUser, thread: str, previous: str):
        assert previous == user(1).contact_binding and thread == uid(51)
        checks.append(candidate.identity)
        if candidate.identity in denied or candidate.name == "privileged":
            raise BindingRefused

    monkeypatch.setattr(contact, "replacement", replacement)

    async def run():
        sent = Writer()
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([reply(1, 51)], sent), models, db, [user(1)])
            await app.create(request=uid(31))
            denied.add(uid(1))
            with pytest.raises(BindingRefused):
                await app.turn(uid(51), "refused")
            with pytest.raises(BindingRefused):
                db.withdraw(uid(31), uid(2))
            db.withdraw(uid(31), uid(1))
        with closing(Assignments(tmp_path)) as db:
            with pytest.raises(BindingRefused):
                db.lookup(uid(51))
            with pytest.raises(BindingRefused):
                db.previous(uid(31), None)
            params = {"request": uid(31), "thread": uid(51), "lost": uid(1), "successor": uid(2)}
            old = Threads(channel([], sent), models, db, [user(1), user(2)])
            with pytest.raises(BindingRefused):
                await old.replace_lost(**params)
            app = Threads(
                channel([reply(1, 51)], sent),
                models,
                db,
                [user(2), replace(user(3), name="privileged")],
            )
            for key in params:
                with pytest.raises(BindingRefused):
                    await app.replace_lost(**(params | {key: uid(9)}))
            assert not checks
            denied.add(uid(2))
            for i in [2, 3]:
                with pytest.raises(BindingRefused):
                    await app.replace_lost(**(params | {"successor": uid(i)}))
            assert len(sent.calls) == 1
            denied.clear()
            await app.replace_lost(**params)
            assert checks == [uid(2), uid(3), uid(2)]
            assert db.available([uid(1), uid(2), uid(3)]) == uid(3)
            assert len(db.verifications(uid(51))) == 2
            with pytest.raises(BindingRefused):
                await app.turn(uid(51), "must resume")
            with pytest.raises(BindingRefused):
                await app.replace_lost(**params)
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel(
                    [reply(1, 51), {"id": 2, "result": {"turn": {"id": uid(72)}}}, end(51, 72)],
                    sent,
                ),
                models,
                db,
                [user(2)],
            )
            assert await app.create(request=uid(31)) == uid(51)
            await app.resume(uid(51))
            await app.turn(uid(51), "recovered")
            assert mapping(sent.calls[-1]["params"])["environments"] == selection(user(2))
            assert [call["method"] for call in sent.calls] == [
                "thread/start",
                "thread/resume",
                "thread/resume",
                "turn/start",
            ]

    tmp_path.chmod(0o700)
    asyncio.run(run())


def test_cancelled_verification_does_not_consume_user(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def cancelled(self: DomainUser, *, fresh: bool = False):
        assert fresh
        raise asyncio.CancelledError

    monkeypatch.setattr(DomainUser, "verify", cancelled)
    tmp_path.chmod(0o700)
    sent = Writer()

    async def run(db: Assignments):
        app = Threads(channel([], sent), models, db, [user(1)])
        await app.create(request=uid(31))

    with closing(Assignments(tmp_path)) as db:
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(run(db))
        assert db.previous(uid(31), None) is None
        assert db.available([uid(1)]) == uid(1)
        assert not sent.calls


def stopped(status: str = "failed", code: object = "usageLimitExceeded") -> Message:
    notice = end(51, 71, status)
    if status == "failed":
        mapping(mapping(notice["params"])["turn"])["error"] = {
            "message": "private provider message suggests usageLimitExceeded",
            "codexErrorInfo": code,
            "additionalDetails": "private payload",
            "misalignment": {"private": "details"},
        }
    return notice


@pytest.mark.parametrize(
    "last",
    [
        end(51, 72),
        end(52, 71),
        end(51, 71, "failed"),
        end(51, 71, "inProgress"),
        end(51, 71, "private"),
        {"method": "approval", "id": 3},
    ],
)
def test_mismatched_turn_or_server_request_poison_channel(last: Message):
    async def run():
        sent = Writer()
        transport = channel([{"id": 1, "result": {"turn": {"id": uid(71)}}}, last], sent)
        await transport.call("turn/start", {"threadId": uid(51)})
        with pytest.raises(ProtocolError):
            await transport.completed(uid(51), uid(71), timeout=1)
        with pytest.raises(ProtocolError):
            await transport.call("thread/read", {"threadId": uid(52)})
        assert len(sent.calls) == 1

    asyncio.run(run())


@pytest.mark.parametrize(
    ("code", "reason"),
    [
        ("usageLimitExceeded", "USAGE_LIMIT_EXCEEDED"),
        ("sessionBudgetExceeded", "SESSION_BUDGET_EXCEEDED"),
        ("projectSpendLimitExceeded", "SPEND_LIMIT_EXCEEDED"),
        ("organizationSpendLimitExceeded", "SPEND_LIMIT_EXCEEDED"),
        ("apiKeySpendLimitExceeded", "SPEND_LIMIT_EXCEEDED"),
        ("rateLimitExceeded", "RATE_LIMIT_EXCEEDED"),
        ("serverOverloaded", "CAPACITY_UNAVAILABLE"),
        ("flexUnavailable", "CAPACITY_UNAVAILABLE"),
        ("policyCapacityUnavailable", "POLICY_CAPACITY_UNAVAILABLE"),
        ("misalignmentPolicyViolation", "POLICY_REFUSED"),
        ("internalServerError", "INTERNAL_SERVER_ERROR"),
        ("private unknown reason", "TURN_FAILED"),
        ({"httpConnectionFailed": {"httpStatusCode": 429}}, "TURN_FAILED"),
        (None, "TURN_FAILED"),
    ],
)
def test_terminal_failure_allows_peer_and_same_safe_replay(code: object, reason: str):
    async def run():
        event = stopped(code=code)
        raw = mapping(mapping(event["params"])["turn"])
        sent = Writer()
        transport = channel(
            [{"id": 1, "result": {"turn": {"id": uid(71)}}}, event, reply(2, 52)], sent
        )
        await transport.call("turn/start", {"threadId": uid(51)})
        result = await transport.completed(uid(51), uid(71), timeout=1)
        assert mapping(result["error"]) == {
            "message": reason,
            "codexErrorInfo": code if reason != "TURN_FAILED" else "other",
            "additionalDetails": None,
        }
        view = conversations.Projection(Redactor([]))
        assert view.page({"data": [raw]}) == {"data": [view.turn(result)]}
        assert "private" not in str(result) and "private" not in str(view.turn(raw))
        assert await transport.call("thread/read", {"threadId": uid(52)}) == reply(1, 52)["result"]
        assert len(sent.calls) == 2

    asyncio.run(run())


@pytest.mark.parametrize("status", ["failed", "interrupted"])
def test_native_stop_is_local_and_does_not_execute_proposal(tmp_path: Path, status: str):
    from domain_agent_server import leased_ssh
    from domain_agent_server.login import Login

    sent = Writer()
    owner = replace(
        user(1),
        lease_resources=("repository",),
        ssh_lease=Login(
            "repository", "/opt/fixture/client.py", (("inspect", "Inspect fixture."),)
        ),
    )
    proposal = resource_call(
        11,
        tool=leased_ssh.TOOL,
        arguments={
            "action": "submit",
            "resource": "repository",
            "operation": "inspect",
            "id": uid(91),
            "lease": uid(90),
        },
    )

    async def run(db: Assignments, store: UploadStore):
        seq: list[Message] = [
            reply(1, 51),
            reply(2, 52),
            {"id": 3, "result": {"turn": {"id": uid(71)}}},
            proposal,
            stopped(status),
            {"id": 4, "result": {"turn": {"id": uid(72)}}},
            end(52, 72),
        ]
        app = Threads(
            channel(seq, sent), models, db, [owner, user(2)], rules=Redactor([]), uploads=store
        )
        thread = await app.create(request=uid(31))
        peer = await app.create(request=uid(32))
        session = Session(Client({}, models, store, app))
        out: list[Message] = []

        def publish(line: str):
            out.append(decode(line))
            if len(out) == 2:
                assert db.selected_model(thread) == Choice("future-model", "new")

        await session.dispatch(
            encode(
                {
                    "id": 1,
                    "method": "initialize",
                    "params": {"clientInfo": {"name": "fixture", "version": "1"}},
                }
            ),
            publish,
        )
        for number, target in enumerate((thread, peer), 2):
            params: Message = {
                "threadId": target,
                "input": [{"type": "text", "text": "synthetic"}],
            }
            if target == thread:
                params.update(model="future-model", clientUserMessageId="one-request")
            await session.dispatch(
                encode({"id": number, "method": "turn/start", "params": params}), publish
            )
        assert "private" not in str(out)
        assert [row.get("method") for row in out] == [
            None,
            None,
            "turn/started",
            "turn/completed",
            None,
            "turn/started",
            "turn/completed",
        ]
        report = mapping(mapping(out[3]["params"])["turn"])
        assert report["status"] == status
        if status == "failed":
            assert mapping(report["error"])["codexErrorInfo"] == "usageLimitExceeded"
        else:
            assert report["error"] is None
        assert mapping(mapping(out[-1]["params"])["turn"])["status"] == "completed"
        assert [row.get("method") for row in sent.calls] == [
            "thread/start",
            "thread/start",
            "turn/start",
            None,
            "turn/start",
        ]
        assert mapping(sent.calls[3]["result"])["success"] is True
        assert db.selected_model(peer) == models.default

    tmp_path.chmod(0o700)
    with (
        closing(Assignments(tmp_path)) as db,
        closing(UploadStore(tmp_path, Redactor([]))) as store,
    ):
        asyncio.run(run(db, store))
    with closing(Assignments(tmp_path)) as db:
        assert db.selected_model(uid(51)) == Choice("future-model", "new")
        assert db.ssh_status(uid(51), uid(1), uid(91)) == ("unavailable", None)
        with pytest.raises(BindingRefused):
            db.check_message(uid(51), "one-request")


def test_thread_tool_check_precedes_submission_and_wake_claim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    owner = replace(user(1), wake_binding=uid(11))
    calls: list[str] = []
    pending = wakes.Request(uid(42), int(time.time()) - 1, int(time.time()) + 60)

    async def query(who: DomainUser, command: WakeCommand) -> wakes.Request:
        assert who == owner
        calls.append(command.action)
        return pending

    monkeypatch.setattr(wakes, "query", query)

    async def run():
        reader = asyncio.StreamReader()
        writer = Writer()
        control = Channel(reader, cast(asyncio.StreamWriter, writer), lambda _: None)
        for msg in (
            reply(1, 51),
            *({"id": i, "result": {"data": [{"name": "fixture"}]}} for i in (2, 3)),
        ):
            reader.feed_data(json.dumps(msg).encode() + b"\n")
        reader.feed_eof()
        with closing(Assignments(tmp_path)) as db:
            app = Threads(control, models, db, [owner])
            thread = await app.create(request=uid(33))
            with pytest.raises(BindingRefused):
                await app.turn(thread, "fixture", message_id="request")
            db.check_message(thread, "request")
            with pytest.raises(BindingRefused):
                await app.wake(thread)
            assert calls == ["next"]
            assert [c["method"] for c in writer.calls] == [
                "thread/start",
                "mcpServerStatus/list",
                "mcpServerStatus/list",
            ]
            assert all(c["params"] == {"threadId": thread} for c in writer.calls[1:])

    tmp_path.chmod(0o700)
    asyncio.run(run())


def test_wake_lost_ack_preserves_model_and_never_replays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    sent = Writer()
    owner = replace(user(1), wake_binding=uid(11))
    pending = wakes.Request(uid(42), int(time.time()) - 1, int(time.time()) + 60)
    sequence: list[str] = []

    async def query(who: DomainUser, command: WakeCommand) -> wakes.Request:
        assert who == owner
        sequence.append(command.action)
        if command.action == "ack" and len(sequence) == 3:
            raise TimeoutError
        return pending

    monkeypatch.setattr(wakes, "query", query)

    async def run():
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel(
                    [
                        reply(1, 51),
                        {"id": 2, "result": {"turn": {"id": uid(70)}}},
                        end(51, 70),
                        {"id": 3, "result": {"turn": {"id": uid(71)}}},
                        end(51, 71),
                    ],
                    sent,
                ),
                models,
                db,
                [owner],
            )
            thread = await app.create(request=uid(33))
            await app.turn(thread, "busy", model="fixture-model", effort="extended")
            with pytest.raises(TimeoutError):
                await app.wake(thread)
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([reply(1, 51)], sent), models, db, [owner])
            assert not await app.wake(thread)
        assert sequence == ["next", "claim", "ack"] * 2
        turns = [mapping(e["params"]) for e in sent.calls if e["method"] == "turn/start"]
        assert len(turns) == 2
        assert all(REVIEW.items() <= turn.items() for turn in turns)
        assert turns[1]["input"] == [{"type": "text", "text": wakes.INSTRUCTION}]
        assert turns[1]["model"] == "fixture-model"
        assert turns[1]["effort"] == "extended"
        assert turns[1]["environments"] == selection(owner)
        assert mapping(turns[1]["sandboxPolicy"])["networkAccess"] is False
        assert mapping(turns[1]["sandboxPolicy"])["writableRoots"] == [str(owner.wake_queue)]

    tmp_path.chmod(0o700)
    asyncio.run(run())


@pytest.mark.parametrize("status", ["lost", "failed", "interrupted"])
def test_unsuccessful_wake_blocks_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: str
):
    sent = Writer()
    owner = replace(user(1), wake_binding=uid(11))

    async def query(who: DomainUser, command: WakeCommand) -> wakes.Request:
        assert who == owner and command.action != "ack"
        return wakes.Request(uid(42), 10, 100)

    monkeypatch.setattr(wakes, "query", query)
    monkeypatch.setattr(time, "time", lambda: 20)

    async def run():
        with closing(Assignments(tmp_path)) as db:
            seq = [reply(1, 51)]
            if status != "lost":
                seq.extend([{"id": 2, "result": {"turn": {"id": uid(71)}}}, stopped(status)])
            app = Threads(channel(seq, sent), models, db, [owner])
            thread = await app.create(request=uid(33))
            with pytest.raises(ProtocolError if status == "lost" else BindingRefused):
                await app.wake(thread)
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([reply(1, 51)], sent), models, db, [owner])
            with pytest.raises(BindingRefused):
                await app.wake(thread)
            with pytest.raises(BindingRefused):
                db.begin_delivery(thread, uid(11), uid(43), 30, 10)
        assert [e["method"] for e in sent.calls] == ["thread/start", "turn/start"]

    tmp_path.chmod(0o700)
    asyncio.run(run())


def test_authenticated_push_scopes_priority_and_survives_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    from uuid import UUID

    from domain_notifications.delivery import Notice
    from domain_notifications.event import Channel as Provider
    from domain_notifications.event import Kind, Severity
    from domain_notifications.handoff import Dispatch, Reference

    owner = user(1)
    notice = ApprovalReference("repository", uid(80), uid(81))
    other = ApprovalReference("repository", uid(80), uid(82))
    sent = Writer()
    checked: list[ApprovalReference] = []
    available = True
    active = True

    async def poll(who: DomainUser):
        assert who == owner
        return approval_wakes.Poll((other, notice) if available else (other,), False)

    async def confirm(who: DomainUser, selected: ApprovalReference):
        assert who == owner
        if not active:
            raise BindingRefused
        checked.append(selected)

    monkeypatch.setattr(approval_wakes, "poll", poll)
    monkeypatch.setattr(approval_wakes, "confirm", confirm)

    async def run():
        nonlocal available, active
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([reply(1, 51)], sent), models, db, [owner, user(2)])
            thread = await app.create(request=uid(31))
            ((_, version),) = db.verifications(thread)
            proof = version

            async def verified(who: DomainUser, current: str) -> str:
                assert who == owner and current == thread
                return proof

            monkeypatch.setattr(contact, "verified", verified)
            now = int(time.time())
            item = Notice(
                uuid4(),
                UUID(owner.identity),
                UUID(version),
                Kind.DECISION_REQUESTED,
                Severity.WARNING,
                now + 120,
            )
            request = Dispatch(
                item,
                Provider.WAKE,
                UUID(owner.contact_binding),
                now - 1,
                Reference(UUID(notice.owner), UUID(notice.request)),
            )
            for changed in (
                replace(request, notice=replace(item, recipient=uuid4())),
                replace(request, notice=replace(item, route=uuid4())),
                replace(request, binding=uuid4()),
                replace(request, notice=replace(item, kind=Kind.UNHEALTHY)),
                replace(request, provider=Provider.NTFY, reference=None),
                replace(request, notice=replace(item, expires=now)),
                replace(request, reference=Reference(uuid4(), UUID(notice.request))),
                replace(request, reference=Reference(UUID(notice.owner), uuid4())),
            ):
                with pytest.raises(BindingRefused):
                    await app.accept_notification(changed.encode())
            proof = uid(73)
            with pytest.raises(BindingRefused):
                await app.accept_notification(request.encode())
            proof = version
            active = False
            with pytest.raises(BindingRefused):
                await app.accept_notification(request.encode())
            active = True
            assert db.approval_priority(thread, now) == set()
            assert await app.accept_notification(request.encode()) == request.accepted()
            assert checked == [notice]
            assert db.approval_priority(thread, now) == {notice.key}
            assert not db.approval_priority(thread, item.expires)
            assert not any(m["method"] == "turn/start" for m in sent.calls)
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel(
                    [
                        reply(1, 51),
                        {"id": 2, "result": {"turn": {"id": uid(71)}}},
                        end(51, 71),
                    ],
                    sent,
                ),
                models,
                db,
                [owner, user(2)],
            )
            assert await app.accept_notification(request.encode()) == request.accepted()
            changed = replace(request, notice=replace(item, expires=item.expires + 1))
            with pytest.raises(BindingRefused):
                await app.accept_notification(changed.encode())
            available = False
            with pytest.raises(BindingRefused):
                await app.accept_notification(request.encode())
            available = True
            assert await app.approval_wake(thread) == (True, False)
            assert checked[-1] == notice
            turns = [mapping(m["params"]) for m in sent.calls if m["method"] == "turn/start"]
            (turn,) = turns
            assert turn["input"] == [{"type": "text", "text": approval_wakes.prompt(notice)}]
            assert turn["threadId"] == thread

    tmp_path.chmod(0o700)
    asyncio.run(run())


def test_required_notice_without_self_wake_and_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    owner = user(1)
    notice = ApprovalReference("repository", uid(80), uid(81))
    sent = Writer()
    calls: list[str] = []
    stop = asyncio.Event()

    async def poll(who: DomainUser):
        assert who == owner and who.wake_binding is None
        calls.append("poll")
        return approval_wakes.Poll((notice,), False)

    async def confirm(who: DomainUser, selected: ApprovalReference):
        assert who == owner and selected == notice
        calls.append("check")

    def report(thread: str, status: str):
        assert thread == uid(51) and status == "approval-delivered"
        stop.set()

    monkeypatch.setattr(approval_wakes, "poll", poll)
    monkeypatch.setattr(approval_wakes, "confirm", confirm)

    async def run():
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel(
                    [reply(1, 51), {"id": 2, "result": {"turn": {"id": uid(71)}}}, end(51, 71)],
                    sent,
                ),
                models,
                db,
                [owner, user(2)],
            )
            thread = await app.create(request=uid(31))
            ((_, version),) = db.verifications(thread)

            async def verified(who: DomainUser, current: str) -> str:
                assert who == owner and current == thread
                calls.append("verified")
                return version

            monkeypatch.setattr(contact, "verified", verified)
            async with asyncio.timeout(2):
                await app.watch_wakes(stop, report)
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([], sent), models, db, [owner, user(2)])
            assert await app.approval_wake(thread) == (False, False)
            assert calls == ["poll", "verified", "check", "poll"]
            with pytest.raises(BindingRefused):
                await app.approval_wake(uid(52))
            turns = [mapping(m["params"]) for m in sent.calls if m["method"] == "turn/start"]
            (turn,) = turns
            assert turn["threadId"] == thread and turn["environments"] == selection(owner)
            assert REVIEW.items() <= turn.items()
            assert turn["input"] == [{"type": "text", "text": approval_wakes.prompt(notice)}]
            content = json.loads(approval_wakes.prompt(notice).splitlines()[-1])
            assert content == {
                "approval": {"resource": "repository", "owner": uid(80), "id": uid(81)}
            }
            assert version not in approval_wakes.prompt(notice)

    tmp_path.chmod(0o700)
    asyncio.run(run())


@pytest.mark.parametrize(
    "failure", ["changed", "revoked", "stale", "withdrawn", "budget", "uncertain"]
)
def test_required_notice_rechecks_before_sending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
):
    owner = user(1)
    sent = Writer()
    notice = ApprovalReference("repository", uid(80), uid(81))

    async def poll(who: DomainUser):
        assert who == owner
        return approval_wakes.Poll((notice,), False)

    monkeypatch.setattr(approval_wakes, "poll", poll)

    async def run(db: Assignments):
        app = Threads(
            channel([reply(1, 51)], sent),
            models,
            db,
            [owner],
            daily_wake_limit=0 if failure == "budget" else 1,
        )
        thread = await app.create(request=uid(31))
        ((_, version),) = db.verifications(thread)

        async def verified(who: DomainUser, current: str) -> str:
            assert who == owner and current == thread and failure != "budget"
            if failure == "revoked":
                raise BindingRefused
            return uid(88) if failure == "changed" else version

        async def confirm(who: DomainUser, selected: ApprovalReference):
            assert (
                who == owner
                and selected == notice
                and failure in {"stale", "withdrawn", "uncertain"}
            )
            if failure == "stale":
                raise BindingRefused
            if failure == "withdrawn":
                db.withdraw(uid(31), owner.identity)

        monkeypatch.setattr(contact, "verified", verified)
        monkeypatch.setattr(approval_wakes, "confirm", confirm)
        if failure == "uncertain":
            with pytest.raises(ProtocolError):
                await app.approval_wake(thread)
            with pytest.raises(BindingRefused):
                await app.approval_wake(thread)
            assert [m["method"] for m in sent.calls] == ["thread/start", "turn/start"]
        else:
            with pytest.raises(BindingRefused):
                await app.approval_wake(thread)
            assert [m["method"] for m in sent.calls] == ["thread/start"]
            if failure != "withdrawn":
                assert db.check_delivery(thread, owner.contact_binding, notice.key, 1, 1)

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


def test_wake_watcher_ignores_unassigned_and_withdrawn_grants(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    owner = replace(user(1), wake_binding=uid(11))
    spare = replace(user(2), wake_binding=uid(12))
    stop = asyncio.Event()
    receipts: list[tuple[str, str]] = []

    def report(target: str, status: str):
        receipts.append((target, status))
        stop.set()

    async def refused(who: DomainUser, command: WakeCommand):
        assert who == owner and command.action == "next"
        raise BindingRefused

    async def empty(who: DomainUser):
        assert who == owner
        return approval_wakes.Poll((), False)

    monkeypatch.setattr(approval_wakes, "poll", empty)
    monkeypatch.setattr(wakes, "query", refused)
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        db.submit(uid(31), uid(1), None)
        seed(db, uid(31), uid(1), uid(51), models.default)
        db.submit(uid(32), uid(2), None)
        seed(db, uid(32), uid(2), uid(52), models.default)
        db.withdraw(uid(32), uid(2))
        assert db.assigned_thread(uid(2)) is None
        assert db.assigned_thread(uid(3)) is None

        async def run():
            writer = Writer()
            app = Threads(channel([], writer), models, db, [spare, user(3), owner])
            with pytest.raises(ValueError):
                await app.watch_wakes(stop, report, interval=0)
            async with asyncio.timeout(2):
                await app.watch_wakes(stop, report)
            assert not writer.calls

        asyncio.run(run())
        assert receipts == [(uid(51), "refused")]


def test_wake_rate_and_assignment_limits(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        db.submit(uid(31), uid(1), None)
        seed(db, uid(31), uid(1), uid(51), models.default)
        assert db.begin_delivery(uid(51), uid(11), uid(41), 1, 1)
        db.complete_delivery(uid(51), uid(11), uid(41))
        assert not db.begin_delivery(uid(51), uid(11), uid(41), 2, 1)
        with pytest.raises(BindingRefused):
            db.begin_delivery(uid(51), uid(11), uid(42), 3, 1)
        assert db.begin_delivery(uid(51), uid(11), uid(42), 86401, 1)
        db.withdraw(uid(31), uid(1))
        with pytest.raises(BindingRefused):
            db.begin_delivery(uid(51), uid(11), uid(41), 5, 1)


def test_reject_foreign_expired_or_forged_wakes():
    owner = replace(user(1), wake_binding=uid(11))
    item: Message = {"request": uid(31), "state": "claimed", "due": 2, "expires": 50}
    row: Message = {"version": 1, "binding": uid(11), "identity": uid(1), "wake": item}
    command = WakeCommand("claim", uid(31))
    assert wakes.parse(owner, command, row, 3) == wakes.Request(uid(31), 2, 50)
    for wrong in (
        {"binding": uid(12)},
        {"identity": uid(2)},
        {"version": True},
        {"target": uid(9)},
        {"wake": None},
    ):
        with pytest.raises((ProtocolError, BindingRefused)):
            wakes.parse(owner, command, {**row, **wrong}, 3)
    for alteration in (
        {"request": uid(32)},
        {"prompt": "wrong"},
        {"state": "expired"},
        {"expires": 3},
        {"due": True},
        {"due": 4},
    ):
        with pytest.raises(BindingRefused):
            wakes.parse(owner, command, {**row, "wake": {**item, **alteration}}, 3)
    for op in (WakeCommand("next", uid(1)), WakeCommand("claim"), WakeCommand("ack", "bad value")):
        with pytest.raises(BindingRefused):
            op.command(uid(11))
    with pytest.raises(BindingRefused):
        WakeCommand("next").command(None)
    with pytest.raises(BindingRefused):
        replace(user(1), wake_binding="bad value")


def test_picker_reads_stock_entries_and_future_efforts():
    first = models.page({"limit": 0})
    assert first["data"] == [record("fixture-model", default=True)]
    second = models.page({"cursor": first["nextCursor"], "limit": 10})
    assert second == {"data": [record("future-model")], "nextCursor": None}
    assert models.page({"includeHidden": True})["data"] == [
        record("fixture-model", default=True),
        record("future-model"),
        record("other", hidden=True),
    ]
    mapping(cast(list[object], first["data"])[0]).clear()
    assert models.page({"limit": 1})["data"] == [record("fixture-model", default=True)]
    with pytest.raises(BindingRefused):
        models.page({"includeHidden": True, "cursor": first["nextCursor"]})
    assert models.choice(effort="extended") == Choice("fixture-model", "extended")
    assert models.choice(Choice("fixture-model", "extended"), model="future-model") == Choice(
        "future-model", "new"
    )
    assert models.choice(model="other") == Choice("other", "new")
    with pytest.raises(BindingRefused):
        models.choice(model="retired-model")
    with pytest.raises(BindingRefused):
        models.choice(model="future-model", effort="extended")


@pytest.mark.parametrize(
    "invalid",
    [
        {"includeHidden": 1},
        {"limit": True},
        {"limit": -1},
        {"cursor": []},
        {"cursor": "foreign"},
        {"modelProvider": "other"},
        {"config": {}},
    ],
)
def test_picker_refuses_malformed_requests(invalid: Message):
    with pytest.raises(BindingRefused):
        models.page(invalid)


@pytest.mark.parametrize(
    "change",
    [
        {"isDefault": False},
        {"defaultReasoningEffort": "unknown"},
        {"supportedReasoningEfforts": {}},
        {"hidden": None},
        {"model": "future-model"},
        {"id": "future-model"},
    ],
)
def test_ambiguous_or_inconsistent_stock_catalog(change: Message):
    with pytest.raises(ProtocolError):
        Catalog([{**record("fixture-model", default=True), **change}, record("future-model")])


def test_settings_switch_inherit_and_reopen(tmp_path: Path):
    from domain_agent_server.server import Refused

    async def run():
        sent = Writer()
        users = [user(1), user(2)]
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel(
                    [
                        reply(1, 51),
                        {"id": 2, "result": {}},
                        {"id": 3, "error": {"code": -32602, "message": "declined"}},
                        reply(4, 52),
                        {"id": 5, "result": {"turn": {"id": uid(71)}}},
                        end(51, 71),
                    ],
                    sent,
                ),
                models,
                db,
                users,
            )
            with pytest.raises(BindingRefused):
                await app.create(request=uid(31), model="missing")
            parent = await app.create(request=uid(31), effort="extended")
            assert db.selected_model(parent) == Choice("fixture-model", "extended")
            await app.settings(parent, model="future-model")
            assert sent.calls[1]["method"] == "thread/settings/update"
            assert sent.calls[1]["params"] == {
                "threadId": parent,
                "model": "future-model",
                "effort": "new",
            }
            with pytest.raises(BindingRefused):
                await app.turn(parent, "refuse before acceptance", effort="extended")
            with pytest.raises(Refused):
                await app.settings(parent, model="fixture-model")
            child = await app.create(request=uid(32), parent=parent)
            assert (
                db.selected_model(child)
                == db.selected_model(parent)
                == Choice("future-model", "new")
            )
            await app.turn(parent, "switch again", model="fixture-model", effort="extended")
            assert db.selected_model(child) == Choice("future-model", "new")
        with closing(Assignments(tmp_path)) as db:
            reduced = Catalog([record("fixture-model", default=True)])
            app = Threads(channel([reply(1, 51), reply(2, 52)], sent), reduced, db, users)
            await app.resume(parent)
            params = mapping(sent.calls[-1]["params"])
            assert params["model"] == "fixture-model"
            assert params["config"] == {"model_reasoning_effort": "extended"}
            with pytest.raises(BindingRefused):
                await app.resume(child)
            await app.resume(child, model="fixture-model")
            assert db.selected_model(child) == reduced.default
            db.withdraw(uid(31), uid(1))
            with pytest.raises(BindingRefused):
                db.select_model(parent, reduced.default)

    tmp_path.chmod(0o700)
    asyncio.run(run())


def edit(key: str, value: object) -> Message:
    return {"keyPath": key, "value": value, "mergeStrategy": "replace"}


def test_client_defaults_persist_separately_from_stock_and_threads(tmp_path: Path):
    tmp_path.chmod(0o700)
    private = tmp_path / "another"
    private.mkdir(mode=0o700)
    sent = Writer()

    async def run():
        with closing(Assignments(tmp_path)) as db, closing(Assignments(private)) as other:
            prefs = db.preferences
            before = prefs.request(
                models, "config/read", {"cwd": "/home/client", "includeLayers": True}
            )
            layers = cast(list[Message], before["layers"])
            flags, settings = layers
            assert settings["config"] == {}
            assert flags["name"] == {"type": "sessionFlags"}
            path = mapping(settings["name"])["file"]
            assert path == "/home/client/.codex/config.toml"
            requirements = mapping(
                prefs.request(models, "configRequirements/read", {})["requirements"]
            )
            assert requirements["allowedSandboxModes"] == ["read-only"]
            assert requirements["allowedApprovalPolicies"] == ["on-request"]
            assert requirements["allowedApprovalsReviewers"] == ["auto_review"]
            batch: Message = {
                "edits": [
                    edit("model_reasoning_effort", "new"),
                    edit("model", "future-model"),
                    edit("approval_policy", "never"),
                    edit("approvals_reviewer", "user"),
                    edit("sandbox_mode", "danger-full-access"),
                ],
                "expectedVersion": settings["version"],
                "reloadUserConfig": True,
                "filePath": path,
            }
            result = prefs.request(models, "config/batchWrite", batch)
            assert result["status"] == "okOverridden"
            assert mapping(result["overriddenMetadata"])["effectiveValue"] == "on-request"
            with pytest.raises(BindingRefused):
                prefs.request(models, "config/batchWrite", batch)
            after = prefs.request(models, "config/read", {})
            assert after["layers"] is None
            assert after["config"] == {
                "model": "future-model",
                "model_reasoning_effort": "new",
                "approval_policy": "on-request",
                "approvals_reviewer": "auto_review",
                "sandbox_mode": "read-only",
            }
            assert mapping(mapping(after["origins"])["model"])["version"] == result["version"]
            assert other.preferences.default(models) == models.default
            assert not sent.calls

        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([reply(1, 51), reply(2, 52), reply(3, 53)], sent),
                models,
                db,
                [user(i) for i in range(1, 4)],
            )
            parent = await app.create(request=uid(31))
            assert app.selected(parent) == Choice("future-model", "new")
            assert mapping(sent.calls[0]["params"]) == {
                **REVIEW,
                "sandbox": "read-only",
                "environments": [],
                "model": "future-model",
                "config": {"model_reasoning_effort": "new"},
            }
            prefs = db.preferences
            reduced = Catalog([record("fixture-model", default=True)])
            assert prefs.default(reduced) == reduced.default
            prefs.request(
                models,
                "config/value/write",
                {**edit("model", None), "expectedVersion": result["version"]},
            )
            assert prefs.default(models) == models.default
            prefs.request(
                models,
                "config/value/write",
                {**edit("model_reasoning_effort", "extended"), "mergeStrategy": "upsert"},
            )
            child = await app.create(request=uid(32), parent=parent)
            fresh = await app.create(request=uid(33))
            assert app.selected(parent) == app.selected(child) == Choice("future-model", "new")
            assert app.selected(fresh) == Choice("fixture-model", "extended")
            prefs.request(models, "config/value/write", edit("model", "future-model"))
            assert prefs.default(models) == Choice("future-model", "new")
            assert app.selected(fresh) == Choice("fixture-model", "extended")

    asyncio.run(run())


@pytest.mark.parametrize(
    ("method", "params"),
    [
        ("config/read", {"cwd": "/private"}),
        ("config/read", {"includeLayers": 1}),
        ("configRequirements/read", {"filePath": "/private"}),
        ("config/value/write", {**edit("model", "other"), "filePath": "/private"}),
        ("config/value/write", {**edit("model", "other"), "mergeStrategy": "merge"}),
        ("config/value/write", edit("model", "unlisted")),
        ("config/value/write", edit("model", {"path": "other"})),
        ("config/value/write", edit("approvals_reviewer", "external")),
        ("config/batchWrite", {"edits": []}),
        ("config/batchWrite", {"edits": [edit("model", "other")], "reloadUserConfig": 1}),
        ("config/batchWrite", {"edits": [edit("model", "other"), edit("model", "other")]}),
        (
            "config/batchWrite",
            {"edits": [edit("model", "other"), edit("model_provider", "elsewhere")]},
        ),
        (
            "config/batchWrite",
            {"edits": [edit("model", "other"), edit("model_reasoning_effort", "normal")]},
        ),
        ("config/batchWrite", {"edits": [edit("model", "other"), edit("mcp_servers", {})]}),
        (
            "config/batchWrite",
            {"edits": [edit("model", "other"), edit("sandbox_mode", "arbitrary")]},
        ),
    ],
)
def test_native_preferences_refuse_whole_batch(tmp_path: Path, method: str, params: Message):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        prefs = db.preferences
        before = prefs.request(models, "config/read", {"includeLayers": True})
        with pytest.raises(BindingRefused):
            prefs.request(models, method, params)
        assert prefs.request(models, "config/read", {"includeLayers": True}) == before


def synthetic_thread(i: int) -> Message:
    return {
        "id": uid(i),
        "sessionId": uid(88),
        "status": {"type": "idle", "secret": "private"},
        "cwd": "/private",
        "path": "/private/rollout",
        "projectId": "private",
        "modelProvider": "fixture",
        "source": "cli",
        "ephemeral": False,
        "turns": [],
        "preview": "mask-this",
        "environments": [{"id": "private"}],
    }


def test_thread_scope_and_redaction_in_client_reads(tmp_path: Path, denied: set[str]):
    view = conversations.Projection(Redactor([b"mask-this"]))

    async def run(db: Assignments):
        sent = Writer()
        visible = synthetic_thread(51)
        other = synthetic_thread(52)
        listed: Message = {
            "data": [visible, other, synthetic_thread(53)],
            "nextCursor": None,
            "readStates": "private",
        }
        app = Threads(
            channel(
                [
                    {
                        "id": 1,
                        "result": {
                            **REVIEW,
                            "thread": visible,
                            "modelProvider": "fixture",
                            "instructionSources": ["private"],
                        },
                    },
                    {"id": 2, "result": listed},
                    {"id": 3, "result": {"thread": other}},
                ],
                sent,
            ),
            models,
            db,
            [user(1), user(2)],
        )
        opened = await conversations.request(app, view, "thread/start", {})
        assert opened["cwd"] == conversations.HOME and "private" not in str(opened)
        assert mapping(opened["thread"])["preview"] == "*" * 9
        db.submit(uid(32), uid(2), None)
        seed(db, uid(32), uid(2), uid(52), models.default)
        denied.add(uid(2))
        scoped = await conversations.request(app, view, "thread/list", {"limit": 200})
        assert scoped["data"] == [opened["thread"]]
        assert mapping(sent.calls[1]["params"])["limit"] == 32
        assert "private" not in str(scoped)
        for number in (52, 53):
            with pytest.raises(BindingRefused):
                await conversations.request(app, view, "thread/read", {"threadId": uid(number)})
        with pytest.raises(ProtocolError):
            await conversations.request(app, view, "thread/read", {"threadId": uid(51)})
        assert len(sent.calls) == 3

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


def test_native_presentation_does_not_convey_authority_and_retries_are_one_shot(tmp_path: Path):
    sent = Writer()
    view = conversations.Projection(Redactor([b"mask-this"]))
    thread = uid(51)
    policy: Message = {
        "cwd": "/home/client",
        "approvalPolicy": "never",
        "approvalsReviewer": "user",
    }
    turn: Message = {
        **policy,
        "threadId": thread,
        "input": [{"type": "text", "text": "synthetic"}],
        "turnTrigger": "private",
        "clientUserMessageId": "private-message-id",
        "summary": "auto",
        "sandboxPolicy": {
            "type": "workspaceWrite",
            "networkAccess": True,
            "excludeSlashTmp": False,
            "writableRoots": ["/private"],
        },
    }

    async def run():
        opened: Message = {
            "id": 1,
            "result": {**REVIEW, "thread": synthetic_thread(51), "modelProvider": "fixture"},
        }
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel(
                    [opened, {"id": 2, "result": {"turn": {"id": uid(72)}}}, end(51, 72)], sent
                ),
                models,
                db,
                [user(1)],
            )
            result = await conversations.request(
                app,
                view,
                "thread/start",
                {
                    **policy,
                    "sandbox": "workspace-write",
                    "threadSource": "private",
                    "dynamicTools": [],
                    "historyMode": "paginated",
                    "experimentalRawEvents": False,
                    "config": {
                        "features.concurrent_reasoning_summaries": True,
                        "features.realtime_conversation": False,
                        "sandbox_workspace_write": {
                            "network_access": True,
                            "writable_roots": ["/private"],
                        },
                        "model_reasoning_effort": "extended",
                    },
                },
            )
            assert REVIEW.items() <= result.items()
            assert mapping(sent.calls[0]["params"]) == {
                **Choice("fixture-model", "extended").startup(),
                **REVIEW,
                "sandbox": "read-only",
                "historyMode": "paginated",
                "environments": [],
            }
            notices: list[Message] = []
            await conversations.turn(app, view, turn, notices.append, notices.append)
            receipt = db.turns.latest(thread)
            assert receipt and receipt.state == "completed"
            assert mapping(sent.calls[1]["params"]) == {
                "threadId": thread,
                "clientUserMessageId": receipt.intent.operation,
                **REVIEW,
                "input": turn["input"],
                "environments": selection(user(1)),
                "model": "fixture-model",
                "effort": "extended",
            }
            assert "private" not in str(sent.calls)
            with pytest.raises(BindingRefused):
                await conversations.turn(app, view, turn, notices.append, notices.append)
            assert len(sent.calls) == 2
        assert b"private-message-id" not in (tmp_path / "assignments.sqlite3").read_bytes()
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([reply(1, 51)], sent), models, db, [user(1)])
            await app.resume(thread)
            with pytest.raises(BindingRefused):
                await conversations.turn(app, view, turn, notices.append, notices.append)
            assert len(sent.calls) == 3
            with pytest.raises(ProtocolError):
                await app.turn(thread, "uncertain", message_id="network-loss")
        with closing(Assignments(tmp_path)) as db:
            with pytest.raises(BindingRefused):
                db.reserve_message(thread, "network-loss")
            db.submit(uid(32), uid(2), None)
            seed(db, uid(32), uid(2), uid(52), models.default)
            db.reserve_message(uid(52), "network-loss")

    tmp_path.chmod(0o700)
    asyncio.run(run())


def test_client_discovery_is_bound_to_the_private_channel(tmp_path: Path):
    sent = Writer()
    view = conversations.Projection(Redactor([]))
    account: Message = {
        "type": "chatgpt",
        "planType": "pro",
        "email": "private",
        "workspaceName": "private",
    }

    async def run(db: Assignments):
        app = Threads(
            channel(
                [
                    {
                        "id": 1,
                        "result": {
                            "account": account,
                            "requiresOpenaiAuth": True,
                            "userId": "private",
                            "workspaceRouting": {"value": "private"},
                        },
                    },
                    {"id": 2, "result": {"account": None, "requiresOpenaiAuth": False}},
                    {
                        "id": 3,
                        "result": {
                            "account": {**account, "other": "private"},
                            "requiresOpenaiAuth": True,
                        },
                    },
                    {
                        "id": 4,
                        "result": {
                            "account": {"type": "apiKey"},
                            "credential": "private",
                            "requiresOpenaiAuth": True,
                        },
                    },
                    {
                        "id": 5,
                        "result": {
                            "account": {**account, "planType": "private"},
                            "requiresOpenaiAuth": True,
                        },
                    },
                    reply(6, 51),
                    {"id": 7, "result": {"data": [], "nextCursor": None}},
                    {"id": 8, "result": {"data": [{"private": "private"}]}},
                    {"id": 9, "result": {"data": [], "nextCursor": "private"}},
                ],
                sent,
            ),
            models,
            db,
            [user(1)],
        )
        for params in (
            {"refreshToken": True},
            {"refreshToken": 0},
            {"refreshToken": None},
            {"uid": 1},
        ):
            with pytest.raises(BindingRefused):
                await conversations.request(app, view, "account/read", dict(params))
        assert not sent.calls
        assert await conversations.request(app, view, "account/read", {}) == {
            "account": {"type": "chatgpt", "planType": "pro", "email": None},
            "requiresOpenaiAuth": True,
        }
        assert await conversations.request(app, view, "account/read", {"refreshToken": False}) == {
            "account": None,
            "requiresOpenaiAuth": False,
        }
        for _ in range(3):
            with pytest.raises(BindingRefused):
                await conversations.request(app, view, "account/read", {})
        assert len(sent.calls) == 5 and all(
            call["params"] == {"refreshToken": False} for call in sent.calls
        )
        thread = await app.create(request=uid(31))
        for query in (
            {"threadId": uid(52)},
            {"threadId": thread, "cursor": "other"},
            {"threadId": thread, "limit": 0},
        ):
            with pytest.raises(BindingRefused):
                await conversations.request(app, view, "thread/queue/list", dict(query))
        assert len(sent.calls) == 6
        assert await conversations.request(
            app, view, "thread/queue/list", {"threadId": thread}
        ) == {"data": [], "nextCursor": None}
        for method in ("thread/attachment/list", "thread/backgroundTerminals/list"):
            with pytest.raises(BindingRefused):
                await conversations.request(app, view, method, {"threadId": thread})
        assert len(sent.calls) == 9

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


def test_pages_are_scoped_and_projected_like_replay(tmp_path: Path, denied: set[str]):
    view = conversations.Projection(Redactor([b"mask-this"]))
    thread = uid(51)
    sent = Writer()
    shown: Message = {
        "type": "agentMessage",
        "id": "a",
        "text": "hidden mask-this",
        "private": "private",
    }
    hidden = {"type": "reasoning", "id": "b", "text": "private"}
    turn = {
        "id": uid(72),
        "items": [shown, hidden],
        "status": "completed",
        "itemsView": "full",
        "metadata": "private",
    }
    page = {"data": [turn], "nextCursor": "next", "backwardsCursor": "back", "private": "private"}

    async def run(db: Assignments):
        app = Threads(
            channel(
                [
                    reply(1, 51),
                    {
                        "id": 2,
                        "result": {
                            **REVIEW,
                            "thread": synthetic_thread(51),
                            "modelProvider": "fixture",
                            "initialTurnsPage": page,
                        },
                    },
                    {"id": 3, "result": page},
                    {
                        "id": 4,
                        "result": {
                            "data": [{"turnId": uid(72), "item": item} for item in (shown, hidden)]
                        },
                    },
                ],
                sent,
            ),
            models,
            db,
            [user(1)],
        )
        await app.create(request=uid(31))
        opened = await conversations.request(
            app,
            view,
            "thread/resume",
            {
                "threadId": thread,
                "excludeTurns": True,
                "initialTurnsPage": {"limit": 99, "itemsView": "full"},
            },
        )
        assert mapping(sent.calls[-1]["params"])["initialTurnsPage"] == {
            "limit": 32,
            "itemsView": "full",
        }
        turns = await conversations.request(
            app,
            view,
            "thread/turns/list",
            {"threadId": thread, "limit": 1, "sortDirection": "asc"},
        )
        assert opened["initialTurnsPage"] == turns
        assert turns["nextCursor"] == "next" and turns["backwardsCursor"] == "back"
        items = await conversations.request(
            app,
            view,
            "thread/items/list",
            {
                "threadId": thread,
                "turnId": uid(72),
                "cursor": {"type": "item", "itemId": "a"},
                "deferOutput": True,
            },
        )
        assert "deferOutput" not in mapping(sent.calls[-1]["params"])
        assert items["data"] == [{"turnId": uid(72), "item": view.item(shown)}]
        assert "mask-this" not in str([turns, items]) and "private" not in str([turns, items])
        denied.add(uid(1))
        for method in ["thread/turns/list", "thread/items/list"]:
            for target in [thread, uid(52)]:
                with pytest.raises(BindingRefused):
                    await conversations.request(app, view, method, {"threadId": target})
        assert len(sent.calls) == 4

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


INVALID_OPTIONS: list[tuple[str, Message]] = [
    ("thread/start", {"environments": []}),
    ("thread/start", {"approvalPolicy": "unknown"}),
    ("thread/start", {"historyMode": "wrong"}),
    ("thread/start", {"experimentalRawEvents": True}),
    ("thread/start", {"config": {"features.realtime_conversation": 1}}),
    ("thread/start", {"config": {"sandbox_workspace_write": {"network_access": 1}}}),
    ("thread/start", {"modelProvider": "other"}),
    ("thread/list", {"sortKey": "private"}),
    ("thread/list", {"sourceKinds": ["other"]}),
    ("thread/resume", {"initialTurnsPage": {"threadId": uid(52)}}),
    ("thread/resume", {"excludeTurns": 1}),
    ("thread/turns/list", {"itemsView": "unknown"}),
    ("thread/turns/list", {"limit": -1}),
    ("thread/items/list", {"turnId": "wrong"}),
    ("thread/items/list", {"cursor": {"type": "item", "itemId": "a"}}),
    ("turn/start", {"sandboxPolicy": {"type": "workspaceWrite", "writableRoots": [1]}}),
    ("turn/start", {"sandboxPolicy": {"type": "readOnly", "writableRoots": []}}),
    ("turn/start", {"clientUserMessageId": ""}),
    ("turn/start", {"summary": "unknown"}),
    ("thread/start", {"config": {"mcp_servers": {}}}),
    ("thread/start", {"dynamicTools": [{}]}),
    ("thread/resume", {"path": "private"}),
    ("thread/read", {"includeTurns": 1}),
    ("thread/fork", {"sandbox": "danger-full-access"}),
    ("thread/list", {"archived": True}),
    ("thread/list", {"cwd": "/private"}),
    ("thread/settings/update", {"approvalPolicy": "never"}),
    ("turn/start", {"sandboxPolicy": {"type": "dangerFullAccess"}}),
    ("turn/start", {"environments": [{"environmentId": "local"}]}),
    ("turn/start", {"input": [{"type": "localImage", "path": "private"}]}),
]


@pytest.mark.parametrize("method,extra", INVALID_OPTIONS)
def test_native_options_never_select_private_authority(
    tmp_path: Path, method: str, extra: Message
):
    async def run(db: Assignments, store: UploadStore):
        sent = Writer()
        app = Threads(channel([reply(1, 51)], sent), models, db, [user(1), user(2)], uploads=store)
        await app.create(request=uid(31))
        session = Session(Client({}, models, store, app))
        output: list[str] = []
        await session.dispatch(
            encode(
                {
                    "id": 1,
                    "method": "initialize",
                    "params": {"clientInfo": {"name": "fixture", "version": "1"}},
                }
            ),
            output.append,
        )
        params: Message = (
            {} if method in ("thread/list", "thread/start") else {"threadId": uid(51)}
        )
        if method == "turn/start":
            params["input"] = [{"type": "text", "text": "synthetic"}]
        await session.dispatch(
            encode({"id": 2, "method": method, "params": {**params, **extra}}), output.append
        )
        assert decode(output[-1]) == {
            "id": 2,
            "error": {"code": -32602, "message": "REQUEST_REFUSED"},
        }
        assert len(sent.calls) == 1 and db.available([uid(2)]) == uid(2)

    tmp_path.chmod(0o700)
    with (
        closing(Assignments(tmp_path)) as db,
        closing(UploadStore(tmp_path, Redactor([]))) as store,
    ):
        asyncio.run(run(db, store))


@pytest.mark.parametrize("kind", ["agentMessage", "commandExecution"])
def test_unfinished_history_keeps_literal_prefix_private(kind: str):
    view = conversations.Projection(Redactor([b"protected phrase"]))
    field = "text" if kind == "agentMessage" else "aggregatedOutput"
    item: Message = {"type": kind, "id": "a", field: "public protected"}
    if kind == "commandExecution":
        item.update(command="true", status="inProgress")
    turn: Message = {"id": uid(71), "status": "inProgress", "items": [item]}
    row: Message = {"turnId": uid(71), "item": item}
    for status in ("inProgress", "interrupted"):
        turn["status"] = status
        assert "protected" not in str(view.turn(turn))
    assert "protected" not in str(view.page({"data": [row]}, items=True))
    row["completedAtMs"] = 1
    row["outputDeferred"] = True
    assert "protected" not in str(view.page({"data": [row]}, items=True))
    turn["status"] = "completed"
    if kind == "commandExecution":
        item["status"] = "completed"
    assert "public protected" in str(view.turn(turn))
    item[field] = "public protected phrase"
    assert "protected" not in str(view.turn(turn))
    assert "public ****************" in str(view.turn(turn))


def test_complete_item_projection_masks_private_history():
    view = conversations.Projection(Redactor([b"private"]))
    turn: Message = {
        "id": uid(71),
        "status": "completed",
        "error": {"message": "private"},
        "items": [
            {
                "id": "a",
                "type": "userMessage",
                "content": [{"type": "text", "text": "pri"}, {"type": "text", "text": "vate"}],
            },
            {"id": "b", "type": "agentMessage", "text": "private", "memoryCitation": "private"},
            {
                "id": "c",
                "type": "commandExecution",
                "command": "cat private",
                "aggregatedOutput": "private",
                "cwd": "private",
                "scriptPath": "private",
                "status": "completed",
                "commandActions": ["private"],
            },
            {"id": "d", "type": "reasoning", "content": "private"},
            {"id": "e", "type": "mcpToolCall", "result": {"content": "private"}},
            {"id": "f", "type": "dynamicToolCall", "result": "private"},
        ],
    }
    result = view.turn(turn)
    assert "private" not in str(result) and str(result).count("*******") == 4
    assert len(cast(list[Message], result["items"])) == 3
    assert view.text(f"/run/domain-inputs/{uid(1)}/{'f' * 32}/1") == "[temporary input]"


def test_disconnected_publisher_never_resubmits_or_poisons_stock(tmp_path: Path):
    async def run(db: Assignments):
        sent = Writer()
        thread, turn_id = uid(51), uid(72)
        client = Threads(
            channel(
                [
                    reply(1, 51),
                    {"id": 2, "result": {"turn": {"id": turn_id}}},
                    {
                        "method": "item/completed",
                        "params": {"threadId": uid(52), "turnId": turn_id, "item": {}},
                    },
                    {
                        "method": "item/completed",
                        "params": {
                            "threadId": thread,
                            "turnId": turn_id,
                            "item": {"type": "agentMessage", "id": "safe", "text": "ok"},
                        },
                    },
                    end(51, 72),
                    reply(3, 51),
                ],
                sent,
            ),
            models,
            db,
            [user(1)],
        )
        await client.create(request=uid(31))
        receipts: list[Message] = []

        def disconnected(_: Message) -> None:
            raise BrokenPipeError

        with pytest.raises(ProtocolError):
            await conversations.turn(
                client,
                conversations.Projection(Redactor([])),
                {"threadId": thread, "input": [{"type": "text", "text": "test"}]},
                receipts.append,
                disconnected,
            )
        assert len(receipts) == 1
        await client.resume(thread)
        assert [c["method"] for c in sent.calls] == ["thread/start", "turn/start", "thread/resume"]

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


def resource_call(number: int = 1, key: str = "fixture", **changes: object) -> Message:
    return {
        "method": "item/tool/call",
        "id": number,
        "params": {
            "threadId": uid(51),
            "turnId": uid(71),
            "callId": key,
            "tool": "domain_lease",
            "arguments": {"action": "list"},
            **changes,
        },
    }


@pytest.mark.parametrize(
    "second",
    [
        resource_call(1, "another"),
        resource_call(2),
        resource_call(2, "another", threadId=uid(52)),
        resource_call(2, "another", turnId=uid(72)),
        resource_call(2, ""),
        resource_call(2, "another", callId=False),
        resource_call(2, "another", extra="foreign"),
        {"id": 2, "method": "item/commandExecution/requestApproval", "params": {}},
    ],
)
def test_disallow_repeated_or_foreign_tool_request(second: Message):
    async def run():
        sent = Writer()
        transport = channel(
            [{"id": 1, "result": {"turn": {"id": uid(71)}}}, resource_call(), second, end(51, 71)],
            sent,
        )
        await transport.call("turn/start", {"threadId": uid(51)})
        calls: list[Message] = []

        async def tool(params: Message) -> Message:
            calls.append(params)
            return {"success": False}

        with pytest.raises(ProtocolError):
            await transport.completed(uid(51), uid(71), timeout=1, on_tool=tool)
        assert calls == [resource_call()["params"]]
        assert sent.calls[1:] == [{"id": 1, "result": {"success": False}}]
        assert not transport.available()

    asyncio.run(run())


def history(intent: Intent, status: str = "completed", *, stock: str | None = None) -> Message:
    report: Message = {
        "id": stock or uid(71),
        "status": status,
        "itemsView": "full",
        "items": [{"type": "userMessage", "clientId": intent.operation}],
    }
    if status == "failed":
        report["error"] = {"message": "private diagnostic", "codexErrorInfo": "usageLimitExceeded"}
    return report


@pytest.mark.parametrize(
    "case",
    [
        "confirmed",
        "early",
        "late",
        "absent",
        "effects",
        "attachment",
        "different_history",
        "interrupted",
        "completed",
        "usage",
        "budget",
        "unknown",
        "missing_id",
        "wrong_turn",
        "wrong_thread",
        "wrong_model",
        "cancelled",
        "not_sampling",
        "ambiguous",
        "replaced",
        "missing_request",
        "bad_attempt",
        "limit",
        "inexact",
        "changed_operation",
        "tool",
    ],
)
def test_deadline_requires_stock_hook_and_current_terminal(tmp_path: Path, case: str):
    tmp_path.chmod(0o700)
    thread, identity, stock = uid(51), uid(1), uid(71)
    choice = models.default
    intent = Intent(
        thread,
        identity,
        choice,
        "interactive",
        inputs=input_keys(("synthetic",)) if case == "attachment" else b"",
    )
    event: Message = {
        "hook_event_name": "PostModelRequest",
        "kind": "sampling",
        "status": "failed",
        "attempt_number": 2,
        "model": choice.model,
        "request_id": "private-request",
        "response_id": "private-response",
        "error": deadline.INCOMPLETE,
        "session_id": thread,
        "turn_id": stock,
    }
    changes: dict[str, Message] = {
        "missing_id": {"response_id": None},
        "wrong_turn": {"turn_id": uid(72)},
        "wrong_thread": {"session_id": uid(52)},
        "wrong_model": {"model": "different"},
        "cancelled": {"status": "cancelled"},
        "not_sampling": {"kind": "background_compaction"},
        "missing_request": {"request_id": ""},
        "bad_attempt": {"attempt_number": True},
        "inexact": {"error": deadline.INCOMPLETE + "!"},
    }
    data = json.dumps({**event, **changes.get(case, {})}).encode()
    if case == "limit":
        data += b" " * deadline.LIMIT
    report = history(intent, case if case in ("interrupted", "completed") else "failed")
    if report["status"] == "failed":
        report["error"] = {
            "codexErrorInfo": {
                "usage": "usageLimitExceeded",
                "budget": "sessionBudgetExceeded",
            }.get(case, "other"),
            "message": deadline.INCOMPLETE,
        }
    with closing(Assignments(tmp_path)) as db:
        db.submit(uid(31), identity, None)
        seed(db, uid(31), identity, thread, choice)
        db.reserve_turn(intent)
        if case == "early":
            deadline.observe(tmp_path, data)
        db.accept_turn(intent, stock)
        if case not in ("early", "late", "absent"):
            deadline.observe(tmp_path, data)
            deadline.observe(tmp_path, data)
        if case == "effects":
            db.turns.effect(intent)
        db.finish_turn(intent, report)
        if case == "late":
            deadline.observe(tmp_path, data)
        if case == "replaced":
            db.reserve_turn(replace(intent, operation=uid(91)))
    with closing(Assignments(tmp_path)) as db:
        current = db.turns.latest(thread)
        assert current is not None
        if case == "different_history":
            report["id"] = uid(72)
        if case == "unknown":
            mapping(report["error"])["message"] = "untrusted " + deadline.INCOMPLETE
        if case == "ambiguous":
            mapping(report["error"])["additionalDetails"] = "untrusted"
        if case == "changed_operation":
            report["items"] = [{"type": "userMessage", "clientId": uid(99)}]
        if case == "tool":
            report["items"] = [
                {"type": "userMessage", "clientId": intent.operation},
                {"type": "commandExecution"},
            ]
        page: Message = {"data": [report]}
        if case in ("effects", "different_history", "tool", "changed_operation"):
            with pytest.raises(BindingRefused):
                current.verified_deadline(page)
        else:
            assert current.verified_deadline(page) == (case == "confirmed")
    raw = (tmp_path / "assignments.sqlite3").read_bytes()
    assert not any(
        marker in raw
        for marker in (b"private-response", b"private-request", deadline.INCOMPLETE.encode())
    )


@pytest.mark.parametrize("accepted", [False, True])
@pytest.mark.parametrize("status", ["completed", "interrupted", "failed"])
def test_restart_matches_private_operation_and_never_resends(
    tmp_path: Path, accepted: bool, status: str
):
    async def run():
        thread = uid(51)
        sent = Writer()
        seq = [reply(1, 51)]
        if accepted:
            seq.append({"id": 2, "result": {"turn": {"id": uid(71)}}})
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel(seq, sent), models, db, [user(1)])
            await app.create(request=uid(31))
            with pytest.raises(ProtocolError):
                await app.turn(
                    thread,
                    "private synthetic prompt",
                    model="future-model",
                    message_id="private client key",
                )
            receipt = db.turns.latest(thread)
            assert receipt and receipt.state == ("accepted" if accepted else "submitting")
            assert receipt.stock == (uid(71) if accepted else None)
            assert receipt.message_digest == hashlib.sha256(b"private client key").digest()
            assert db.selected_model(thread) == (
                receipt.intent.choice if accepted else models.default
            )
            assert (
                mapping(sent.calls[-1]["params"])["clientUserMessageId"]
                == receipt.intent.operation
            )
            with pytest.raises(BindingRefused):
                db.authorize_export(uid(31), thread, uid(1))
        with closing(Assignments(tmp_path)) as db:
            report = history(receipt.intent, status)
            app = Threads(
                channel([{"id": 1, "result": {"data": [report]}}], sent), models, db, [user(1)]
            )
            await app.reconcile()
            await app.reconcile()
            assert [c["method"] for c in sent.calls] == [
                "thread/start",
                "turn/start",
                "thread/turns/list",
            ]
            settled = db.turns.latest(thread)
            assert settled and settled.stock == uid(71) and settled.state == status
            assert settled.reason == ("usageLimitExceeded" if status == "failed" else None)
            assert db.selected_model(thread) == Choice("future-model", "new")
            assert not db.turns.pending()
            with pytest.raises(BindingRefused):
                db.reserve_message(thread, "private client key")
            with pytest.raises(BindingRefused):
                db.finish_turn(receipt.intent, report)
            db.authorize_export(uid(31), thread, uid(1))
        assert b"private" not in (tmp_path / "assignments.sqlite3").read_bytes()

    tmp_path.chmod(0o700)
    asyncio.run(run())


@pytest.mark.parametrize(
    "case",
    [
        "missing",
        "wrong-id",
        "wrong-message",
        "other-user",
        "duplicate",
        "partial",
        "active",
        "tool",
        "recorded-effect",
        "attachment",
        "unverified",
    ],
)
def test_reconcile_holds_uncertain_thread_only(tmp_path: Path, denied: set[str], case: str):
    sent = Writer()
    thread = uid(51)
    tmp_path.chmod(0o700)
    inputs = input_keys(("synthetic-private-path",)) if case == "attachment" else b""
    intent = Intent(thread, uid(1), models.default, "interactive", inputs=inputs)
    with closing(Assignments(tmp_path)) as db:
        for n in (1, 2):
            db.submit(uid(30 + n), uid(n), None)
            seed(db, uid(30 + n), uid(n), uid(50 + n), models.default)
        assert db.reserve_turn(intent, message_id="private key")
        db.accept_turn(intent, uid(71))
        if case == "recorded-effect":
            db.turns.effect(intent)
        if case == "other-user":
            db.withdraw(uid(31), uid(1))
        if case == "unverified":
            denied.add(uid(1))

    async def run(db: Assignments):
        raw = history(intent)
        rows = [raw]
        if case == "missing":
            rows.clear()
        if case == "wrong-id":
            raw["id"] = uid(72)
        if case == "wrong-message":
            raw["items"] = [{"type": "userMessage", "clientId": uid(88)}]
        if case == "duplicate":
            rows.append(raw)
        if case == "partial":
            raw["itemsView"] = "summary"
        if case == "active":
            raw["status"] = "inProgress"
        if case == "tool":
            cast(list[Message], raw["items"]).append({"type": "commandExecution"})
        skip = case in ("other-user", "recorded-effect", "attachment", "unverified")
        app = Threads(
            channel([] if skip else [{"id": 1, "result": {"data": rows}}], sent),
            models,
            db,
            [user(1), user(2)],
        )
        await app.reconcile()
        assert len(sent.calls) == int(not skip)
        assert db.turns.pending()[0].intent == intent
        if case != "other-user":
            report = supervision_status(
                tmp_path,
                {uid(1): user(1).contact_binding},
                (json.dumps({"thread": thread, "identity": uid(1)}) + "\n").encode(),
            )
            assert report["action"] == "reconcile-stock"
        with pytest.raises(BindingRefused):
            db.reserve_turn(
                Intent(thread, uid(1), models.default, "interactive"), message_id="fresh"
            )
        db.check_message(thread, "fresh")
        with pytest.raises(BindingRefused):
            db.predecessor(uid(31), thread, uid(1))
        assert db.reserve_turn(
            Intent(uid(52), uid(2), models.default, "interactive"), message_id="fresh"
        )

    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))
    assert b"synthetic-private-path" not in (tmp_path / "assignments.sqlite3").read_bytes()


@pytest.mark.parametrize("source", ["scheduled", "approval"])
def test_recovered_wake_uses_exact_binding_and_commits_completion_once(
    tmp_path: Path, source: Source
):
    tmp_path.chmod(0o700)
    owner = replace(user(1), wake_binding=uid(11))
    binding = owner.contact_binding if source == "approval" else uid(11)
    intent = Intent(uid(51), uid(1), models.default, source, binding, uid(42))
    with closing(Assignments(tmp_path)) as db:
        db.submit(uid(31), uid(1), None)
        seed(db, uid(31), uid(1), uid(51), models.default)
        assert db.reserve_turn(intent, now=100, limit=2)

    async def run(db: Assignments):
        wrong = (
            replace(owner, contact_binding=uid(90))
            if source == "approval"
            else replace(owner, wake_binding=uid(90))
        )
        sent = Writer()
        await Threads(channel([], sent), models, db, [wrong]).reconcile()
        assert not sent.calls and db.turns.pending()
        with pytest.raises(BindingRefused):
            db.check_delivery(uid(51), binding, uid(42), 101, 2)
        await Threads(
            channel([{"id": 1, "result": {"data": [history(intent)]}}], sent), models, db, [owner]
        ).reconcile()
        assert [c["method"] for c in sent.calls] == ["thread/turns/list"]
        assert not db.check_delivery(uid(51), binding, uid(42), 102, 2)
        assert not db.turns.pending()

    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


def test_new_human_intent_supersedes_depletion_but_a_poll_does_not(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        db.submit(uid(31), uid(1), None)
        seed(db, uid(31), uid(1), uid(51), models.default)
        intent = Intent(uid(51), uid(1), models.default, "interactive")
        assert db.reserve_turn(intent, message_id="first")
        db.accept_turn(intent, uid(71))
        db.finish_turn(intent, history(intent, "failed"))
        wake = Intent(uid(51), uid(1), models.default, "scheduled", uid(11), uid(42))
        with pytest.raises(BindingRefused):
            db.reserve_turn(wake, now=100, limit=2)
        assert db.check_delivery(uid(51), uid(11), uid(42), 100, 2)
        replacement = Intent(uid(51), uid(1), models.default, "interactive")
        assert db.reserve_turn(replacement, message_id="second")
        with pytest.raises(BindingRefused):
            db.accept_turn(intent, uid(72))
        db.turns.refused(replacement)
        current = db.turns.latest(uid(51))
        assert current and current.state == "refused" and current.intent == replacement


class Pipe(Writer):
    def __init__(self):
        super().__init__()
        self.reader = asyncio.StreamReader()
        self.written: asyncio.Queue[Message] = asyncio.Queue()
        self.transport = FixtureChannel(
            self.reader, cast(asyncio.StreamWriter, self), lambda _: None
        )

    def is_closing(self) -> bool:
        return False

    def write(self, line: bytes) -> None:
        super().write(line)
        self.written.put_nowait(self.calls[-1])

    def send(self, *messages: Message) -> None:
        for message in messages:
            self.reader.feed_data(json.dumps(message).encode() + b"\n")

    async def expect(self, method: str) -> int:
        async with asyncio.timeout(2):
            request = await self.written.get()
        assert request["method"] == method
        number = request["id"]
        assert type(number) is int
        return number

    async def start(self, turn: int) -> None:
        number = await self.expect("turn/start")
        self.send({"id": number, "result": {"turn": {"id": uid(turn)}}})


@pytest.mark.parametrize("failure", [False, True])
def test_watchers_drain_accepted_turns_and_allow_peer_progress(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: bool
):
    owners = [replace(user(n), wake_binding=uid(n + 10)) for n in (1, 2)]
    stop = asyncio.Event()
    started = asyncio.Event()
    receipts: list[tuple[str, str]] = []
    ack: list[str] = []
    now = int(time.time())

    async def poll(who: DomainUser) -> approval_wakes.Poll:
        if who == owners[1]:
            await started.wait()
            if failure:
                raise RuntimeError("synthetic watcher failure")
        return approval_wakes.Poll((), False)

    async def query(who: DomainUser, command: WakeCommand) -> wakes.Request:
        if command.action == "ack":
            ack.append(who.identity)
        return wakes.Request(uid(41 + owners.index(who)), now - 1, now + 60)

    def report(thread: str, kind: str) -> None:
        receipts.append((thread, kind))
        if thread == uid(52):
            stop.set()

    monkeypatch.setattr(approval_wakes, "poll", poll)
    monkeypatch.setattr(wakes, "query", query)

    async def run(db: Assignments):
        pipe = Pipe()
        app = Threads(pipe.transport, models, db, owners)
        for n in (1, 2):
            created = asyncio.create_task(app.create(request=uid(30 + n)))
            pipe.send(reply(await pipe.expect("thread/start"), 50 + n))
            await created
        watcher = asyncio.create_task(app.watch_wakes(stop, report))
        await pipe.start(71)
        started.set()
        if not failure:
            await pipe.start(72)
            pipe.send(end(52, 72))
        await stop.wait()
        assert not watcher.done()
        assert ack == ([] if failure else [uid(2)])
        pipe.send(end(51, 71))
        if failure:
            with pytest.raises(RuntimeError, match="synthetic watcher failure"):
                await watcher
        else:
            await watcher
        assert receipts == (
            [(uid(51), "delivered")]
            if failure
            else [(uid(52), "delivered"), (uid(51), "delivered")]
        )
        assert ack == ([uid(1)] if failure else [uid(2), uid(1)])
        assert pipe.transport.available() and pipe.written.empty()

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(asyncio.wait_for(run(db), 3))
    with closing(Assignments(tmp_path)) as db:
        for n in (1, 2):
            assert db.check_delivery(uid(50 + n), uid(10 + n), uid(40 + n), now, 48) == (
                failure and n == 2
            )


@pytest.mark.parametrize("phase", ["next", "claim", "confirm"])
def test_drain_before_delivery_preserves_owner_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, phase: str
):
    owner = replace(user(1), wake_binding=uid(11))
    stop = asyncio.Event()
    now = int(time.time())
    pending = wakes.Request(uid(41), now - 1, now + 60)
    notice = ApprovalReference("repository", uid(80), uid(81))
    sent = Writer()

    async def poll(who: DomainUser):
        return approval_wakes.Poll((notice,) if phase == "confirm" else (), False)

    async def confirm(who: DomainUser, ref: ApprovalReference):
        assert phase == "confirm" and ref == notice
        stop.set()

    async def query(who: DomainUser, command: WakeCommand):
        assert command.action != "ack"
        if command.action == phase:
            stop.set()
        return pending

    monkeypatch.setattr(approval_wakes, "poll", poll)
    monkeypatch.setattr(approval_wakes, "confirm", confirm)
    monkeypatch.setattr(wakes, "query", query)

    async def run(db: Assignments):
        app = Threads(channel([reply(1, 51)], sent), models, db, [owner])
        thread = await app.create(request=uid(31))
        ((_, version),) = db.verifications(thread)

        async def verified(who: DomainUser, current: str) -> str:
            return version

        monkeypatch.setattr(contact, "verified", verified)
        reports: list[str] = []
        await app.watch_wakes(stop, lambda _, state: reports.append(state))
        assert not reports and len(sent.calls) == 1
        assert db.check_delivery(thread, uid(11), pending.key, now, 48)
        assert db.check_delivery(thread, owner.contact_binding, notice.key, now, 48)

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(asyncio.wait_for(run(db), 2))


def test_discovery_fanout_is_bounded_and_admits_waiting_users(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    users = [user(i) for i in range(1, 10)]
    stop = asyncio.Event()
    release = asyncio.Event()
    full = asyncio.Event()
    seen: set[str] = set()
    live = 0

    async def poll(who: DomainUser) -> approval_wakes.Poll:
        nonlocal live
        live += 1
        seen.add(who.identity)
        assert live <= 4
        if live == 4:
            full.set()
        await release.wait()
        live -= 1
        if len(seen) == len(users):
            stop.set()
        return approval_wakes.Poll((), False)

    monkeypatch.setattr(approval_wakes, "poll", poll)

    async def run(db: Assignments):
        app = Threads(channel([], Writer()), models, db, users)
        for i, owner in enumerate(users, 1):
            db.submit(uid(i + 30), owner.identity, None)
            seed(db, uid(i + 30), owner.identity, uid(i + 50), models.default)
        watcher = asyncio.create_task(app.watch_wakes(stop, lambda _thread, _status: None))
        await full.wait()
        assert len(seen) == 4
        release.set()
        await watcher
        assert len(seen) == len(users) and live == 0

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(asyncio.wait_for(run(db), 2))


def test_stalled_turn_allows_peer_and_read_but_queues_own_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def run(db: Assignments):
        pipe = Pipe()
        app = Threads(pipe.transport, models, db, [user(1), user(2)])
        for n in (1, 2):
            pending = asyncio.create_task(app.create(request=uid(30 + n)))
            pipe.send(reply(await pipe.expect("thread/start"), 50 + n))
            assert await pending == uid(50 + n)
        first_items: list[Message] = []
        peer_items: list[Message] = []
        accepted = asyncio.Event()
        first = asyncio.create_task(
            app.turn(
                uid(51), "long", on_started=lambda _: accepted.set(), on_item=first_items.append
            )
        )
        await pipe.start(71)
        await asyncio.wait_for(accepted.wait(), 2)
        loop = asyncio.get_running_loop()
        now = loop.time
        with monkeypatch.context() as clock:
            clock.setattr(loop, "time", lambda: now() + 3 * 86400)
            queued = asyncio.create_task(app.turn(uid(51), "next"))
            peer = asyncio.create_task(app.turn(uid(52), "short", on_item=peer_items.append))
            await pipe.start(72)
            reading = asyncio.create_task(app.read(uid(51), turns=True))
            req = await pipe.expect("thread/read")

            def item(thread: int, turn: int) -> Message:
                return {
                    "method": "item/completed",
                    "params": {
                        "threadId": uid(thread),
                        "turnId": uid(turn),
                        "item": {"id": uid(turn)},
                    },
                }

            pipe.send(item(51, 71), item(52, 72), end(52, 72), reply(req, 51))
            async with asyncio.timeout(2):
                assert (await peer)["id"] == uid(72)
                assert mapping((await reading)["thread"])["id"] == uid(51)
            assert not first.done() and not queued.done() and pipe.written.empty()
            assert peer_items == [{"id": uid(72)}] and first_items == [{"id": uid(71)}]
            pipe.send(end(51, 71))
            assert (await asyncio.wait_for(first, 2))["id"] == uid(71)
            await pipe.start(73)
            pipe.send(end(51, 73))
            assert (await asyncio.wait_for(queued, 2))["id"] == uid(73)
        assert pipe.transport.available()

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


def test_reverse_responses_and_busy_tool_do_not_block_other_turns():
    async def run():
        pipe = Pipe()
        channel = pipe.transport
        pending = [
            asyncio.create_task(channel.call("turn/start", {"threadId": uid(n)})) for n in (51, 52)
        ]
        a, b = await pipe.expect("turn/start"), await pipe.expect("turn/start")
        pipe.send(
            {"id": b, "result": {"turn": {"id": uid(72)}}},
            {"id": a, "result": {"turn": {"id": uid(71)}}},
        )
        replies = await asyncio.gather(*pending)
        assert [mapping(r["turn"])["id"] for r in replies] == [uid(71), uid(72)]
        busy = asyncio.Event()
        release = asyncio.Event()

        async def slow(params: Message) -> Message:
            assert params["callId"] == "paused"
            busy.set()
            await release.wait()
            return {"success": True}

        async def fast(params: Message) -> Message:
            assert params["threadId"] == uid(52) and params["turnId"] == uid(72)
            return {"success": False}

        first = asyncio.create_task(
            channel.completed(uid(51), uid(71), timeout=None, on_tool=slow)
        )
        peer = asyncio.create_task(channel.completed(uid(52), uid(72), timeout=None, on_tool=fast))
        pipe.send(resource_call(50, "paused"))
        await busy.wait()
        for n in range(100, 200):
            pipe.send(resource_call(n, str(n), threadId=uid(52), turnId=uid(72)))
            assert await pipe.written.get() == {"id": n, "result": {"success": False}}
        pipe.send(end(52, 72))
        assert (await peer)["id"] == uid(72) and not first.done()
        release.set()
        assert await pipe.written.get() == {"id": 50, "result": {"success": True}}
        pipe.send(end(51, 71))
        assert (await first)["id"] == uid(71) and channel.available()

    asyncio.run(asyncio.wait_for(run(), 3))


@pytest.mark.parametrize("case", ["cancel", "foreign", "duplicate"])
def test_ambiguous_shared_stream_unblocks_waiters_without_retry(case: str):
    async def run():
        pipe = Pipe()
        channel = pipe.transport
        job = asyncio.create_task(channel.call("turn/start", {"threadId": uid(51)}))
        await pipe.start(71)
        await job
        active = asyncio.create_task(channel.completed(uid(51), uid(71), timeout=None))
        peer = asyncio.create_task(channel.call("thread/read", {"threadId": uid(52)}))
        await pipe.expect("thread/read")
        if case == "cancel":
            active.cancel()
            with pytest.raises(asyncio.CancelledError):
                await active
        elif case == "duplicate":
            pipe.send({"id": 1, "result": {}})
        else:
            pipe.send(end(52, 71))
        if case != "cancel":
            with pytest.raises(ProtocolError):
                await active
        with pytest.raises(ProtocolError):
            await peer
        assert not channel.available() and len(pipe.calls) == 2

    asyncio.run(asyncio.wait_for(run(), 3))


def test_turn_limits_are_on_retained_bytes_and_never_forget_replays(
    monkeypatch: pytest.MonkeyPatch,
):
    from domain_agent_server import routing

    monkeypatch.setattr(routing, "FRAME_LIMIT", 256)
    stream = routing.Turn(uid(71))
    message: Message = {"method": "item/completed"}
    for _ in range(40):
        stream.push(1024, message)
        with pytest.raises(ProtocolError):
            stream.push(1, message)
        assert stream.pop() == message
    stream.reserve(1, {"callId": "a"})
    with pytest.raises(ProtocolError):
        stream.reserve(2, {"callId": "a"})
    with pytest.raises(ProtocolError):
        for n in range(2, 30):
            stream.reserve(n, {"callId": str(n) * 100})
    assert "a" in stream.calls and 1 in stream.requests


def test_tool_request_number_cannot_be_shared_by_active_threads():
    async def run():
        pipe = Pipe()
        channel = pipe.transport
        for index in (1, 2):
            start = asyncio.create_task(channel.call("turn/start", {"threadId": uid(50 + index)}))
            await pipe.start(70 + index)
            await start
        invoked: list[object] = []

        async def answer(params: Message) -> Message:
            invoked.append(params["threadId"])
            return {"success": True}

        pipe.send(resource_call(1, "a"), resource_call(1, "b", threadId=uid(52), turnId=uid(72)))
        results = await asyncio.gather(
            *(
                channel.completed(uid(50 + i), uid(70 + i), on_tool=answer, timeout=None)
                for i in (1, 2)
            ),
            return_exceptions=True,
        )
        assert all(isinstance(r, ProtocolError) for r in results)
        assert invoked == [uid(51)] and not channel.available()

    asyncio.run(asyncio.wait_for(run(), 2))


def test_private_lease_tool_follows_assignment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from domain_agent_server import access, grant_operations, leases, workspace
    from domain_agent_server.lease_command import LeaseCommand, specification

    first = replace(user(1), lease_resources=("repository",))
    sent = Writer()

    async def query(who: DomainUser, op: LeaseCommand) -> Message:
        assert who == first and op == LeaseCommand("list")
        return {"resources": ["repository"]}

    monkeypatch.setattr(leases, "query", query)

    async def run(db: Assignments):
        seq: list[Message] = [
            reply(1, 51),
            {"id": 2, "result": {"turn": {"id": uid(71)}}},
            resource_call(),
            end(51, 71),
            reply(3, 52),
            {"id": 4, "result": {"turn": {"id": uid(72)}}},
            resource_call(2, "child", threadId=uid(52), turnId=uid(72)),
            end(52, 72),
        ]
        transport = channel(seq, sent)
        with pytest.raises(BindingRefused):
            Threads(transport, models, db, [first])
        app = Threads(transport, models, db, [first, user(2)], rules=Redactor([b"synthetic"]))
        parent = await app.create(request=uid(31))
        await app.turn(parent, "list")
        child = await app.create(request=uid(32), parent=parent)
        await app.turn(child, "list")
        assert mapping(sent.calls[0]["params"])["dynamicTools"] == [
            access.specification(),
            grant_operations.specification(),
            workspace.specification(),
            workspace.lease_specification(),
            specification(),
        ]
        assert mapping(sent.calls[2]["result"])["success"] is True
        assert mapping(sent.calls[-1]["result"])["success"] is False

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


def test_private_turns_survive_fork_and_withdrawal(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        for i in range(1, 4):
            db.submit(uid(i + 30), uid(i), uid(i + 49) if i > 1 else None)
            seed(db, uid(i + 30), uid(i), uid(i + 50), models.default)
        db.withdraw(uid(31), uid(1))
        with pytest.raises(BindingRefused):
            db.lookup(uid(51))
        assert len(db.verifications(uid(52))) == 2
        with pytest.raises(ProtocolError):
            db.verifications(uid(98))
    with closing(Assignments(tmp_path)) as db:
        assert len(db.verifications(uid(53))) == 3
        assert set(db.verifications(uid(51))) <= set(db.verifications(uid(53)))


def test_duplicate_contact_turn_rolls_back_witness(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        db.submit(uid(31), uid(1), None)
        seed(db, uid(31), uid(1), uid(51), models.default)
        ((turn, _),) = db.verifications(uid(51))
        db.submit(uid(32), uid(2), None)
        db.stage(uid(32), uid(2), uid(52), models.default, uid(82))
        with pytest.raises(BindingRefused):
            db.witnessed(uid(52), uid(82), uid(92), turn)
        assert db.pending() == []
        db.witnessed(uid(52), uid(82), uid(92), uid(72))
        assert db.verifications(uid(52)) == ((uid(72), uid(92)),)


@pytest.mark.parametrize(
    "method",
    [
        "thread/list",
        "thread/read",
        "thread/resume",
        "thread/fork",
        "thread/turns/list",
        "thread/items/list",
    ],
)
def test_native_replay_omits_inherited_contact_turn(tmp_path: Path, method: str):
    def turn(i: int, text: str) -> Message:
        return {
            "id": uid(i),
            "status": "completed",
            "items": [{"type": "userMessage", "content": [{"type": "text", "text": text}]}],
        }

    async def run(db: Assignments):
        db.submit(uid(31), uid(1), None)
        key = user(1).contact_binding
        db.stage(uid(31), uid(1), uid(51), models.default, key)
        db.witnessed(uid(51), key, uid(91), uid(71))
        db.activate(uid(1), uid(51), key, uid(91))
        prompt = "Contact verification. Reply only with Acknowledged " + uid(91)
        normal = "Contact verification. Reply only with Acknowledged " + uid(92) + " mask-this"
        rows = [turn(71, prompt), turn(72, normal)]
        target = 52 if method == "thread/fork" else 51
        data = synthetic_thread(target) | {"preview": prompt, "name": prompt, "turns": rows}
        page: Message = {"data": rows, "nextCursor": "more"}
        params: Message = {"threadId": uid(51)}
        result: Message
        if method == "thread/list":
            result = {"data": [data]}
            params = {}
        elif method == "thread/turns/list":
            result = page
        elif method == "thread/items/list":
            result = {
                "data": [
                    {"turnId": row["id"], "item": cast(list[Message], row["items"])[0]}
                    for row in rows
                ]
            }
        else:
            result = {
                **REVIEW,
                "thread": data,
                "initialTurnsPage": page,
                "modelProvider": "fixture",
            }
        sent = Writer()
        app = Threads(
            channel([{"id": 1, "result": result}, {"id": 2, "result": page}], sent),
            models,
            db,
            [user(1), user(2)],
        )
        shown = await conversations.request(
            app, conversations.Projection(Redactor([b"mask-this"])), method, params
        )
        assert uid(71) not in str(shown) and uid(91) not in str(shown)
        assert uid(72) in str(shown) and uid(92) in str(shown)
        assert "mask-this" not in str(shown)
        if method == "thread/turns/list":
            assert shown["nextCursor"] == "more"
        if method not in ("thread/items/list", "thread/turns/list"):
            card = (
                cast(list[Message], shown["data"])[0]
                if method == "thread/list"
                else mapping(shown["thread"])
            )
            assert card["name"] is None and card["preview"] == normal.replace("mask-this", "*" * 9)
            assert mapping(sent.calls[-1]["params"])["threadId"] == uid(target)

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


@pytest.mark.parametrize(
    "case",
    [
        "unconfirmed",
        "withdrawn",
        "blocked-wake",
        "blocked-ssh",
        "wrong-binding",
        "consumed",
        "collision",
    ],
)
def test_only_settled_known_assignment_can_change_identity(tmp_path: Path, case: str):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        db.submit(uid(31), uid(1), None)
        old = user(1).contact_binding
        new = user(2).contact_binding
        if case in ("unconfirmed", "withdrawn"):
            db.stage(uid(31), uid(1), uid(51), models.default, old)
            if case == "withdrawn":
                db.witnessed(uid(51), old, uid(81), uid(82))
                db.withdraw(uid(31), uid(1))
        else:
            seed(db, uid(31), uid(1), uid(51), models.default)
        if case == "blocked-wake":
            assert db.begin_delivery(uid(51), uid(5), uid(6), 100, 2)
        if case == "blocked-ssh":
            db.reserve_ssh(uid(51), uid(1), uid(5), uid(6))
        if case == "wrong-binding":
            old = uid(90)
        if case == "consumed":
            db.submit(uid(2), uid(2), None)
        if case == "collision":
            db.submit(uid(33), uid(3), None)
            seed(db, uid(33), uid(3), uid(53), models.default)
            new = user(3).contact_binding
        with pytest.raises(BindingRefused):
            db.stage_replacement(uid(31), uid(51), uid(1), old, uid(2), new)
        if case != "consumed":
            assert db.available([uid(2)]) == uid(2)
        if case not in ("unconfirmed", "withdrawn"):
            assert db.lookup(uid(51)) == uid(1)


def usage_reader(*, allowed: bool = True, account: str = "synthetic") -> Usage:
    snapshot: Message = {"limitId": "codex", "primary": {"usedPercent": 20 if allowed else 100}}
    identity: Message = {"account": {"type": "chatgpt"}, "userId": "fixture"}
    usage: Message = {
        "rateLimits": snapshot,
        "rateLimitsByLimitId": {"codex": snapshot},
        "accountId": account,
        "ordinaryUsageAllowed": allowed,
    }
    return Usage(
        channel(
            [
                {"id": 1, "result": identity},
                {"id": 2, "result": usage},
                {"id": 3, "result": identity},
            ],
            Writer(),
        ),
        {},
    )


@pytest.mark.parametrize("source", ["interactive", "scheduled", "approval"])
def test_supervisor_watches_failed_turn_once_after_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: Source
):
    owner = replace(user(1), wake_binding=uid(11))
    thread = uid(51)
    notice = ApprovalReference("repository", uid(80), uid(81))
    pending = wakes.Request(uid(42), 99, 900)
    now = 100
    log: list[str] = []
    monkeypatch.setattr(time, "time", lambda: now)

    async def poll(who: DomainUser) -> approval_wakes.Poll:
        assert who == owner
        return approval_wakes.Poll((notice,), False)

    async def confirm(who: DomainUser, item: ApprovalReference):
        assert who == owner and item == notice
        log.append("confirm")

    async def query(who: DomainUser, command: WakeCommand) -> wakes.Request:
        assert who == owner
        log.append(command.action)
        return pending

    monkeypatch.setattr(approval_wakes, "poll", poll)
    monkeypatch.setattr(approval_wakes, "confirm", confirm)
    monkeypatch.setattr(wakes, "query", query)

    async def run():
        nonlocal now
        sent = Writer()
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel(
                    [reply(1, 51), {"id": 2, "result": {"turn": {"id": uid(71)}}}, stopped()], sent
                ),
                models,
                db,
                [owner],
                usage=usage_reader(allowed=False),
                daily_wake_limit=1,
            )
            assert await app.create(request=uid(31)) == thread
            ((_, challenge),) = db.verifications(thread)

            async def verified(who: DomainUser, current: str) -> str:
                assert who == owner and current == thread
                return challenge

            monkeypatch.setattr(contact, "verified", verified)
            if source == "interactive":
                assert (await app.turn(thread, "original", message_id="fixture"))[
                    "status"
                ] == "failed"
            elif source == "scheduled":
                with pytest.raises(BindingRefused):
                    await app.wake(thread)
            else:
                with pytest.raises(BindingRefused):
                    await app.approval_wake(thread)
            original = db.turns.latest(thread)
            assert original and original.intent.source == source
            assert original.eligible_at() == 101
        now = 130
        sent = Writer()
        seq: list[Message] = [
            reply(1, 51),
            {"id": 2, "result": {"data": [history(original.intent, "failed")]}},
            {"id": 3, "result": {"turn": {"id": uid(72)}}},
            end(51, 72),
        ]
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel(seq, sent), models, db, [owner], usage=usage_reader(), daily_wake_limit=1
            )
            stop = asyncio.Event()
            events: list[str] = []

            def report(target: str, status: str):
                assert target == thread
                events.append(status)
                stop.set()

            async with asyncio.timeout(3):
                await app.watch_wakes(stop, report)
            assert events == ["continued"]
            assert not await app.continue_once(thread, asyncio.Event())
            assert [entry["method"] for entry in sent.calls] == [
                "thread/resume",
                "thread/turns/list",
                "turn/start",
            ]
            request = mapping(sent.calls[-1]["params"])
            assert request["threadId"] == thread and request["input"] == [
                {"type": "text", "text": wakes.INSTRUCTION}
            ]
            assert (
                request["model"] == original.intent.choice.model
                and request["effort"] == original.intent.choice.effort
            )
            assert request["clientUserMessageId"] != original.intent.operation
            assert request["approvalsReviewer"] == "auto_review"
            final = db.turns.latest(thread)
            assert final and final.predecessor == uid(71) and final.state == "completed"
            if original.intent.binding and original.intent.request:
                assert not db.check_delivery(
                    thread, original.intent.binding, original.intent.request, now, 1
                )
                with pytest.raises(BindingRefused):
                    db.begin_delivery(thread, original.intent.binding, uid(97), now, 1)
        assert (
            log
            == {
                "approval": ["confirm", "confirm"],
                "scheduled": ["next", "claim", "next", "claim", "ack"],
                "interactive": [],
            }[source]
        )

    tmp_path.chmod(0o700)
    asyncio.run(run())


@pytest.mark.parametrize(
    "case",
    [
        "stop",
        "cancel",
        "binding",
        "withdraw",
        "depleted",
        "account",
        "human",
        "model",
        "history",
        "missing",
    ],
)
def test_supervisor_rechecks_before_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
):
    owner = user(1)
    thread = uid(51)
    now = 100
    monkeypatch.setattr(time, "time", lambda: now)

    async def run(db: Assignments):
        nonlocal now
        seed_request = uid(31)
        db.submit(seed_request, owner.identity, None)
        seed(db, seed_request, owner.identity, thread, models.default)
        sample = await usage_reader().read(thread, models.default)
        intent = Intent(thread, owner.identity, models.default, "interactive")
        assert db.reserve_turn(intent, sample=sample)
        db.accept_turn(intent, uid(71))
        db.finish_turn(intent, history(intent, "failed"))
        ((_, challenge),) = db.verifications(thread)
        stop = asyncio.Event()
        now = 130
        sent = Writer()
        seq = [reply(1, 51)]
        if case == "history":
            seq.append({"id": 2, "result": {"data": [history(intent, "failed", stock=uid(72))]}})
        reader = usage_reader(
            allowed=case != "depleted", account="another" if case == "account" else "synthetic"
        )
        app = Threads(channel(seq, sent), models, db, [owner], usage=reader)
        check = asyncio.Event()
        release = asyncio.Event()

        async def verified(who: DomainUser, current: str) -> str:
            check.set()
            await release.wait()
            return uid(99) if case == "binding" else challenge

        monkeypatch.setattr(contact, "verified", verified)
        if case == "missing":
            db.turns.stop(thread, uid(71))
            assert not await app.continue_once(thread, stop)
            return
        checking = asyncio.create_task(app.continue_once(thread, stop))
        await asyncio.wait_for(check.wait(), 2)
        if case == "stop":
            stop.set()
        if case == "cancel":
            view = conversations.Projection(Redactor([]))
            assert (
                await conversations.request(
                    app, view, "turn/interrupt", {"threadId": thread, "turnId": uid(71)}
                )
                == {}
            )
        if case == "withdraw":
            db.withdraw(seed_request, owner.identity)
        incoming: asyncio.Task[object] | None = None
        if case in ("human", "model"):
            incoming = asyncio.create_task(
                app.turn(thread, "newer")
                if case == "human"
                else app.settings(thread, effort="extended")
            )
            await asyncio.sleep(0)
        release.set()
        if case in ("binding", "account", "withdraw", "history"):
            with pytest.raises(BindingRefused):
                await checking
        else:
            assert not await checking
        if incoming:
            # This fixture has not resumed the user's own session.
            with pytest.raises(BindingRefused):
                await incoming
        assert all(item["method"] != "turn/start" for item in sent.calls)
        current = db.turns.latest(thread)
        assert current and current.intent == intent and current.stopped == (case == "cancel")
        expected = {
            "depleted": "await-ordinary-allowance",
            "account": "verify-account-and-bucket",
            "binding": "verify-login-and-contact",
            "history": "check-history-and-reservation",
            "cancel": "none",
            "stop": "await-recheck",
        }
        if case in expected:
            result = supervision_status(
                tmp_path,
                {owner.identity: owner.contact_binding},
                (json.dumps({"thread": thread, "identity": owner.identity}) + "\n").encode(),
            )
            assert result["action"] == expected[case]

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as store:
        asyncio.run(run(store))


@pytest.mark.parametrize(
    "case",
    [
        "ordinary",
        "grace",
        "interrupted",
        "lost",
        "racing-stop",
        "late-reply",
        "stalled",
        "storage",
    ],
)
def test_supervisor_planned_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
):
    async def run(db: Assignments):
        sent = Writer()
        reader = asyncio.StreamReader()

        def send(entry: Message):
            reader.feed_data(json.dumps(entry).encode() + b"\n")

        send(reply(1, 51))
        send({"id": 2, "result": {"turn": {"id": uid(71)}}})
        ready, stop, drained = asyncio.Event(), asyncio.Event(), asyncio.Event()
        transport = FixtureChannel(reader, cast(asyncio.StreamWriter, sent), lambda _: None)
        app = Threads(transport, models, db, [user(1)], usage=usage_reader())
        thread = await app.create(request=uid(31))
        task = asyncio.create_task(app.turn(thread, "work", on_started=lambda _: ready.set()))
        await ready.wait()
        monkeypatch.setattr(controller, "replacement_requested", lambda: case != "ordinary")
        if case == "storage":

            def unavailable(intent: Intent, stock: str) -> bool:
                raise sqlite3.OperationalError

            monkeypatch.setattr(db.turns, "request_replacement", unavailable)
        guard = asyncio.create_task(
            controller.replace_after_grace(
                transport,
                app,
                stop,
                drained,
                grace=2 if case == "grace" else 0.01,
                settle=0.1 if case == "stalled" else 2,
            )
        )
        stop.set()
        if case == "storage":
            with pytest.raises(sqlite3.OperationalError):
                await guard
            with pytest.raises(ProtocolError):
                await task
            assert len(sent.calls) == 2 and not transport.available()
            [pending] = db.turns.pending()
            assert pending.replacement is None and pending.eligible_at() is None
            return
        if case in ("ordinary", "grace"):
            await asyncio.sleep(0.03)
            send(end(51, 71))
        else:
            while len(sent.calls) < 3:
                await asyncio.sleep(0.001)
            assert sent.calls[-1]["method"] == "turn/interrupt"
            assert sent.calls[-1]["params"] == {"threadId": thread, "turnId": uid(71)}
            if case == "racing-stop":
                db.stop_turn(thread, uid(71))
            if case == "stalled":
                send({"id": 3, "result": {}})
                with pytest.raises(ProtocolError):
                    await task
                await guard
                assert not transport.available() and len(db.turns.pending()) == 1
                return
            if case == "late-reply":
                send(end(51, 71, "interrupted"))
            send({"id": 3, "result": {"unexpected": True} if case == "lost" else {}})
            if case != "late-reply":
                send(end(51, 71, "interrupted"))
        report = await task
        drained.set()
        await guard
        latest = db.turns.latest(thread)
        assert latest and latest.state == report["status"]
        if case in ("ordinary", "grace"):
            assert len(sent.calls) == 2 and latest.state == "completed" and not latest.replacement
        else:
            assert len(sent.calls) == 3 and latest.state == "interrupted"
            assert (latest.eligible_at() is not None) == (case in ("interrupted", "late-reply"))
            assert latest.stopped == (case == "racing-stop")
            assert latest.replacement == ("requested" if case == "lost" else "confirmed")

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:

        async def bounded():
            async with asyncio.timeout(5):
                await run(db)

        asyncio.run(bounded())


def test_supervisor_interrupt_during_active_turn(tmp_path: Path):
    async def run(db: Assignments):
        sent = Writer()
        reader = asyncio.StreamReader()

        def send(entry: Message):
            reader.feed_data(json.dumps(entry).encode() + b"\n")

        send(reply(1, 51))
        send({"id": 2, "result": {"turn": {"id": uid(71)}}})
        ready = asyncio.Event()
        app = Threads(
            FixtureChannel(reader, cast(asyncio.StreamWriter, sent), lambda _: None),
            models,
            db,
            [user(1)],
            usage=usage_reader(),
        )
        thread = await app.create(request=uid(31))
        task = asyncio.create_task(app.turn(thread, "work", on_started=lambda _: ready.set()))
        await asyncio.wait_for(ready.wait(), 2)
        with pytest.raises(BindingRefused):
            await app.interrupt(thread, uid(72))
        send({"id": 3, "result": {}})
        send(stopped())
        await asyncio.wait_for(app.interrupt(thread, uid(71)), 2)
        assert (await task)["status"] == "failed"
        assert sent.calls[-1]["method"] == "turn/interrupt"
        latest = db.turns.latest(thread)
        assert latest and latest.stopped and latest.eligible_at() is None

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


def test_supervisor_late_metadata_cannot_poison_a_peer(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("domain_agent_server.server.METADATA_TIMEOUT", 0.01)

    async def run():
        reader = asyncio.StreamReader()
        sent = Writer()
        transport = FixtureChannel(reader, cast(asyncio.StreamWriter, sent), lambda _: None)
        with pytest.raises(Refused):
            await transport.call("account/rateLimits/read", {})
        with pytest.raises(Refused):
            await transport.call("account/read", {})
        assert len(sent.calls) == 1
        for entry in (
            {"id": 1, "result": {"private": "unused"}},
            {"id": 2, "result": {"ready": True}},
            {"id": 3, "result": {"resumed": True}},
        ):
            reader.feed_data(json.dumps(entry).encode() + b"\n")
        assert await transport.call("thread/list", {}) == {"ready": True}
        assert await transport.call("account/read", {}) == {"resumed": True}
        assert transport.available()

    asyncio.run(run())


def test_supervisor_shutdown_after_expired_read(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("domain_agent_server.server.METADATA_TIMEOUT", 0.01)

    async def run():
        reader = asyncio.StreamReader()
        transport = FixtureChannel(reader, cast(asyncio.StreamWriter, Writer()), lambda _: None)
        with pytest.raises(Refused):
            await transport.call("account/read", {})
        await transport.close()
        reader.feed_eof()
        assert not await reader.read(1)
        assert not transport.available()

    asyncio.run(run())


@pytest.mark.parametrize(
    "case",
    ["expired", "wrong-key", "other-binding", "withdrawn-approval", "wrong-owner", "disabled"],
)
def test_supervisor_requires_current_owner_obligation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
):
    thread = uid(51)
    owner = replace(user(1), wake_binding=uid(11))
    notice = ApprovalReference("repository", uid(80), uid(81))
    now = 100
    monkeypatch.setattr(time, "time", lambda: now)

    async def run(store: Assignments):
        nonlocal now
        store.submit(uid(31), owner.identity, None)
        seed(store, uid(31), owner.identity, thread, models.default)
        ((_, challenge),) = store.verifications(thread)

        async def verified(who: DomainUser, current: str) -> str:
            return challenge

        async def query(who: DomainUser, command: WakeCommand) -> wakes.Request:
            if case == "expired":
                raise BindingRefused
            return wakes.Request(uid(98), 99, 190)

        async def poll(who: DomainUser) -> approval_wakes.Poll:
            return approval_wakes.Poll((), False)

        monkeypatch.setattr(contact, "verified", verified)
        monkeypatch.setattr(wakes, "query", query)
        monkeypatch.setattr(approval_wakes, "poll", poll)
        intent = (
            Intent(
                thread,
                owner.identity,
                models.default,
                "approval",
                uid(24) if case == "wrong-owner" else owner.contact_binding,
                notice.key,
            )
            if case in ("withdrawn-approval", "wrong-owner")
            else Intent(
                thread,
                owner.identity,
                models.default,
                "scheduled",
                uid(24) if case == "other-binding" else owner.wake_binding,
                uid(42),
            )
        )
        sample = await usage_reader().read(thread, models.default)
        store.reserve_turn(intent, sample=sample, now=now, limit=1)
        store.accept_turn(intent, uid(71))
        store.finish_turn(intent, history(intent, "failed"))
        now = 120
        sent = Writer()
        app = Threads(channel([reply(1, 51)], sent), models, store, [owner], usage=usage_reader())
        if case == "disabled":
            blocked = Threads(
                channel([], sent), models, store, [owner], usage=usage_reader(), daily_wake_limit=0
            )
            assert not await blocked.continue_once(thread, asyncio.Event())
            assert not sent.calls
            return
        with pytest.raises(BindingRefused):
            await app.continue_once(thread, asyncio.Event())
        assert [c["method"] for c in sent.calls] == ["thread/resume"]
        failed = store.turns.latest(thread)
        assert failed and failed.intent == intent and failed.state == "failed"

    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as store:
        asyncio.run(run(store))


@pytest.mark.parametrize(
    "case",
    [
        "matched",
        "new-binding",
        "offline",
        "other-contact",
        "no-contact",
        "expired",
        "retired-approval",
    ],
)
def test_supervisor_reconciles_only_known_obsolete_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, denied: set[str], case: str
):
    tmp_path.chmod(0o700)
    thread = uid(51)
    user1 = user(1)
    now = 100
    monkeypatch.setattr(time, "time", lambda: now)
    prior = ApprovalReference("repository", uid(80), uid(81))
    fresh = ApprovalReference("repository", uid(80), uid(82))
    scheduled = case != "retired-approval"
    intent = Intent(
        thread,
        user1.identity,
        models.default,
        "scheduled" if scheduled else "approval",
        uid(11) if scheduled else user1.contact_binding,
        uid(42) if scheduled else prior.key,
    )
    with closing(Assignments(tmp_path)) as db:
        db.submit(uid(31), user1.identity, None)
        seed(db, uid(31), user1.identity, thread, models.default)
        ((_, version),) = db.verifications(thread)
        assert db.reserve_turn(intent, now=now, limit=2, expires=200 if scheduled else None)
        db.accept_turn(intent, uid(71))
        db.finish_turn(intent, history(intent, "failed"))
        if not scheduled:
            db.stop_turn(thread, uid(71))
    now = 200 if case == "expired" else 110
    owner = replace(
        user1,
        wake_binding=uid(11)
        if case in ("matched", "expired")
        else uid(12)
        if case == "new-binding"
        else None,
    )

    async def verified(who: DomainUser, current: str) -> str:
        assert who == owner and current == thread
        if case == "no-contact":
            raise BindingRefused
        return uid(99) if case == "other-contact" else version

    async def poll(who: DomainUser):
        return approval_wakes.Poll((prior, fresh) if not scheduled else (fresh,), False)

    async def confirm(who: DomainUser, item: ApprovalReference):
        assert item == fresh

    monkeypatch.setattr(contact, "verified", verified)
    monkeypatch.setattr(approval_wakes, "poll", poll)
    monkeypatch.setattr(approval_wakes, "confirm", confirm)
    if case == "offline":
        denied.add(user1.identity)

    async def run(db: Assignments):
        sent = Writer()
        app = Threads(
            channel(
                [reply(1, 51), {"id": 2, "result": {"turn": {"id": uid(72)}}}, end(51, 72)], sent
            ),
            models,
            db,
            [owner],
        )
        if case in ("offline", "other-contact", "no-contact"):
            with pytest.raises(BindingRefused):
                await app.reconcile_delivery(thread)
        else:
            assert await app.reconcile_delivery(thread) == (case in ("expired", "new-binding"))
        if case in ("offline", "other-contact", "no-contact", "matched"):
            assert db.deliveries.find(thread) and not sent.calls
            return
        db.authorize_export(uid(31), thread, user1.identity)
        assert await app.approval_wake(thread) == (True, False)
        assert await app.approval_wake(thread) == (False, False)
        [turn] = [mapping(f["params"]) for f in sent.calls if f["method"] == "turn/start"]
        assert turn["input"] == [{"type": "text", "text": approval_wakes.prompt(fresh)}]
        assert not db.deliveries.find(thread)
        db.authorize_export(uid(31), thread, user1.identity)

    with closing(Assignments(tmp_path)) as db:
        asyncio.run(run(db))


@pytest.mark.parametrize(
    "case", ["two", "wrong-reply", "stop", "disconnect", "stale", "denied", "protected"]
)
def test_native_steer_only_the_current_turn(tmp_path: Path, case: str, denied: set[str]):
    from domain_agent_server import leased_ssh
    from domain_agent_server.login import Login

    async def run(db: Assignments, uploads: UploadStore):
        sent = Writer()
        reader = asyncio.StreamReader()

        def send(msg: Message):
            reader.feed_data(json.dumps(msg).encode() + b"\n")

        owner = replace(
            user(1),
            lease_resources=("repository",),
            ssh_lease=Login(
                "repository", "/opt/fixture/client.py", (("inspect", "Inspect fixture."),)
            ),
        )
        send(reply(1, 51))
        send({"id": 2, "result": {"turn": {"id": uid(71)}}})
        app = Threads(
            FixtureChannel(reader, cast(asyncio.StreamWriter, sent), lambda _: None),
            models,
            db,
            [owner],
            uploads=uploads,
            rules=Redactor([]),
        )
        thread = await app.create(request=uid(31))
        view = conversations.Projection(Redactor([]))
        ready = asyncio.Event()
        task = asyncio.create_task(
            app.turn(
                thread,
                "original",
                effort="extended",
                message_id="first",
                on_started=lambda _: ready.set(),
            )
        )
        await asyncio.wait_for(ready.wait(), 2)
        query: Message = {
            "threadId": thread,
            "expectedTurnId": uid(71),
            "input": [{"type": "text", "text": "steer", "text_elements": []}],
            "clientUserMessageId": "second",
        }

        async def steer(**extra: object) -> Message:
            return await conversations.request(app, view, "turn/steer", query | extra)

        invalid: list[Message] = [
            {"expectedTurnId": uid(72)},
            {"threadId": uid(52)},
            {"model": "other"},
            {"clientUserMessageId": "first"},
            {"environments": []},
            {"input": []},
            {"input": [{"type": "text", "text": ""}]},
        ]
        for change in invalid:
            with pytest.raises(BindingRefused):
                await steer(**change)
        assert len(sent.calls) == 2
        if case == "protected":
            send(
                resource_call(
                    11,
                    tool=leased_ssh.TOOL,
                    arguments={
                        "action": "submit",
                        "resource": "repository",
                        "operation": "inspect",
                        "id": uid(91),
                        "lease": uid(90),
                    },
                )
            )
            async with asyncio.timeout(2):
                while len(sent.calls) < 3:
                    await asyncio.sleep(0)
            assert db.command_pending(thread)
        if case == "stop":
            send({"id": 3, "result": {}})
            await app.interrupt(thread, uid(71))
        if case == "denied":
            denied.add(owner.identity)
        if case == "stale":
            send(end(51, 71))
            await task
        if case in ("stale", "denied", "stop"):
            with pytest.raises(BindingRefused):
                await steer()
            db.check_message(thread, "second")
        elif case == "disconnect":
            reader.feed_eof()
            with pytest.raises(ProtocolError):
                await steer()
            with pytest.raises(ProtocolError):
                await task
            [pending] = db.turns.pending()
            assert len(pending.steering) == 1 and not pending.steering[0].acknowledged
            return
        else:
            send({"id": 3, "result": {"turnId": uid(72 if case == "wrong-reply" else 71)}})
            if case == "wrong-reply":
                with pytest.raises(ProtocolError):
                    await steer()
                with pytest.raises(BindingRefused):
                    await steer(clientUserMessageId="later")
            else:
                assert await steer() == {"turnId": uid(71)}
                p = mapping(sent.calls[-1]["params"])
                assert sent.calls[-1]["method"] == "turn/steer"
                assert (
                    p.keys() == query.keys()
                    and p["threadId"] == thread
                    and p["expectedTurnId"] == uid(71)
                )
                assert p["clientUserMessageId"] != "second"
                assert p["input"] == [{"type": "text", "text": "steer"}]
                if case == "two":
                    send({"id": 4, "result": {"turnId": uid(71)}})
                    assert await steer(clientUserMessageId="third") == {"turnId": uid(71)}
            with pytest.raises(BindingRefused):
                await steer()
            assert not db.command_pending(thread)
        if case != "stale":
            send(end(51, 71))
            await task
        assert app.selected(thread).effort == "extended"
        with pytest.raises(BindingRefused):
            await steer(clientUserMessageId="after")
        if case == "protected":
            assert db.ssh_status(thread, owner.identity, uid(91)) == ("unavailable", None)

    tmp_path.chmod(0o700)
    with (
        closing(Assignments(tmp_path)) as db,
        closing(UploadStore(tmp_path, Redactor([]))) as uploads,
    ):
        asyncio.run(asyncio.wait_for(run(db, uploads), 6))


@pytest.mark.parametrize(
    "case", ["input", "foreign", "end-during-delivery", "stop-during-delivery"]
)
def test_steered_upload_lives_only_with_its_target_turn(
    tmp_path: Path, case: str, monkeypatch: pytest.MonkeyPatch
):
    from collections.abc import AsyncGenerator, Awaitable
    from contextlib import asynccontextmanager

    from domain_agent_server.attachments import AttachmentRefused, Batch

    terminal = asyncio.Event()

    class Observed(FixtureChannel):
        async def completed(
            self,
            thread: str,
            turn: str,
            *,
            timeout: float | None,
            on_item: Callable[[Message], None] | None = None,
            on_tool: Callable[[Message], Awaitable[Message]] | None = None,
        ) -> Message:
            result = await super().completed(
                thread, turn, timeout=timeout, on_item=on_item, on_tool=on_tool
            )
            terminal.set()
            return result

    path = "/tmp/codex-remote-attachments/draft/guest/1-example.bin"
    text = f"# Files mentioned by the user:\n## example: {path}\n## My request:\nsteering"
    active = asyncio.Event()
    release = asyncio.Event()
    cleaned = asyncio.Event()

    @asynccontextmanager
    async def stage(owner: DomainUser, batch: Batch) -> AsyncGenerator[str]:
        if not batch.bodies:
            yield batch.text
            return
        assert batch.bodies == (b"fixture",) and owner == user(1)
        active.set()
        await release.wait()
        try:
            yield batch.render(Path("/run/domain-inputs") / owner.identity / ("1" * 32))
        finally:
            cleaned.set()

    monkeypatch.setattr("domain_agent_server.threads.deliver", stage)

    async def exercise(db: Assignments, store: UploadStore):
        store.request("fs/createDirectory", {"path": str(Path(path).parent)})
        store.request("fs/writeFile", {"path": path, "dataBase64": "Zml4dHVyZQ=="})
        sent = Writer()
        reader = asyncio.StreamReader()

        def send(msg: Message):
            reader.feed_data(json.dumps(msg).encode() + b"\n")

        send(reply(1, 51))
        send({"id": 2, "result": {"turn": {"id": uid(71)}}})
        app = Threads(
            Observed(reader, cast(asyncio.StreamWriter, sent), lambda _: None),
            models,
            db,
            [user(1)],
            uploads=store,
            usage=usage_reader(),
        )
        thread = await app.create(request=uid(31))
        ready = asyncio.Event()
        task = asyncio.create_task(app.turn(thread, "original", on_started=lambda _: ready.set()))
        await ready.wait()
        if case == "foreign":
            store.claim(uid(52), text)
            with pytest.raises(AttachmentRefused):
                await app.steer(thread, uid(71), text)
            send(end(51, 71))
            await task
            assert not active.is_set() and len(sent.calls) == 2
            return
        steer = asyncio.create_task(app.steer(thread, uid(71), text, message_id="upload"))
        await active.wait()
        if case == "end-during-delivery":
            send(end(51, 71))
            await terminal.wait()
        if case == "stop-during-delivery":
            send({"id": 3, "result": {}})
            await app.interrupt(thread, uid(71))
        if case == "input":
            release.set()
            send({"id": 3, "result": {"turnId": uid(71)}})
            await steer
            assert not cleaned.is_set()
            assert path not in str(sent.calls[-1]) and "/run/domain-inputs/" in str(sent.calls[-1])
            with pytest.raises(AttachmentRefused):
                store.claim(uid(52), text)
        else:
            release.set()
            with pytest.raises(BindingRefused):
                await steer
            db.check_message(thread, "upload")
            assert not any(c.get("method") == "turn/steer" for c in sent.calls)
        if case != "end-during-delivery":
            send(stopped())
        await task
        assert cleaned.is_set()
        result = db.turns.latest(thread)
        assert result
        if case == "input":
            assert result.steering[0].inputs == input_keys((path,))
            assert result.eligible_at() is None
        else:
            assert not result.steering

    tmp_path.chmod(0o700)
    with (
        closing(Assignments(tmp_path)) as db,
        closing(UploadStore(tmp_path, Redactor([]))) as store,
    ):
        asyncio.run(asyncio.wait_for(exercise(db, store), 5))


@pytest.mark.parametrize(
    "case",
    [
        "follow",
        "page",
        "closed",
        "broken",
        "denied",
        "conflict",
        "late",
        "foreign",
        "idle",
        "no-client",
    ],
)
def test_active_reconnect(tmp_path: Path, denied: set[str], case: str):
    async def run(db: Assignments, uploads: UploadStore):
        sent = Writer()
        reader = asyncio.StreamReader()

        def send(msg: Message):
            reader.feed_data(json.dumps(msg).encode() + b"\n")

        send(reply(1, 51))
        send({"id": 2, "result": {"turn": {"id": uid(71)}}})
        app = Threads(
            FixtureChannel(reader, cast(asyncio.StreamWriter, sent), lambda _: None),
            models,
            db,
            [user(1)],
            uploads=uploads,
        )
        thread = await app.create(request=uid(31))
        client = Client({}, models, uploads, app)
        first = Session(client)
        other = Session(client)
        original: list[Message] = []
        observed: list[Message] = []
        started = asyncio.Event()

        def publish(line: str):
            value = decode(line)
            original.append(value)
            if value.get("method") == "turn/started":
                started.set()

        def follow(line: str):
            value = decode(line)
            if case == "broken" and "method" in value:
                raise BrokenPipeError
            if value.get("method") == "turn/completed":
                latest = db.turns.latest(thread)
                assert latest and latest.state == "completed"
            observed.append(value)

        init = encode(
            {
                "id": 1,
                "method": "initialize",
                "params": {"clientInfo": {"name": "test", "version": "1"}},
            }
        )
        await first.dispatch(init, publish)
        await other.dispatch(init, follow)
        base: Message = {"threadId": thread}

        async def start():
            if case == "no-client":
                await app.turn(
                    thread, "original", effort="extended", on_started=lambda _: started.set()
                )
            else:
                params = base | {
                    "input": [{"type": "text", "text": "original"}],
                    "effort": "extended",
                }
                await first.dispatch(
                    encode({"id": 2, "method": "turn/start", "params": params}), publish
                )

        task = asyncio.create_task(start())
        await started.wait()
        assert app.running(thread) == uid(71)
        active = synthetic_thread(52 if case == "foreign" else 51)
        if case != "idle":
            active["status"] = {"type": "active", "activeFlags": ["private"]}
        data: Message = {
            "id": uid(71),
            "status": "inProgress",
            "items": [{"type": "agentMessage", "id": "part", "text": "mask-this"}],
        }
        active["turns"] = [data] if case != "page" else []
        opts: Message = dict(base)
        if case == "denied":
            denied.add(uid(1))
        elif case == "conflict":
            opts["model"] = "future-model"
        elif case == "page":
            opts.update(
                {"excludeTurns": True, "initialTurnsPage": {"limit": 1, "itemsView": "full"}}
            )
        request = encode({"id": 3, "method": "thread/resume", "params": opts})
        waiting: asyncio.Task[None] | None = None
        if case not in ("denied", "conflict"):
            if case == "late":
                waiting = asyncio.create_task(other.dispatch(request, follow))
                while len(sent.calls) < 3:
                    await asyncio.sleep(0)
                send(end(51, 71))
                await task
            send({"id": 3, "result": {"thread": active}})
            if case == "page":
                send({"id": 4, "result": {"data": [data], "nextCursor": None}})
        if case == "late":
            assert waiting
            await waiting
        else:
            await other.dispatch(request, follow)
        refused = case in ("denied", "conflict", "late", "foreign", "idle")
        if refused:
            assert mapping(observed[-1]["error"])["message"] == "REQUEST_REFUSED"
        else:
            result = mapping(observed[-1]["result"])
            assert result["reasoningEffort"] == "extended" and result["model"] == "fixture-model"
            assert mapping(result["thread"])["status"] == {"type": "active", "activeFlags": []}
            if case == "page":
                assert mapping(result["initialTurnsPage"])["data"]
                assert mapping(sent.calls[-1]["params"]) == {
                    "threadId": thread,
                    "limit": 1,
                    "itemsView": "full",
                }
            if case == "closed":
                other.close()
            if case == "follow":
                for i, peer, target in ((4, other, follow), (5, first, publish)):
                    send({"id": i, "result": {"thread": active}})
                    await peer.dispatch(request, target)
        if case != "late":
            send(
                {
                    "method": "item/completed",
                    "params": {
                        "threadId": thread,
                        "turnId": uid(71),
                        "item": {"id": "safe", "type": "agentMessage", "text": "mask-this"},
                    },
                }
            )
            send(end(51, 71))
            await task
        assert app.running(thread) is None
        assert not any(c["method"] == "thread/resume" for c in sent.calls)
        assert sum(c["method"] == "turn/start" for c in sent.calls) == 1
        expected = ["item/completed", "turn/completed"]
        if case != "no-client":
            assert [o["method"] for o in original if "method" in o] == [
                "turn/started",
                *(expected[1:] if case == "late" else expected),
            ]
        assert [o["method"] for o in observed if "method" in o] == (
            [] if refused or case in ("broken", "closed") else expected
        )
        assert "mask-this" not in str(observed) and "private" not in str(observed)
        assert app.selected(thread) == Choice("fixture-model", "extended")

    tmp_path.chmod(0o700)
    with (
        closing(Assignments(tmp_path)) as db,
        closing(UploadStore(tmp_path, Redactor([b"mask-this"]))) as uploads,
    ):
        asyncio.run(asyncio.wait_for(run(db, uploads), 5))
