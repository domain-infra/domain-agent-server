"""Exercise one durable follow-up under a controlled clock and private stock replies."""

import asyncio
import json
import time
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest

from domain_agent_server.allowance import Sample, Usage
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import BindingRefused
from domain_agent_server.controller import delivery_review
from domain_agent_server.models import Choice
from domain_agent_server.server import Channel
from domain_agent_server.stock import Message, ProtocolError, mapping
from domain_agent_server.supervision import supervision_status
from domain_agent_server.turns import Intent, Receipt, Source
from tools.synthetic import seed

CHOICE = Choice("example", "high")
START = 1800000000
LATER = START + 5 * 86400


class Feed(Channel):
    """No credentials or account calls outside this simulation."""

    def __init__(self, thread: str):
        self.thread = thread
        self.user = "private-user"
        self.changed = False
        self.reads = 0
        self.main: Message = {"limitId": "codex", "primary": {"usedPercent": 81}}
        self.model: Message = {
            "limitId": "meter",
            "primary": {"usedPercent": 12},
            "secondary": {"usedPercent": 99},
        }
        self.buckets: Message = {"codex": self.main, "meter": self.model}
        self.result: Message = {
            "accountId": "private-account",
            "ordinaryUsageAllowed": True,
            "rateLimits": self.main,
            "rateLimitsByLimitId": self.buckets,
        }
        self.reader = Usage(self, {CHOICE.model: "meter"})

    async def call(self, method: str, params: Message) -> Message:
        if method == "account/read":
            assert params == {"refreshToken": False}
            return {
                "account": {"type": "chatgpt"},
                "userId": "another" if self.changed and self.reads else self.user,
            }
        assert method == "account/rateLimits/read"
        assert params == {
            "threadId": self.thread,
            "excludeResetCreditDetails": True,
            "supportsLunaReserve": False,
        }
        self.reads += 1
        return self.result

    def sample(self) -> Sample:
        sample = asyncio.run(self.reader.read(self.thread, CHOICE))
        assert sample is not None
        return sample


@pytest.mark.parametrize(
    "case",
    [
        "ready",
        "single",
        "no-scope",
        "no-map",
        "no-account",
        "no-user",
        "switch",
        "unknown",
        "numeric",
        "depleted",
        "credit",
        "upsell",
        "old",
        "model-missing",
        "model-wrong",
        "unmapped",
        "secondary",
        "primary",
        "model-spend",
        "main-spend",
        "model-reached",
        "missing-window",
        "zero-window",
        "string",
        "boolean",
        "negative",
        "missing-percent",
        "wrong-main",
        "conflict",
        "credit-only",
    ],
)
def test_current_ordinary_allowance(case: str, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(time, "time", lambda: START)
    feed = Feed(str(uuid4()))
    if case == "single":
        feed.reader = Usage(feed, {})
        del feed.buckets["meter"]
    if case == "no-scope":
        feed.result["accountId"] = None
    if case == "no-map":
        feed.result["rateLimitsByLimitId"] = None
    if case == "no-account":
        feed.result.pop("accountId")
    if case == "no-user":
        feed.user = ""
    if case == "switch":
        feed.changed = True
    if case == "unknown":
        feed.result.pop("ordinaryUsageAllowed")
    if case == "numeric":
        feed.result["ordinaryUsageAllowed"] = 1
    if case in ("depleted", "credit"):
        feed.result["ordinaryUsageAllowed"] = False
    if case == "credit":
        feed.result["rateLimitResetCredits"] = {"availableCount": 3}
    if case == "upsell":
        feed.result["rateLimitUpsell"] = {}
    if case == "old":
        mapping(feed.model["primary"])["resetsAt"] = START
    if case == "model-missing":
        del feed.buckets["meter"]
    if case == "model-wrong":
        feed.model["limitId"] = "other"
    if case == "unmapped":
        feed.reader = Usage(feed, {})
    if case == "secondary":
        feed.model["secondary"] = {"usedPercent": 100}
    if case == "primary":
        feed.main["primary"] = {"usedPercent": 100}
    if case == "model-spend":
        feed.model["spendControlReached"] = True
    if case == "main-spend":
        feed.main["spendControlReached"] = True
    if case == "model-reached":
        feed.model["rateLimitReachedType"] = "rate_limit_reached"
    if case == "missing-window":
        feed.main["primary"] = None
    if case == "zero-window":
        feed.main["primary"] = {"usedPercent": 102}
    if case == "string":
        feed.model["primary"] = {"usedPercent": "1"}
    if case == "boolean":
        feed.model["primary"] = {"usedPercent": True}
    if case == "negative":
        feed.model["primary"] = {"usedPercent": -1}
    if case == "missing-percent":
        feed.model["primary"] = {}
    if case == "wrong-main":
        feed.main["limitId"] = None
    if case == "conflict":
        feed.buckets["codex"] = {"limitId": "codex", "primary": {"usedPercent": 100}}
    if case == "credit-only":
        feed.main["primary"] = None
        feed.main["credits"] = {"unlimited": True}
    result = asyncio.run(feed.reader.read(feed.thread, CHOICE))
    assert bool(result and result.available) == (case in ("ready", "single"))
    assert "private" not in repr(result)


def history(intent: Intent, stock: str, reason: str) -> Message:
    return {
        "id": stock,
        "itemsView": "full",
        "items": [{"type": "userMessage", "clientId": intent.operation}],
        "status": "failed",
        "error": {"message": "private diagnostic", "codexErrorInfo": reason},
    }


def setup(
    db: Assignments,
    source: Source = "interactive",
    *,
    reason: str = "usageLimitExceeded",
    case: str = "",
    expires: int | None = None,
) -> tuple[Receipt, Message, Feed]:
    thread, owner, stock = (str(uuid4()) for _ in range(3))
    request = owner
    db.submit(request, owner, None)
    seed(db, request, owner, thread, CHOICE)
    intent = Intent(
        thread, owner, CHOICE, source, inputs=b"x" * 32 if case == "attachment" else b""
    )
    if source != "interactive":
        intent = replace(intent, binding=str(uuid4()), request=str(uuid4()))
        assert db.reserve_turn(intent, now=START, limit=1, expires=expires)
    else:
        db.reserve_turn(intent, message_id="original")
    feed = Feed(thread)
    feed.result["ordinaryUsageAllowed"] = False
    before = feed.sample()
    assert not before.available
    if case != "unmonitored":
        db.turns.monitor(intent, before)
    feed.result["ordinaryUsageAllowed"] = True
    db.accept_turn(intent, stock)
    if case == "effect":
        db.turns.effect(intent)
    if case == "unknown-ssh":
        db.reserve_ssh(thread, owner, str(uuid4()), str(uuid4()))
    if reason == "replacement":
        row: Message = {
            "id": stock,
            "itemsView": "full",
            "items": [{"type": "userMessage", "clientId": intent.operation}],
            "status": "interrupted",
        }
        if case != "operator":
            assert not db.turns.request_replacement(intent, str(uuid4()))
            assert db.turns.request_replacement(intent, stock)
            assert not db.turns.request_replacement(intent, stock)
            db.turns.acknowledge_replacement(intent, str(uuid4()))
            if case != "no-ack":
                db.turns.acknowledge_replacement(intent, stock)
    else:
        row = history(intent, stock, reason)
    db.finish_turn(intent, row)
    receipt = db.turns.latest(thread)
    assert receipt is not None
    return receipt, {"data": [row]}, feed


@pytest.mark.parametrize("source", ["interactive", "scheduled", "approval"])
def test_confirmed_replacement_keeps_one_obligation_across_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: Source
):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(time, "time", lambda: START)
    with closing(Assignments(tmp_path)) as db:
        receipt, page, feed = setup(db, source, reason="replacement")
        assert receipt.replacement == "confirmed" and receipt.eligible_at() == START + 1
        assert observe(tmp_path, receipt.intent)["action"] == "await-recheck"
        with pytest.raises(BindingRefused):
            db.reserve_continuation(receipt, page, feed.sample())
    monkeypatch.setattr(time, "time", lambda: LATER)
    with closing(Assignments(tmp_path)) as db:
        assert receipt == db.turns.latest(feed.thread)
        wrong: Message = {
            "data": [
                {
                    "id": receipt.stock,
                    "itemsView": "full",
                    "items": [{"type": "userMessage", "clientId": receipt.intent.operation}],
                    "status": "completed",
                }
            ]
        }
        with pytest.raises(BindingRefused):
            db.reserve_continuation(receipt, wrong, feed.sample())
        feed.result["ordinaryUsageAllowed"] = False
        with pytest.raises(BindingRefused):
            db.reserve_continuation(receipt, page, feed.sample())
        feed.result["ordinaryUsageAllowed"] = True
        child = db.reserve_continuation(receipt, page, feed.sample())
        assert (
            child.operation != receipt.intent.operation
            and replace(child, operation=receipt.intent.operation) == receipt.intent
        )
        [pending] = db.turns.pending()
        assert (
            pending.intent == child
            and pending.predecessor == receipt.stock
            and pending.replacement is None
        )
        if source != "interactive":
            claim = db.deliveries.find(feed.thread)
            assert (
                claim
                and claim.operation == child.operation
                and claim.request == receipt.intent.request
            )
        with pytest.raises(BindingRefused):
            db.reserve_continuation(receipt, page, feed.sample())


@pytest.mark.parametrize(
    "case",
    ["stop", "operator", "no-ack", "input", "effect", "unmonitored", "unknown-ssh", "model"],
)
def test_replacement_cannot_override_new_intent_or_uncertain_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(time, "time", lambda: START)
    with closing(Assignments(tmp_path)) as db:
        receipt, page, feed = setup(
            db, reason="replacement", case="attachment" if case == "input" else case
        )
        assert receipt.stock
        if case == "stop":
            db.stop_turn(feed.thread, receipt.stock)
        if case == "model":
            db.select_model(feed.thread, Choice("other", "high"))
            db.select_model(feed.thread, CHOICE)
    monkeypatch.setattr(time, "time", lambda: LATER)
    with closing(Assignments(tmp_path)) as db:
        current = db.turns.latest(feed.thread)
        assert current
        status = observe(tmp_path, current.intent)
        if case in ("stop", "model", "operator"):
            assert status["continuation"] == "stopped"
        else:
            assert status["continuation"] == "blocked"
        for prior in (receipt, current):
            with pytest.raises(BindingRefused):
                db.reserve_continuation(prior, page, feed.sample())


@pytest.mark.parametrize("source", ["interactive", "scheduled", "approval"])
def test_resume_once_after_five_days_and_lost_followup_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: Source
):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(time, "time", lambda: START)
    with closing(Assignments(tmp_path)) as db:
        failed, page, feed = setup(db, source)
        stale = feed.sample()
    monkeypatch.setattr(time, "time", lambda: LATER)
    with closing(Assignments(tmp_path)) as db:
        with pytest.raises(BindingRefused):
            db.reserve_continuation(failed, page, stale)
        ready = feed.sample()
        child = db.reserve_continuation(failed, page, ready)
        assert (
            child.operation != failed.intent.operation
            and replace(child, operation=failed.intent.operation) == failed.intent
        )
    with closing(Assignments(tmp_path)) as db:
        with pytest.raises(BindingRefused):
            db.reserve_continuation(failed, page, ready)
        [pending] = db.turns.pending()
        assert (
            pending.predecessor == failed.stock and pending.message_digest == failed.message_digest
        )
        assert pending.scope == failed.scope and pending.intent == child
        with pytest.raises(BindingRefused):
            pending.correlated(page)
        recovered = pending.correlated(
            {
                "data": [
                    {
                        "id": str(uuid4()),
                        "status": "completed",
                        "itemsView": "full",
                        "items": [{"type": "userMessage", "clientId": child.operation}],
                    }
                ]
            }
        )
        db.finish_turn(child, recovered, recovered=True)
        assert not db.turns.pending()
        if child.binding and child.request:
            assert not db.check_delivery(child.thread, child.binding, child.request, LATER, 1)
        else:
            with pytest.raises(BindingRefused):
                db.check_message(child.thread, "original")
        with pytest.raises(BindingRefused):
            db.reserve_continuation(failed, page, ready)
    raw = (tmp_path / "assignments.sqlite3").read_bytes()
    assert not any(
        secret in raw for secret in [b"private-account", b"private-user", b"private diagnostic"]
    )


@pytest.mark.parametrize(
    "case",
    [
        "future",
        "stale",
        "before",
        "expired",
        "other-user",
        "other-account",
        "other-meter",
        "other-thread",
        "other-choice",
        "unknown-ssh",
        "attachment",
        "effect",
        "unmonitored",
        "already-paid",
        "explicit-stop",
        "later-message",
        "withdrawn",
        "changed",
        "changed-back",
        "foreign",
        "unavailable",
        "missing",
        "another-cause",
        "unconfirmed-wake",
    ],
)
def test_stale_or_uncertain_followup_stays_blocked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(time, "time", lambda: START)
    with closing(Assignments(tmp_path)) as db:
        failed, page, feed = setup(db, case=case)
        thread = failed.intent.thread
        if case == "withdrawn":
            db.withdraw(failed.intent.identity, failed.intent.identity)
        if case == "later-message":
            db.reserve_turn(replace(failed.intent, operation=str(uuid4())))
        if case == "explicit-stop":
            db.turns.stop(thread, str(failed.stock))
        if case in ("changed", "changed-back"):
            db.select_model(thread, Choice("next", "high"))
        if case == "changed-back":
            db.select_model(thread, CHOICE)
        if case == "unconfirmed-wake":
            db.begin_delivery(thread, str(uuid4()), str(uuid4()), START, 2)
    monkeypatch.setattr(time, "time", lambda: LATER)
    if case == "other-user":
        feed.user = "other"
    if case == "other-account":
        feed.result["accountId"] = "other"
    if case == "other-meter":
        feed.reader = Usage(feed, {CHOICE.model: "codex"})
    if case == "unavailable":
        feed.result["ordinaryUsageAllowed"] = False
    if case == "already-paid":
        feed.result["rateLimitUpsell"] = {"offer": "synthetic"}
    proof = feed.sample()
    if case == "future":
        proof = replace(proof, sampled=LATER + 1)
    if case == "stale":
        proof = replace(proof, sampled=LATER - 16)
    if case == "expired":
        proof = replace(proof, expires=LATER)
    if case == "before":
        proof = replace(proof, sampled=START, expires=LATER + 2)
    if case == "other-thread":
        proof = replace(proof, thread=str(uuid4()))
    if case == "other-choice":
        proof = replace(proof, choice=Choice("example", "low"))
    if case == "foreign":
        page["data"] = [history(failed.intent, str(uuid4()), "usageLimitExceeded")]
    if case == "missing":
        page.clear()
    if case == "another-cause":
        page["data"] = [history(failed.intent, str(failed.stock), "sessionBudgetExceeded")]
    with closing(Assignments(tmp_path)) as db, pytest.raises(BindingRefused):
        db.reserve_continuation(failed, page, proof)


@pytest.mark.parametrize(
    "reason",
    [
        "sessionBudgetExceeded",
        "organizationSpendLimitExceeded",
        "apiKeySpendLimitExceeded",
        "policyCapacityUnavailable",
        "unauthorized",
        "other",
        "badRequest",
        "contextWindowExceeded",
        "cyberPolicy",
        "unknown",
    ],
)
def test_no_trial_for_permanent_or_unknown_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reason: str
):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(time, "time", lambda: START)
    with closing(Assignments(tmp_path)) as db:
        failed, _, _ = setup(db, reason=reason)
        assert failed.eligible_at() is None


@pytest.mark.parametrize(
    "reason", ["serverOverloaded", "flexUnavailable", "rateLimitExceeded", "internalServerError"]
)
def test_shared_trial_and_bounded_backoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reason: str
):
    tmp_path.chmod(0o700)
    now = START
    monkeypatch.setattr(time, "time", lambda: now)
    with closing(Assignments(tmp_path)) as db:
        current, page, feed = setup(db, reason=reason)
        peer, other, second = setup(db, reason=reason)
        for attempt in range(3):
            due = current.eligible_at()
            assert due is not None and now + 5 * (2**attempt) <= due <= now + 6 * (2**attempt)
            now = due - 1
            with pytest.raises(BindingRefused):
                db.reserve_continuation(current, page, feed.sample())
            now = due
            successor = db.reserve_continuation(current, page, feed.sample())
            stock = str(uuid4())
            db.accept_turn(successor, stock)
            now += 10
            with pytest.raises(BindingRefused):
                db.reserve_continuation(peer, other, second.sample())
            report = history(successor, stock, reason)
            db.finish_turn(successor, report)
            latest = db.turns.latest(successor.thread)
            assert latest
            current = latest
            page["data"] = [report]
        assert current.eligible_at() is None
        db.reserve_continuation(peer, other, second.sample())


def review_packet(intent: Intent, **extra: str) -> bytes:
    return (
        json.dumps(
            dict(
                thread=intent.thread,
                identity=intent.identity,
                binding=intent.binding,
                request=intent.request,
                **extra,
            )
        ).encode()
        + b"\n"
    )


@pytest.mark.parametrize("case", ["withdrawn", "superseded", "stop", "owner", "expired"])
@pytest.mark.parametrize("source", ["scheduled", "approval"])
def test_delivery_retirement_keeps_original_key_and_frees_independent_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str, source: Source
):
    tmp_path.chmod(0o700)
    now = START
    monkeypatch.setattr(time, "time", lambda: now)
    with closing(Assignments(tmp_path)) as db:
        failed, _, _ = setup(db, source, expires=START + 30 if source == "scheduled" else None)
        i = failed.intent
        assert i.binding and i.request and failed.stock
        claim = db.deliveries.find(i.thread)
        assert claim and claim.operation == i.operation and claim.terminal == "failed"
        with pytest.raises(BindingRefused):
            db.authorize_export(i.identity, i.thread, i.identity)
        assert not db.retire_delivery(claim)
        if case == "withdrawn":
            assert db.retire_delivery(claim, withdrawn=True) == (source == "scheduled")
        if case == "expired":
            now += 30
            assert db.retire_delivery(claim) == (source == "scheduled")
        if source == "approval" and case in ("expired", "withdrawn"):
            assert db.deliveries.find(i.thread) == claim
            return
        if case == "stop":
            db.stop_turn(i.thread, failed.stock)
        if case == "owner":
            ticket = str(uuid4())
            decision = review_packet(i, operation=i.operation, decision=ticket)
            assert delivery_review(db, review_packet(i), cancel=False) == {
                "status": "terminal",
                "operation": i.operation,
            }
            for _ in range(2):
                assert delivery_review(db, decision, cancel=True)["status"] == "owner"
            with pytest.raises(BindingRefused):
                delivery_review(
                    db, review_packet(i, operation=i.operation, decision=str(uuid4())), cancel=True
                )
        if case == "superseded":
            human = Intent(i.thread, i.identity, CHOICE, "interactive")
            assert db.reserve_turn(human)
            db.accept_turn(human, str(uuid4()))
            current = db.turns.latest(i.thread)
            assert current and current.stock
            db.finish_turn(human, {"status": "completed", "id": current.stock})
    with closing(Assignments(tmp_path)) as db:
        assert db.deliveries.find(i.thread) is None
        result = db.deliveries.find(i.thread, i.binding, i.request)
        assert result and result.disposition == case and result.operation == i.operation
        assert result.terminal == "failed"
        db.authorize_export(i.identity, i.thread, i.identity)
        with pytest.raises(BindingRefused):
            db.complete_delivery(i.thread, i.binding, i.request)
        with pytest.raises(BindingRefused):
            db.check_delivery(i.thread, i.binding, i.request, now, 10)
        other = Intent(
            i.thread,
            i.identity,
            CHOICE,
            "scheduled" if source == "approval" else "approval",
            str(uuid4()),
            str(uuid4()),
        )
        with pytest.raises(BindingRefused):
            db.reserve_turn(other, now=now, limit=1)
        assert db.reserve_turn(other, now=now, limit=2)
        stock = str(uuid4())
        db.accept_turn(other, stock)
        db.finish_turn(other, {"status": "completed", "id": stock})
        assert other.binding and other.request
        assert not db.check_delivery(i.thread, other.binding, other.request, now, 2)


@pytest.mark.parametrize("case", ["effect", "unknown-ssh", "attachment"])
def test_delivery_unknown_effect_survives_new_input(tmp_path: Path, case: str):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        failed, _, _ = setup(db, "scheduled", case=case)
        i = failed.intent
        assert failed.stock
        db.stop_turn(i.thread, failed.stock)
        claim = db.deliveries.find(i.thread)
        assert claim and not db.retire_delivery(claim, withdrawn=True)
        human = Intent(i.thread, i.identity, CHOICE, "interactive")
        assert db.reserve_turn(human)
        db.refuse_turn(human)
    with closing(Assignments(tmp_path)) as db:
        assert db.deliveries.find(i.thread) == claim
        report = observe(tmp_path, i)
        assert report["turn"] == "refused" and report["delivery"] == "effects"
        assert report["action"] in ("reconcile-command", "reconcile-delivery")
        assert delivery_review(db, review_packet(i), cancel=False)["status"] == "effects"
        with pytest.raises(BindingRefused):
            db.deliveries.cancel(claim, str(uuid4()))
        with pytest.raises(BindingRefused):
            db.authorize_export(i.identity, i.thread, i.identity)
        with pytest.raises(BindingRefused):
            db.check_delivery(i.thread, str(uuid4()), str(uuid4()), LATER, 48)


@pytest.mark.parametrize("field", ["identity", "thread", "binding", "request", "operation"])
def test_delivery_admin_rejects_other_scope(tmp_path: Path, field: str):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        failed, _, _ = setup(db, "approval")
        i = failed.intent
        data = json.loads(review_packet(i, operation=i.operation, decision=str(uuid4())))
        data[field] = str(uuid4())
        with pytest.raises(BindingRefused):
            delivery_review(db, json.dumps(data).encode() + b"\n", cancel=True)
        assert db.deliveries.find(i.thread)


def test_delivery_deadline_and_owner_record_follow_exact_successor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    tmp_path.chmod(0o700)
    now = START
    monkeypatch.setattr(time, "time", lambda: now)
    with closing(Assignments(tmp_path)) as db:
        failed, page, feed = setup(db, "scheduled", expires=START + 20)
        i = failed.intent
        claim = db.deliveries.find(i.thread)
        assert claim
        now += 3
        for changed in (None, START + 19, START + 21):
            with pytest.raises(BindingRefused):
                db.reserve_continuation(failed, page, feed.sample(), expires=changed)
            assert db.turns.latest(i.thread) == failed
        child = db.reserve_continuation(failed, page, feed.sample(), expires=START + 20)
        assert delivery_review(db, review_packet(child), cancel=False) == {
            "status": "unconfirmed",
            "operation": child.operation,
        }
        with pytest.raises(BindingRefused):
            db.deliveries.cancel(claim, str(uuid4()))
        db.accept_turn(child, str(uuid4()))
        now += 40
        fresh = db.deliveries.find(i.thread)
        assert fresh and not db.retire_delivery(fresh)
        with pytest.raises(BindingRefused):
            db.deliveries.cancel(fresh, str(uuid4()))
        current = db.turns.latest(i.thread)
        assert current and current.stock
        db.stop_turn(i.thread, current.stock)
        db.finish_turn(child, {"status": "interrupted", "id": current.stock})
        settled = db.deliveries.find(i.thread, i.binding, i.request)
        assert settled and settled.disposition == "stop" and settled.operation == child.operation


def status_packet(i: Intent) -> bytes:
    return (json.dumps({"identity": i.identity, "thread": i.thread}) + "\n").encode()


def observe(path: Path, i: Intent) -> Message:
    return supervision_status(path, {i.identity: "10000000" + i.identity[8:]}, status_packet(i))


@pytest.mark.parametrize(
    ("reason", "case", "failure", "action"),
    [
        ("other", "", "TURN_FAILED", "review-terminal-failure"),
        ("cyberPolicy", "", "POLICY_REFUSED", "review-terminal-failure"),
        ("private provider text", "", "TURN_FAILED", "review-terminal-failure"),
        ("apiKeySpendLimitExceeded", "", "SPEND_LIMIT_EXCEEDED", "review-terminal-failure"),
        ("serverOverloaded", "", "CAPACITY_UNAVAILABLE", "await-recheck"),
        ("usageLimitExceeded", "effect", "USAGE_LIMIT_EXCEEDED", "reconcile-effects-and-inputs"),
        (
            "usageLimitExceeded",
            "attachment",
            "USAGE_LIMIT_EXCEEDED",
            "reconcile-effects-and-inputs",
        ),
        ("usageLimitExceeded", "unmonitored", "USAGE_LIMIT_EXCEEDED", "review-unmonitored-turn"),
        ("usageLimitExceeded", "unknown-ssh", "USAGE_LIMIT_EXCEEDED", "reconcile-command"),
    ],
)
def test_owner_snapshot(tmp_path: Path, reason: str, case: str, failure: str, action: str):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        receipt, _, _ = setup(db, reason=reason, case=case)
        before = (tmp_path / "assignments.sqlite3").read_bytes()
        assert observe(tmp_path, receipt.intent) == {
            "turn": "failed",
            "failure": failure,
            "continuation": "pending" if action == "await-recheck" else "blocked",
            "action": action,
            "delivery": "none",
            "unconfirmedCommand": case == "unknown-ssh",
        }
        assert (tmp_path / "assignments.sqlite3").read_bytes() == before


def test_owner_snapshot_refuses_bad_scope(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        one, _, _ = setup(db)
        two, _, _ = setup(db)
        i = one.intent
        bindings = {x.identity: "10000000" + x.identity[8:] for x in (i, two.intent)}
        data = status_packet(i)
        for packet in (
            status_packet(replace(i, identity=two.intent.identity)),
            status_packet(replace(i, thread=str(uuid4()))),
            data + data,
            data[:-1],
            b" " * 512 + data,
            data.replace(b"{", b'{"identity":"private",'),
            data.replace(b"{", b'{"extra":"private",'),
        ):
            with pytest.raises((BindingRefused, ProtocolError)):
                supervision_status(tmp_path, bindings, packet)
        for changed in ({}, {i.identity: str(uuid4())}):
            with pytest.raises(BindingRefused):
                supervision_status(tmp_path, changed, data)
        db.withdraw(i.identity, i.identity)
        with pytest.raises(BindingRefused):
            supervision_status(tmp_path, bindings, data)


def test_last_check_survives_restart_without_following_successor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(time, "time", lambda: START)
    with closing(Assignments(tmp_path)) as db:
        failed, page, feed = setup(db, "scheduled")
        db.turns.observe(failed, "allowance")
        assert observe(tmp_path, failed.intent)["action"] == "await-ordinary-allowance"
        db.turns.observe(failed, "meter")
    monkeypatch.setattr(time, "time", lambda: LATER)
    with closing(Assignments(tmp_path)) as db:
        current = observe(tmp_path, failed.intent)
        assert current["action"] == "verify-usage-evidence" and current["delivery"] == "terminal"
        child = db.reserve_continuation(failed, page, feed.sample())
        db.turns.observe(failed, "scope")
        assert observe(tmp_path, child)["action"] == "await-result"
        stock = str(uuid4())
        db.accept_turn(child, stock)
        [pending] = db.turns.pending()
        db.turns.observe(pending, "receipt")
        assert observe(tmp_path, child)["action"] == "reconcile-stock"
        db.finish_turn(child, {"id": stock, "status": "completed"})
        db.turns.observe(pending, "receipt")
        assert observe(tmp_path, child) == {
            "turn": "completed",
            "continuation": "none",
            "action": "none",
            "failure": None,
            "unconfirmedCommand": False,
            "delivery": "none",
        }


def test_confirmed_failure_supersedes_incomplete_receipt(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        previous, _, feed = setup(db)
        i = replace(previous.intent, operation=str(uuid4()))
        db.reserve_turn(i, sample=feed.sample())
        stock = str(uuid4())
        db.accept_turn(i, stock)
        [pending] = db.turns.pending()
        db.turns.observe(pending, "receipt")
        assert observe(tmp_path, i)["action"] == "reconcile-stock"
        db.finish_turn(i, history(i, stock, "usageLimitExceeded"))
        assert observe(tmp_path, i)["action"] == "await-recheck"


@pytest.mark.parametrize("source", ["approval", "scheduled"])
def test_unconfirmed_command_blocks_only_new_automation_for_its_thread(
    tmp_path: Path, source: Source
):
    tmp_path.chmod(0o700)
    request, lease, binding, old, key = (str(uuid4()) for _ in range(5))
    with closing(Assignments(tmp_path)) as db:
        first, _, _ = setup(db, source)
        i = first.intent
        peer, _, _ = setup(db)
        assert first.stock and i.binding and i.request
        db.stop_turn(i.thread, first.stock)
        # A known prior completion can be acknowledged without a new dispatch.
        assert db.begin_delivery(i.thread, binding, old, LATER, 4)
        db.complete_delivery(i.thread, binding, old)
        db.reserve_ssh(i.thread, i.identity, request, lease)
        manual = Intent(i.thread, i.identity, CHOICE, "interactive")
        assert db.reserve_turn(manual, message_id="inspect")
        stock = str(uuid4())
        db.accept_turn(manual, stock)
        db.finish_turn(manual, {"id": stock, "status": "completed"})
    with closing(Assignments(tmp_path)) as db:
        assert observe(tmp_path, i)["action"] == "reconcile-command"
        assert db.command_pending(i.thread) and not db.command_pending(peer.intent.thread)
        assert not db.begin_delivery(i.thread, binding, old, LATER, 4)
        assert db.check_delivery(peer.intent.thread, str(uuid4()), key, LATER, 4)
        automatic = replace(i, binding=binding, request=key, operation=str(uuid4()))
        with pytest.raises(BindingRefused):
            db.check_delivery(i.thread, binding, key, LATER, 4)
        with pytest.raises(BindingRefused):
            db.reserve_turn(automatic, now=LATER, limit=4)
        assert db.ssh_status(i.thread, i.identity, request) == ("unconfirmed", None)
        assert db.deliveries.find(i.thread) is None
        with pytest.raises(BindingRefused):
            db.reserve_ssh(i.thread, i.identity, str(uuid4()), lease)
        db.finish_ssh(i.thread, i.identity, request, "completed", True)
        assert observe(tmp_path, i)["action"] == "none"
        assert db.reserve_turn(automatic, now=LATER, limit=4)


@pytest.mark.parametrize(
    "case",
    [
        "exact",
        "lost",
        "missing",
        "duplicate",
        "reordered",
        "extra",
        "other",
        "input",
        "stopped",
        "effect",
    ],
)
def test_steered_history_must_match_every_admitted_input_after_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(time, "time", lambda: START)
    thread, owner, stock = (str(uuid4()) for _ in range(3))
    feed = Feed(thread)
    intent = Intent(thread, owner, CHOICE, "interactive")
    with closing(Assignments(tmp_path)) as db:
        db.submit(owner, owner, None)
        seed(db, owner, owner, thread, CHOICE)
        db.reserve_turn(intent, message_id="original", sample=feed.sample())
        db.accept_turn(intent, stock)
        with pytest.raises(BindingRefused):
            db.reserve_steer(intent, str(uuid4()), "steer", b"")
        first = db.reserve_steer(intent, stock, "steer", b"")
        with pytest.raises(BindingRefused):
            db.reserve_steer(intent, stock, "second", b"")
        db.turns.acknowledge_steer(thread, first)
        with pytest.raises(BindingRefused):
            db.reserve_steer(intent, stock, "steer", b"")
        last = db.reserve_steer(intent, stock, "second", b"x" * 32 if case == "input" else b"")
        if case != "lost":
            db.turns.acknowledge_steer(thread, last)
        if case == "effect":
            db.turns.effect(intent)
        if case == "stopped":
            db.stop_turn(thread, stock)
    ids = [intent.operation, first, last]
    if case == "missing":
        ids.pop()
    if case == "duplicate":
        ids[-1] = first
    if case == "reordered":
        ids.reverse()
    if case == "extra":
        ids.append(str(uuid4()))
    if case == "other":
        ids[-1] = str(uuid4())
    report = history(intent, stock, "usageLimitExceeded")
    report["items"] = [{"type": "userMessage", "clientId": key} for key in ids]
    page: Message = {"data": [report]}
    with closing(Assignments(tmp_path)) as db:
        [pending] = db.turns.pending()
        assert pending.steering[-1].acknowledged == (case != "lost")
        if case in ("exact", "lost", "stopped"):
            db.finish_turn(intent, pending.correlated(page))
        else:
            with pytest.raises(BindingRefused):
                pending.correlated(page)
            db.finish_turn(intent, report)
    monkeypatch.setattr(time, "time", lambda: LATER)
    with closing(Assignments(tmp_path)) as db:
        result = db.turns.latest(thread)
        assert result and len(result.steering) == 2
        if case in ("exact", "lost"):
            child = db.reserve_continuation(result, page, feed.sample())
            assert child.operation not in ids and child.choice == CHOICE
            [fresh] = db.turns.pending()
            assert not fresh.steering
        else:
            with pytest.raises(BindingRefused):
                db.reserve_continuation(result, page, feed.sample())
            assert db.turns.latest(thread) == result
        for key in ("original", "steer", "second"):
            with pytest.raises(BindingRefused):
                db.check_message(thread, key)
