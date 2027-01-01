"""Independent command decisions, owner state, bounded replies and restart safety."""

import asyncio
import json
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import cast
from uuid import uuid4

import pytest

from domain_agent_server import leased_ssh, leases, operations, review
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import BindingRefused, DomainUser
from domain_agent_server.lease_command import LeaseCommand
from domain_agent_server.login import Action, Login
from domain_agent_server.models import Choice
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Channel, Refused
from domain_agent_server.stock import Message, ProtocolError, mapping
from tools.synthetic import seed

LOGIN = Login("repository", "/opt/fixture/client.py", (("inspect", "Read the test policy."),))
OWNER = DomainUser(
    str(uuid4()),
    "example",
    "fixture",
    22,
    Path("/keys"),
    Path("/opt/stock"),
    lease_resources=("repository",),
    ssh_lease=LOGIN,
    contact_binding="10000000-0000-4000-8000-000000000005",
)
KEY, LEASE, THREAD, ASSIGN = (str(uuid4()) for _ in range(4))
ARGS: Message = {
    "action": "submit",
    "id": KEY,
    "lease": LEASE,
    "operation": "inspect",
    "resource": "repository",
}
TOOL: Message = {"tool": leased_ssh.TOOL, "arguments": ARGS}
STATUS: Message = {"tool": leased_ssh.TOOL, "arguments": {"action": "status", "id": KEY}}
RULES = Redactor([b"private"])
ALLOW: Message = {
    "riskLevel": "low",
    "userAuthorization": "high",
    "outcome": "allow",
    "rationale": "private",
}
CHOICE = Choice("synthetic", "high")


def setup(db: Assignments) -> operations.Proposal:
    db.submit(ASSIGN, OWNER.identity, None)
    seed(db, ASSIGN, OWNER.identity, THREAD, CHOICE)
    return operations.Proposal(db, OWNER, THREAD, RULES)


@pytest.mark.parametrize(
    "change",
    [
        {"riskLevel": "unknown"},
        {"userAuthorization": None},
        {"riskLevel": True},
        {"outcome": True},
        {"outcome": "yes"},
        {"outcome": None},
        {"reason": "injected"},
        {"rationale": ""},
        {"rationale": None},
    ],
)
def test_exact_verdict(change: Message):
    with pytest.raises(ProtocolError):
        review.approved({"callId": KEY, "assessment": {**ALLOW, **change}}, KEY)


@pytest.mark.parametrize(
    "change",
    [
        {"callId": LEASE},
        {"assessment": None},
        {"usedRootEvidence": True},
        {"usedRootEvidence": 0},
        {"other": True},
    ],
)
def test_exact_review_response(change: Message):
    with pytest.raises(ProtocolError):
        review.approved({"callId": KEY, "assessment": ALLOW, **change}, KEY)


@pytest.mark.parametrize(
    "change",
    [
        {"resource": "other"},
        {"lease": "bad"},
        {"operation": "other"},
        {"operation": "inspect\n"},
        {"operation": "inspect;false"},
        {"args": []},
        {"client": LOGIN.client},
        {"key": KEY},
        {"id": True},
        {"action": "status"},
        {"command": "inspect"},
        {"destination": "other"},
    ],
)
def test_no_unapproved_terms(tmp_path: Path, change: Message):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        job = setup(db)
        assert job.answer({**TOOL, "arguments": {**ARGS, **change}})["success"] is False
        assert replace(job, user=replace(OWNER, ssh_lease=None)).answer(TOOL)["success"] is False
        assert job.answer(STATUS)["success"] is False
        assert job.answer(TOOL)["success"] is True
        assert job.answer({**TOOL, "arguments": {**ARGS, "id": str(uuid4())}})["success"] is False
        assert "pending" in str(job.answer(STATUS))


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        ("allow", "completed"),
        ("deny", "denied"),
        ("foreign", "review_failed"),
        ("refused", "review_failed"),
        ("bad", "review_failed"),
        ("timeout", "review_failed"),
        ("expired", "unavailable"),
        ("revoked", "unavailable"),
        ("offline", "unavailable"),
        ("lost", "unconfirmed"),
        ("bad_result", "unconfirmed"),
        ("redacted", "review_failed"),
    ],
)
def test_exactly_one_scoped_action(
    tmp_path: Path, mode: str, expected: str, monkeypatch: pytest.MonkeyPatch
):
    calls: list[str] = []

    class Control:
        async def call(self, method: str, params: Message) -> Message:
            calls.append("review")
            assert method == "thread/guardianReview" and params["threadId"] == THREAD
            tool = mapping(params["toolCall"])
            request = mapping(json.loads(str(tool["arguments"])))
            assert request["cmd"] == Action(LEASE, "inspect").command(LOGIN)
            assert "Read the test policy" in str(request["justification"])
            if mode == "refused":
                raise Refused(-32603, False)
            if mode == "timeout":
                raise TimeoutError
            return {
                "callId": KEY if mode == "foreign" else tool["call_id"],
                "assessment": {}
                if mode == "bad"
                else {**ALLOW, "outcome": "deny" if mode == "deny" else "allow"},
            }

    async def status(user: DomainUser, op: LeaseCommand) -> Message:
        calls.append("status")
        assert user == OWNER and op == LeaseCommand("status", "repository", LEASE)
        if mode == "offline":
            raise BindingRefused
        return {"state": mode if mode in ("expired", "revoked") else "active"}

    async def exchange(self: DomainUser, operation: Action) -> Message:
        calls.append("execute")
        assert self == OWNER and operation == Action(LEASE, "inspect")
        if mode == "lost":
            raise TimeoutError
        return {
            "version": 1,
            "operation": "inspect",
            "result": 1 if mode == "bad_result" else False,
        }

    monkeypatch.setattr(leases, "query", status)
    monkeypatch.setattr(DomainUser, "exchange", exchange)
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        job = setup(db)
        if mode == "redacted":
            job.rules = Redactor([b"test policy"])
        assert job.answer(TOOL)["success"] is True
        assert not calls
        control = cast(Channel, Control())
        asyncio.run(job.finish(control))
        asyncio.run(job.finish(control))
        assert db.ssh_status(THREAD, OWNER.identity, KEY) == (
            expected,
            False if mode == "allow" else None,
        )
        expected_calls = [] if mode == "redacted" else ["review"]
        if expected in ("completed", "unconfirmed", "unavailable"):
            expected_calls.append("status")
        if expected in ("completed", "unconfirmed"):
            expected_calls.append("execute")
        assert calls == expected_calls
    with closing(Assignments(tmp_path)) as db:
        resumed = operations.Proposal(db, OWNER, THREAD, RULES)
        assert expected in str(resumed.answer(STATUS))
        assert "private" not in str(resumed.answer(STATUS))
        assert resumed.answer(TOOL)["success"] is False
        if expected == "unconfirmed":
            assert (
                resumed.answer({**TOOL, "arguments": {**ARGS, "id": str(uuid4())}})["success"]
                is False
            )
        db.withdraw(ASSIGN, OWNER.identity)
        assert resumed.answer(STATUS)["success"] is False
    content = (tmp_path / "assignments.sqlite3").read_bytes()
    assert (
        b"private" not in content and b"test policy" not in content and b"client.py" not in content
    )


def test_lost_turn_and_changed_identity(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        job = setup(db)
        assert job.answer(TOOL)["success"] is True
    with closing(Assignments(tmp_path)) as db:
        job = operations.Proposal(db, OWNER, THREAD, RULES)
        assert "unconfirmed" in str(job.answer(STATUS))
        assert job.answer(TOOL)["success"] is False
        other = replace(job, user=replace(OWNER, identity=str(uuid4())))
        assert other.answer(STATUS)["success"] is False
        assert other.answer(TOOL)["success"] is False
        assert replace(job, rules=Redactor([b"unconfirmed"])).answer(STATUS)["success"] is False
