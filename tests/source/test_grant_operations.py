"""Approved grant use on the originating stock thread with no standing authority."""

import asyncio
import json
import time
from contextlib import closing
from pathlib import Path
from typing import cast
from uuid import uuid4

import pytest

from domain_agent_server import grant_operations, operations
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import (
    AccessCommand,
    BindingRefused,
    DomainUser,
    GrantOperation,
    OwnerRefused,
)
from domain_agent_server.models import Choice
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Channel
from domain_agent_server.stock import Message, mapping
from tools.synthetic import seed

USER = DomainUser(
    str(uuid4()),
    "fixture",
    "test",
    22,
    Path("/keys"),
    Path("/opt/stock"),
    contact_binding=str(uuid4()),
)
THREAD, ASSIGN, KEY, REQUEST, LEASE, OWNER, REVISION = (str(uuid4()) for _ in range(7))
GENERATION = str(uuid4())
ARGS: Message = {
    "action": "submit",
    "id": KEY,
    "resource": "workspace",
    "target": "dev",
    "owner": OWNER,
    "generation": GENERATION,
    "request": REQUEST,
    "lease": LEASE,
    "revision": REVISION,
    "operation": "checkout",
}
RESULT: Message = {
    "operation": "lease",
    "revision": REVISION,
    "consumer": USER.identity,
    "state": "active",
    "reference": LEASE,
    "deadline": int(time.time()) + 600,
    "use": "lease",
}
STATUS: Message = {
    "identity": USER.identity,
    "version": 1,
    "action": "status",
    "target": "dev",
    "owner": OWNER,
    "generation": GENERATION,
    "resource": "workspace",
    "id": REQUEST,
    "result": RESULT,
}
RULES = Redactor([b"never-emit"])


def tool(args: Message) -> Message:
    return {"tool": grant_operations.TOOL, "arguments": args}


@pytest.mark.parametrize(
    "change",
    [
        {"operation": "bad name"},
        {"operation": "more;commands"},
        {"operation": None},
        {"login": "other"},
        {"owner": 123},
        {"generation": "invalid"},
        {"revision": "now"},
        {"lease": ""},
        {"resource": "other/dir"},
        {"target": "--option"},
        {"action": "release"},
        {"action": "approve"},
        {"shell": "anything"},
    ],
)
def test_only_a_fixed_operation(change: Message):
    with pytest.raises(BindingRefused):
        GrantOperation.parse({**ARGS, **change})


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("allow", "completed"),
        ("release", "completed"),
        ("deny", "denied"),
        ("redacted", "review_failed"),
        ("unrelated", "review_failed"),
        ("owner", "unavailable"),
        ("generation", "unavailable"),
        ("resource", "unavailable"),
        ("revision", "unavailable"),
        ("identity", "unavailable"),
        ("consumer", "unavailable"),
        ("service", "unavailable"),
        ("operation", "unavailable"),
        ("reference", "unavailable"),
        ("use", "unavailable"),
        ("expired", "unavailable"),
        ("revoked", "unavailable"),
        ("offline", "unavailable"),
        ("refused", "unavailable"),
        ("loss", "unconfirmed"),
        ("malformed", "unconfirmed"),
    ],
)
def test_review_recheck_dispatch_and_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str, expected: str
):
    args = ARGS.copy()
    if case == "release":
        args["action"] = "release"
        del args["operation"]
    calls: list[str] = []
    action = GrantOperation.parse(args)
    command = (
        f"/usr/local/bin/domain --require-version 1 lease release --resource workspace --id {LEASE}"
        if case == "release"
        else f"/usr/local/bin/domain --require-version 1 admin run --resource workspace --id {LEASE} --operation checkout"
    )
    assert action.command() == command

    class Control:
        async def call(self, method: str, params: Message) -> Message:
            calls.append("review")
            assert method == "thread/guardianReview" and params["threadId"] == THREAD
            proposal = mapping(params["toolCall"])
            data = mapping(json.loads(str(proposal["arguments"])))
            assert data["cmd"] == command
            assert all(part in str(data["justification"]) for part in (OWNER, REVISION, REQUEST))
            return {
                "callId": REQUEST if case == "unrelated" else proposal["call_id"],
                "assessment": {
                    "riskLevel": "low",
                    "userAuthorization": "high",
                    "outcome": "deny" if case == "deny" else "allow",
                    "rationale": "fixture",
                },
            }

    async def exchange(user: DomainUser, op: AccessCommand | GrantOperation) -> Message:
        assert user == USER
        if isinstance(op, AccessCommand):
            calls.append("status")
            assert op.args == {
                "action": "status",
                "id": REQUEST,
                "target": "dev",
                "owner": OWNER,
                "generation": GENERATION,
            }
            if case == "offline":
                raise TimeoutError
            if case in ("identity", "resource", "owner", "generation"):
                return {**STATUS, case: str(uuid4())}
            if case in ("consumer", "reference", "revision", "operation", "use"):
                return {**STATUS, "result": {**RESULT, case: str(uuid4())}}
            if case == "service":
                return {
                    **STATUS,
                    "result": {
                        **RESULT,
                        "operation": "allocate",
                        "use": "service",
                        "consumer": str(uuid4()),
                        "deadline": None,
                    },
                }
            if case == "expired":
                return {**STATUS, "result": {**RESULT, "deadline": 1}}
            if case == "revoked":
                return {
                    **STATUS,
                    "result": {**RESULT, "state": "revoked", "reference": None, "use": None},
                }
            return STATUS
        calls.append("execute")
        assert op == action
        if case == "loss":
            raise TimeoutError
        if case == "refused":
            raise OwnerRefused
        common: Message = {
            "version": 1,
            "identity": USER.identity,
            "resource": "workspace",
            "id": LEASE,
        }
        if case == "release":
            return {
                **common,
                "command": "lease",
                "action": "release",
                "state": "reclaiming",
                "position": 0,
                "deadline": 1,
            }
        return {
            **common,
            "command": "admin",
            "action": "run",
            "operation": "checkout",
            "result": 1 if case == "malformed" else True,
        }

    monkeypatch.setattr(DomainUser, "exchange", exchange)
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        db.submit(ASSIGN, USER.identity, None)
        seed(db, ASSIGN, USER.identity, THREAD, Choice("synthetic", "high"))
        job = operations.Proposal(
            db, USER, THREAD, Redactor([b"checkout"]) if case == "redacted" else RULES
        )
        assert job.answer(tool(args))["success"] is True
        assert job.answer(tool({**args, "id": str(uuid4())}))["success"] is False
        assert not calls
        for _ in range(2):
            asyncio.run(job.finish(cast(Channel, Control())))
        assert db.ssh_status(THREAD, USER.identity, KEY) == (
            expected,
            True if expected == "completed" else None,
        )
    with closing(Assignments(tmp_path)) as db:
        resumed = operations.Proposal(db, USER, THREAD, RULES)
        assert expected in str(resumed.answer(tool({"action": "status", "id": KEY})))
        assert resumed.answer(tool(args))["success"] is False
        if expected == "unconfirmed":
            assert resumed.answer(tool({**args, "id": str(uuid4())}))["success"] is False
    if case == "redacted":
        assert calls == []
    elif expected in ("denied", "review_failed"):
        assert calls == ["review"]
    elif expected == "unavailable" and case != "refused":
        assert calls == ["review", "status"]
    else:
        assert calls == ["review", "status", "execute"]
