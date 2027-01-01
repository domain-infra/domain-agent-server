"""A continuation can compare only its own original Development System connection."""

import asyncio
import json
from pathlib import Path
from typing import cast
from uuid import UUID

import pytest

from domain_agent_server import leases, workspace
from domain_agent_server.binding import (
    AccessCommand,
    BindingRefused,
    ConnectionChanged,
    DomainUser,
    OwnerRefused,
    WorkspaceCheck,
    WorkspaceSession,
    WorkspaceStatus,
)
from domain_agent_server.lease_command import LeaseCommand
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import Message, ProtocolError

USER = DomainUser(
    "00000000-0000-4000-8000-000000000001",
    "test",
    "host",
    22,
    Path("/keys"),
    Path("/opt/stock"),
    contact_binding="10000000-0000-4000-8000-000000000005",
)
REQUEST = "00000000-0000-4000-8000-000000000002"
GENERATION = "00000000-0000-4000-8000-000000000003"
ARGS: Message = {
    "resource": "workspaces",
    "id": REQUEST,
    "generation": GENERATION,
    "directory": "access",
}
OP = WorkspaceCheck("workspaces", REQUEST, GENERATION, "access")
REPLY: Message = {
    "version": 1,
    "command": "lease",
    "action": "ssh",
    "identity": USER.identity,
    "resource": "workspaces",
    "id": REQUEST,
    "generation": GENERATION,
    "deadline": 500,
    "verified": True,
}
RULES = Redactor([b"private"])


def answer(change: Message, rules: Redactor = RULES) -> Message:
    return asyncio.run(
        workspace.answer(USER, rules, {"tool": workspace.TOOL, "arguments": ARGS | change})
    )


def failed(code: str) -> Message:
    return {"success": False, "contentItems": [{"type": "inputText", "text": code}]}


@pytest.mark.parametrize(
    "change",
    [
        {"directory": s}
        for s in (
            "..",
            "./access",
            "a/b",
            "/other",
            "a;true",
            "a\n",
            "-option",
            "a" * 256,
            "private",
        )
    ]
    + [
        {"identity": USER.identity},
        {"generation": REQUEST.upper() + "A"},
        {"generation": "00000000-0000-1000-8000-000000000001"},
        {"resource": "bad name"},
        {"id": "unknown"},
        {"directory": 1},
        {"until": 1},
        {"operation": "renew"},
    ],
)
def test_invalid_never_dispatched(change: Message, monkeypatch: pytest.MonkeyPatch):
    async def reject(user: DomainUser, op: WorkspaceCheck) -> Message:
        pytest.fail("Attempted dispatch")

    monkeypatch.setattr(DomainUser, "exchange", reject)
    assert answer(change) == failed("WORKSPACE_UNAVAILABLE")


@pytest.mark.parametrize(
    "change",
    [
        {"version": True},
        {"deadline": False},
        {"deadline": 0},
        {"deadline": 2**63},
        {"verified": 1},
        {"verified": False},
        {"resource": "other"},
        {"identity": REQUEST},
        {"action": "renew"},
        {"id": GENERATION},
        {"generation": REQUEST},
        {"address": "hidden"},
        {"host_key": "hidden"},
    ],
)
def test_exact_owner_evidence(change: Message):
    with pytest.raises(ProtocolError):
        workspace.project(USER, OP, REPLY | change)


def test_checked_projection(monkeypatch: pytest.MonkeyPatch):
    async def exchange(user: DomainUser, op: WorkspaceCheck) -> Message:
        assert user == USER and op == OP
        return REPLY

    monkeypatch.setattr(DomainUser, "exchange", exchange)
    text = json.dumps(
        {"verified": True, "generation": GENERATION, "deadline": 500}, separators=(",", ":")
    )
    assert answer({}) == {"success": True, "contentItems": [{"type": "inputText", "text": text}]}
    assert answer({}, Redactor([b"verified"])) == failed("WORKSPACE_UNAVAILABLE")


@pytest.mark.parametrize(
    "failure,code",
    [
        (OwnerRefused, "WORKSPACE_REFUSED"),
        (ConnectionChanged, "WORKSPACE_CHANGED"),
        (BindingRefused, "WORKSPACE_UNAVAILABLE"),
        (TimeoutError, "WORKSPACE_UNAVAILABLE"),
    ],
)
def test_fixed_failures(failure: type[Exception], code: str, monkeypatch: pytest.MonkeyPatch):
    calls: list[WorkspaceCheck] = []

    async def exchange(user: DomainUser, op: WorkspaceCheck) -> Message:
        calls.append(op)
        raise failure("private")

    monkeypatch.setattr(DomainUser, "exchange", exchange)
    assert answer({}) == failed(code)
    assert calls == [OP]


TICKET: Message = {
    "action": "status",
    "target": "development",
    "owner": str(UUID(int=11)),
    "generation": str(UUID(int=12)),
    "id": REQUEST,
}
DECISION: Message = {
    "operation": "small",
    "revision": str(UUID(int=13)),
    "state": "approved",
    "consumer": USER.identity,
    "reference": None,
    "use": None,
    "deadline": 700,
}
ROUTE: Message = {
    **TICKET,
    "resource": "workspaces",
    "identity": USER.identity,
    "version": 1,
    "result": DECISION,
}
OFFER: Message = {
    "resource": "workspaces",
    "id": REQUEST,
    "state": "offered",
    "position": 0,
    "offer": GENERATION,
    "deadline": 500,
}
HEADER: Message = {"version": 1, "action": "status", "command": "lease", "identity": USER.identity}


def observe(
    monkeypatch: pytest.MonkeyPatch,
    *responses: Message,
    args: Message = TICKET,
    rules: Redactor = RULES,
) -> Message:
    calls = iter(responses)

    async def exchange(user: DomainUser, op: AccessCommand | WorkspaceStatus) -> Message:
        assert user == USER and not user.lease_resources
        if isinstance(op, AccessCommand):
            assert op.args == TICKET
        else:
            assert op == WorkspaceStatus("workspaces", REQUEST)
        try:
            return next(calls)
        except StopIteration:
            pytest.fail("Unexpected dispatch")

    monkeypatch.setattr(DomainUser, "exchange", exchange)
    reply = asyncio.run(
        workspace.answer(USER, rules, {"tool": workspace.LEASE_TOOL, "arguments": args})
    )
    assert next(calls, None) is None
    return reply


@pytest.mark.parametrize(
    "state,position",
    [
        ("approved", 0),
        ("queued", 2),
        ("offered", 0),
        ("blocked", 0),
        ("pending", 0),
        ("expired", 0),
    ],
)
def test_personal_workspace_without_standing_grant(
    monkeypatch: pytest.MonkeyPatch, state: str, position: int
):
    decision = "approved" if state in ("queued", "offered") else state
    route = ROUTE | {"result": DECISION | {"state": decision}}
    view = OFFER | {"state": state, "position": position}
    if state != "offered":
        del view["offer"]
    result = observe(monkeypatch, route, HEADER | view, route)
    assert result["success"] is True
    [item] = cast(list[Message], result["contentItems"])
    text = item["text"]
    assert item["type"] == "inputText" and isinstance(text, str) and json.loads(text) == view


@pytest.mark.parametrize(
    "change",
    [
        {"resource": "other"},
        {"consumer": USER.identity},
        {"action": "release"},
        {"id": "noncanonical"},
        {"owner": None},
        {"generation": "bad"},
        {"directory": "files"},
    ],
)
def test_workspace_ticket_refused_locally(monkeypatch: pytest.MonkeyPatch, change: Message):
    assert observe(monkeypatch, args=TICKET | change) == failed("WORKSPACE_UNAVAILABLE")


@pytest.mark.parametrize(
    "change",
    [
        {"owner": str(UUID(int=14))},
        {"generation": str(UUID(int=15))},
        {"identity": REQUEST},
        {"result": DECISION | {"consumer": REQUEST}},
    ],
)
def test_wrong_personal_enrollment(monkeypatch: pytest.MonkeyPatch, change: Message):
    assert observe(monkeypatch, ROUTE | change) == failed("WORKSPACE_UNAVAILABLE")


@pytest.mark.parametrize(
    "change",
    [
        {"resource": "changed"},
        {"generation": str(UUID(int=16))},
        {"result": DECISION | {"state": "revoked"}},
        {"result": DECISION | {"consumer": REQUEST}},
    ],
)
def test_revalidate_after_lookup(monkeypatch: pytest.MonkeyPatch, change: Message):
    assert observe(monkeypatch, ROUTE, HEADER | OFFER, ROUTE | change) == failed(
        "WORKSPACE_UNAVAILABLE"
    )


@pytest.mark.parametrize(
    "change",
    [
        {"resource": "other"},
        {"id": GENERATION},
        {"action": "claim"},
        {"identity": REQUEST},
        {"host_key": "private"},
        {"version": True},
        {"offer": "invalid"},
        {"offer": str(UUID(int=7))},
        {"state": "queued", "position": 1},
        {"position": True},
        {"position": 3},
        {"deadline": 0},
        {"deadline": 2**63},
    ],
)
def test_offer_rejects_invalid_receipt(monkeypatch: pytest.MonkeyPatch, change: Message):
    assert observe(monkeypatch, ROUTE, HEADER | OFFER | change) == failed("WORKSPACE_UNAVAILABLE")


def test_position_and_offer_are_required(monkeypatch: pytest.MonkeyPatch):
    no_offer = HEADER | OFFER
    del no_offer["offer"]
    for state in ("queued", "offered"):
        assert observe(monkeypatch, ROUTE, no_offer | {"state": state}) == failed(
            "WORKSPACE_UNAVAILABLE"
        )


def test_offer_requires_current_approval_and_safe_projection(monkeypatch: pytest.MonkeyPatch):
    pending = ROUTE | {"result": DECISION | {"state": "pending"}}
    assert observe(monkeypatch, pending, HEADER | OFFER, pending) == failed(
        "WORKSPACE_UNAVAILABLE"
    )
    assert observe(
        monkeypatch, ROUTE, HEADER | OFFER, ROUTE, rules=Redactor([GENERATION.encode()])
    ) == failed("WORKSPACE_UNAVAILABLE")


def test_standing_status_never_accepts_workspace_offer_fields():
    with pytest.raises(ProtocolError):
        leases.project(USER, LeaseCommand("status", "workspaces", REQUEST), HEADER | OFFER)


DIRECTORY = "ws-a5a667a448245315adc590e7eb2de42b"


def managed(
    monkeypatch: pytest.MonkeyPatch,
    action: str,
    result: Message | Exception,
    rules: Redactor = RULES,
) -> Message:
    args = TICKET | {"action": action, "offer": GENERATION}
    calls: list[str] = []

    async def exchange(user: DomainUser, op: AccessCommand | WorkspaceSession) -> Message:
        assert user == USER and not user.lease_resources
        if isinstance(op, AccessCommand):
            assert op.args == TICKET and not calls
            calls.append("status")
            return ROUTE
        assert op == WorkspaceSession.parse(args)
        calls.append(op.action)
        if isinstance(result, Exception):
            raise result
        return {
            "version": 1,
            "command": "workspace",
            "resource": "workspaces",
            "identity": USER.identity,
            **args,
            **result,
        }

    monkeypatch.setattr(DomainUser, "exchange", exchange)
    output = asyncio.run(
        workspace.answer(USER, rules, {"tool": workspace.LEASE_TOOL, "arguments": args})
    )
    assert calls == ["status", action]
    return output


@pytest.mark.parametrize(
    "action,state",
    [
        ("claim", "provisioning"),
        ("claim", "active"),
        ("connect", "active"),
        ("release", "reclaiming"),
        ("release", "released"),
    ],
)
def test_managed_session_uses_original_ticket(
    monkeypatch: pytest.MonkeyPatch, action: str, state: str
):
    data: Message = {"state": state, "deadline": 0 if action == "release" else 700}
    if action == "connect":
        data["directory"] = DIRECTORY
    answer = managed(monkeypatch, action, data)
    assert answer["success"] is True
    [item] = cast(list[Message], answer["contentItems"])
    text = item["text"]
    assert isinstance(text, str)
    expected: Message = {
        "resource": "workspaces",
        "id": REQUEST,
        "offer": GENERATION,
        "state": state,
        "deadline": data["deadline"],
    }
    if action == "connect":
        base = USER.home / DIRECTORY
        expected["ssh"] = (
            f"ssh -F {base}/access/config -o IdentityAgent={base}/agent -i {base}/client.pub workspace"
        )
    assert json.loads(text) == expected


@pytest.mark.parametrize(
    "change",
    [
        {"action": "claim"},
        {"action": "connect", "offer": str(UUID(int=15))},
        {"action": "release", "offer": GENERATION, "owner": "bad"},
        {"action": "connect", "offer": GENERATION, "target": "x;id"},
        {"action": "claim", "offer": GENERATION, "generation": GENERATION},
        {"action": "release", "offer": GENERATION, "id": "invalid"},
        {"action": "claim", "offer": GENERATION, "consumer": USER.identity},
        {"action": "claim", "offer": GENERATION, "key": "ignored"},
        {"action": "connect", "offer": GENERATION, "directory": "other"},
        {"action": "start", "offer": GENERATION},
    ],
)
def test_invalid_session_never_opens_a_connection(
    monkeypatch: pytest.MonkeyPatch, change: Message
):
    assert observe(monkeypatch, args=TICKET | change) == failed("WORKSPACE_UNAVAILABLE")


@pytest.mark.parametrize(
    "change",
    [
        {"version": True},
        {"owner": GENERATION},
        {"identity": REQUEST},
        {"id": GENERATION},
        {"offer": REQUEST},
        {"generation": GENERATION},
        {"target": "other"},
        {"resource": "other"},
        {"action": "claim"},
        {"command": "lease"},
        {"directory": "../../another"},
        {"directory": "ws-" + "a" * 32},
        {"state": "provisioning"},
        {"deadline": True},
        {"deadline": 0},
        {"host_key": "private"},
        {"ssh": "private"},
    ],
)
def test_unverified_login_never_supplies_command(monkeypatch: pytest.MonkeyPatch, change: Message):
    data: Message = {"state": "active", "deadline": 500, "directory": DIRECTORY}
    assert managed(monkeypatch, "connect", data | change) == failed("WORKSPACE_UNAVAILABLE")


@pytest.mark.parametrize("action", ["claim", "release"])
@pytest.mark.parametrize(
    "error",
    [TimeoutError(), BindingRefused(), ProtocolError(), {"state": "other", "deadline": 500}],
)
def test_uncertain_dispatch_is_not_replayed(
    monkeypatch: pytest.MonkeyPatch, action: str, error: Exception | Message
):
    assert managed(monkeypatch, action, error) == failed("WORKSPACE_OUTCOME_UNKNOWN")
    assert managed(monkeypatch, action, OwnerRefused()) == failed("WORKSPACE_REFUSED")


def test_session_receipts_are_redacted_before_projection(monkeypatch: pytest.MonkeyPatch):
    assert managed(
        monkeypatch,
        "connect",
        {"state": "active", "deadline": 500, "directory": DIRECTORY},
        Redactor([DIRECTORY.encode()]),
    ) == failed("WORKSPACE_UNAVAILABLE")
    assert managed(
        monkeypatch,
        "claim",
        {"state": "provisioning", "deadline": 500},
        Redactor([b"provisioning"]),
    ) == failed("WORKSPACE_OUTCOME_UNKNOWN")
