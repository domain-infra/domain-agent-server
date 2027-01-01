"""Only the active assignment can send enrollment-scoped, typed queue operations."""

import asyncio
from dataclasses import replace
from pathlib import Path

import pytest

from domain_agent_server import leases
from domain_agent_server.binding import DomainUser
from domain_agent_server.lease_command import TOOL, LeaseCommand
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import Message, ProtocolError

USER = DomainUser(
    "00000000-0000-4000-8000-000000000001",
    "test",
    "host",
    22,
    Path("/keys"),
    Path("/opt/stock"),
    lease_resources=("repository",),
    contact_binding="10000000-0000-4000-8000-000000000005",
)
ID = "00000000-0000-4000-8000-000000000002"
OP = LeaseCommand("request", "repository", ID, seconds=100)
ARGS: Message = {"action": "request", "resource": "repository", "id": ID, "seconds": 100}
RULES = Redactor([b"private"])
REPLY: Message = {
    "version": 1,
    "identity": USER.identity,
    "resource": "repository",
    "command": "lease",
    "action": "request",
    "id": ID,
    "state": "queued",
    "position": 1,
    "deadline": 120,
}


@pytest.mark.parametrize(
    "op,suffix",
    [
        (LeaseCommand("list"), "binding list"),
        (LeaseCommand("binding", "repository"), "binding status --resource repository"),
        (OP, f"lease request --resource repository --id {ID} --seconds 100"),
        (
            LeaseCommand("renew", "repository", ID, until=501),
            f"lease renew --resource repository --id {ID} --until 501",
        ),
        *(
            (
                LeaseCommand(action, "repository", ID),
                f"lease {action} --resource repository --id {ID}",
            )
            for action in ["claim", "cancel", "release", "status"]
        ),
    ],
)
def test_exact_command(op: LeaseCommand, suffix: str):
    assert (
        op.command(USER.lease_resources) == "/usr/local/bin/domain --require-version 1 " + suffix
    )
    with pytest.raises(ValueError):
        op.command(())


@pytest.mark.parametrize(
    "change",
    [
        {"action": "admin"},
        {"action": "approve"},
        {"action": "renew"},
        {"action": "list"},
        {"action": "status"},
        {"action": "request\n"},
        {"resource": "elsewhere"},
        {"resource": "repository; true"},
        {"id": ID[:-1] + "B"},
        {"id": "bad"},
        {"id": None},
        {"id": True},
        {"seconds": False},
        {"seconds": -1},
        {"seconds": 2**63},
        {"seconds": "10"},
        {"resource": None},
        {"id": ID + " "},
        {"operation": "inspect"},
        {"identity": USER.identity},
        {"until": None},
        {"seconds": 0},
    ],
)
def test_bad_request_never_dispatched(change: Message, monkeypatch: pytest.MonkeyPatch):
    async def fail(user: DomainUser, op: LeaseCommand) -> Message:
        pytest.fail("Attempted dispatch")

    monkeypatch.setattr(leases, "query", fail)
    result = asyncio.run(
        leases.answer(USER, RULES, {"tool": TOOL, "arguments": {**ARGS, **change}})
    )
    assert result["success"] is False


@pytest.mark.parametrize(
    "change",
    [
        {"id": USER.identity},
        {"identity": ID},
        {"command": "admin"},
        {"action": "status"},
        {"state": "other"},
        {"position": True},
        {"position": -1},
        {"deadline": False},
        {"deadline": 2**63},
        {"resource": "other"},
        {"version": True},
        {"extra": "private"},
    ],
)
def test_no_guessed_or_foreign_results(change: Message):
    with pytest.raises(ProtocolError):
        leases.project(USER, OP, {**REPLY, **change})


def test_only_selected_status_fields_are_exposed():
    assert leases.project(USER, OP, REPLY) == {
        "resource": "repository",
        "id": ID,
        "state": "queued",
        "position": 1,
        "deadline": 120,
    }
    assert leases.project(
        USER, LeaseCommand("list"), {"version": 1, "resources": ["other", "repository"]}
    ) == {"resources": ["repository"]}
    status: Message = {
        "identity": USER.identity,
        "version": 1,
        "command": "binding",
        "action": "status",
        "resource": "repository",
        "grant": ID,
        "approval": True,
        "operations": ["inspect"],
    }
    op = LeaseCommand("binding", "repository")
    assert leases.project(USER, op, status) == {
        "resource": "repository",
        "approval": True,
        "operations": ["inspect"],
    }
    for invalid in (["inspect", "inspect"], ["private text"], [None], "inspect"):
        with pytest.raises(ProtocolError):
            leases.project(USER, op, {**status, "operations": invalid})


def test_refusal_before_delivery_and_no_retry(monkeypatch: pytest.MonkeyPatch):
    calls: list[LeaseCommand] = []

    async def query(user: DomainUser, op: LeaseCommand) -> Message:
        calls.append(op)
        if len(calls) == 1:
            return {"resource": "private"}
        raise TimeoutError

    monkeypatch.setattr(leases, "query", query)
    params: Message = {"tool": TOOL, "arguments": ARGS}
    for user in (replace(USER, lease_resources=()), USER, USER):
        result = asyncio.run(leases.answer(user, RULES, params))
        assert result == {
            "success": False,
            "contentItems": [{"type": "inputText", "text": "LEASE_UNAVAILABLE"}],
        }
    assert calls == [OP, OP]
    for bad in ({"tool": "admin"}, {"namespace": "foreign"}):
        with pytest.raises(ProtocolError):
            asyncio.run(leases.answer(USER, RULES, {**params, **bad}))
    assert calls == [OP, OP]
