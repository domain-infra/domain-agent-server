"""A fresh identity can ask the grantor without a lease, workspace or shell access."""

import asyncio
import json
import shlex
from pathlib import Path
from uuid import UUID

import pytest
from domain_delegation import Caller, Route, encode, validate

from domain_agent_server import access
from domain_agent_server.binding import (
    AccessCommand,
    BindingRefused,
    CatalogChanged,
    DomainUser,
    OwnerRefused,
)
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import Message, ProtocolError

USER = DomainUser(
    str(UUID(int=1)),
    "fixture",
    "host",
    22,
    Path("/keys"),
    Path("/opt/stock"),
    contact_binding=str(UUID(int=2)),
)
OWNER, ID, REVISION = (str(UUID(int=n)) for n in (3, 4, 5))
GENERATION = str(UUID(int=7))
ROUTE: Message = {
    "target": "app-test",
    "resource": "workspace",
    "owner": OWNER,
    "generation": GENERATION,
}
VISIBLE: Message = {
    **ROUTE,
    "availability": "available",
    "operations": [{"operation": "lease", "eligibility": "requestable"}],
}
PUBLIC: Message = {"version": 1, **VISIBLE}
TICKET: Message = {"target": "app-test", "owner": OWNER, "generation": GENERATION, "id": ID}
REQUEST: Message = {
    **TICKET,
    "action": "request",
    "operation": "lease",
    "revision": REVISION,
    "terms": {"seconds": 60},
}
RESULT: Message = {
    "operation": "lease",
    "revision": REVISION,
    "consumer": USER.identity,
    "state": "pending",
    "deadline": 120,
    "use": None,
    "reference": None,
}
REPLY: Message = {
    **ROUTE,
    "version": 1,
    "identity": USER.identity,
    "action": "request",
    "id": ID,
    "result": RESULT,
}
RULES = Redactor([b"synthetic-hidden"])


@pytest.mark.parametrize(
    "args",
    [
        {"action": "list"},
        {"action": "show", "target": "app-test"},
        {"action": "show", "target": "app-test", "operation": "lease"},
        {**TICKET, "action": "cancel"},
        {**TICKET, "action": "status"},
        REQUEST,
    ],
)
def test_confirm_identity_before_dispatch(args: Message, monkeypatch: pytest.MonkeyPatch):
    def verify(user: DomainUser) -> None:
        assert user == USER

    monkeypatch.setattr(DomainUser, "verify_credentials", verify)
    command = USER.command(operation=AccessCommand(args))[-1]
    assert command.startswith(
        '/usr/local/bin/domain --require-version 1 whoami && read -r reply && test "$reply" = confirmed && exec /usr/local/bin/domain --require-version 1 access '
        + str(args["action"])
    )
    assert "--consumer" not in command


def test_terms_are_one_literal_argument():
    terms = {"purpose": "check 'quoted' input and $value"}
    words = shlex.split(AccessCommand({**REQUEST, "terms": terms}).command())
    assert words[-2] == "--terms" and json.loads(words[-1]) == terms


@pytest.mark.parametrize(
    "change",
    [
        {"action": "approve"},
        {"action": "list"},
        {"action": "status"},
        {"command": "exec"},
        {"target": "other resource"},
        {"operation": "other/verb"},
        {"owner": "any"},
        {"generation": "invalid"},
        {"terms": {"generation": ID}},
        {"terms": {"terms": "other"}},
        {"revision": None},
        {"id": str(UUID(int=0))},
        {"consumer": ID},
        {"terms": {"consumer": ID}},
        {"terms": {"owner": ID}},
        {"terms": {"seconds": True}},
        {"terms": {"seconds": 2**63}},
        {"terms": {"field": {}}},
        {"terms": {"field": "x" * 129}},
        {"terms": {"name": "synthetic-hidden"}},
        {"terms": {"name": "one\ntwo"}},
        {"terms": {f"name{i}": 1 for i in range(17)}},
    ],
)
def test_inadmissible_request_never_connects(change: Message, monkeypatch: pytest.MonkeyPatch):
    async def stop(user: DomainUser, op: AccessCommand) -> Message:
        raise AssertionError

    monkeypatch.setattr(DomainUser, "exchange", stop)
    assert answer({**REQUEST, **change})["success"] is False


def answer(args: Message) -> Message:
    return asyncio.run(access.answer(USER, RULES, {"tool": access.TOOL, "arguments": args}))


@pytest.mark.parametrize(
    "change",
    [
        {"identity": ID},
        {"generation": ID},
        {"command": "access"},
        {"owner": ID},
        {"id": OWNER},
        {"target": "other"},
        {"action": "show"},
        {"version": True},
        {"extra": 1},
        {"result": {**RESULT, "revision": ID}},
        {"result": {**RESULT, "reference": ID}},
        {"result": {**RESULT, "consumer": OWNER}},
        {"result": {**RESULT, "note": "foreign"}},
    ],
)
def test_foreign_or_incompatible_response(change: Message):
    with pytest.raises((ProtocolError, BindingRefused)):
        access.project(USER, REQUEST, {**REPLY, **change})


def test_scoped_discovery_and_receipt():
    args: Message = {"action": "list"}
    assert access.project(USER, args, {"version": 1, "targets": [PUBLIC]}) == {
        "targets": [VISIBLE]
    }
    with pytest.raises(ProtocolError):
        access.project(USER, args, {"version": 1, "targets": [PUBLIC, PUBLIC]})
    assert access.project(USER, REQUEST, REPLY) == {**ROUTE, "id": ID, "result": RESULT}


def test_redaction_refusal_and_uncertainty_are_terminal(monkeypatch: pytest.MonkeyPatch):
    calls: list[Message] = []

    async def exchange(user: DomainUser, op: AccessCommand) -> Message:
        assert user == USER
        calls.append(op.args)
        if len(calls) == 1:
            return {"version": 1, "targets": [{**PUBLIC, "resource": "synthetic-hidden"}]}
        if len(calls) == 2:
            raise OwnerRefused
        raise TimeoutError

    monkeypatch.setattr(DomainUser, "exchange", exchange)
    discovery: Message = {"action": "list"}
    for args, category in (
        (discovery, "ACCESS_UNAVAILABLE"),
        (REQUEST, "ACCESS_REFUSED"),
        (REQUEST, "ACCESS_UNAVAILABLE"),
    ):
        assert answer(args) == {
            "success": False,
            "contentItems": [{"type": "inputText", "text": category}],
        }
    for change in ({"tool": "unknown"}, {"tool": access.TOOL, "namespace": "foreign"}):
        with pytest.raises(ProtocolError):
            asyncio.run(access.answer(USER, RULES, {**change, "arguments": REQUEST}))
    assert calls == [{"action": "list"}, REQUEST, REQUEST]


SUBJECT = str(UUID(int=6))
SERVICE: Message = {**TICKET, "consumer": SUBJECT}
ALLOCATION: Message = {
    **SERVICE,
    "action": "request",
    "operation": "allocate",
    "revision": REVISION,
    "terms": {"enrollment": ID},
}
PENDING: Message = {**RESULT, "operation": "allocate", "consumer": SUBJECT}


@pytest.mark.parametrize(
    "action,state", [("request", "pending"), ("status", "active"), ("cancel", "cancelled")]
)
def test_request_service_as_signed_in_user(
    action: str, state: str, monkeypatch: pytest.MonkeyPatch
):
    args = ALLOCATION if action == "request" else {**SERVICE, "action": action}
    result: Message = {**PENDING, "state": state}
    if state == "active":
        result.update(use="service", reference=ID, deadline=None)

    async def send(user: DomainUser, op: AccessCommand) -> Message:
        assert user == USER
        words = shlex.split(op.command())
        assert "--identity" not in words
        if action == "request":
            assert words[words.index("--consumer") + 1] == SUBJECT
        else:
            assert "--consumer" not in words and SUBJECT not in words
        return {**REPLY, "action": action, "result": result}

    monkeypatch.setattr(DomainUser, "exchange", send)
    expected = {**ROUTE, "id": ID, "result": result}
    assert answer(args) == {
        "success": True,
        "contentItems": [
            {"type": "inputText", "text": json.dumps(expected, separators=(",", ":"))}
        ],
    }


@pytest.mark.parametrize(
    "args",
    [
        {"action": "list", "consumer": SUBJECT},
        {"action": "show", "target": "app-test", "consumer": SUBJECT},
        {**ALLOCATION, "consumer": USER.identity},
        {**ALLOCATION, "consumer": str(UUID(int=0))},
        {**ALLOCATION, "consumer": "not-a-uuid"},
        {**ALLOCATION, "identity": SUBJECT},
        {**ALLOCATION, "terms": {"consumer": SUBJECT}},
        ALLOCATION,
    ],
)
def test_service_inputs_checked_before_contact(args: Message, monkeypatch: pytest.MonkeyPatch):
    async def stop(user: DomainUser, op: AccessCommand) -> Message:
        raise AssertionError

    monkeypatch.setattr(DomainUser, "exchange", stop)
    rules = Redactor([SUBJECT.encode("ascii")]) if args == ALLOCATION else RULES
    response = asyncio.run(access.answer(USER, rules, {"tool": access.TOOL, "arguments": args}))
    assert response["success"] is False


@pytest.mark.parametrize(
    "change",
    [
        {"identity": SUBJECT},
        {"result": {**PENDING, "consumer": USER.identity}},
        {"result": {**PENDING, "consumer": OWNER}},
        {"result": {**PENDING, "operation": "lease"}},
        {"result": {**PENDING, "state": "active", "use": "lease", "reference": ID}},
        {"result": {**PENDING, "state": "active", "use": "binding", "reference": ID}},
    ],
)
def test_status_never_substitutes_service_for_actor_or_lease(change: Message):
    with pytest.raises(ProtocolError):
        access.project(
            USER,
            {**SERVICE, "action": "status"},
            {**REPLY, "action": "status", "result": PENDING, **change},
        )


@pytest.mark.parametrize("availability", ["unavailable", "unverified"])
def test_inactive_route_has_no_cached_authority(availability: str):
    entry: Message = {**ROUTE, "availability": availability}
    assert access.listed({"version": 1, **entry}) == entry
    with pytest.raises(ProtocolError):
        access.listed({**PUBLIC, "availability": availability})


@pytest.mark.parametrize(
    "change",
    [
        {"version": True},
        {"generation": ""},
        {"availability": "unknown"},
        {"operations": []},
        {"operations": [{"operation": "lease", "eligibility": "unknown"}]},
        {"operations": [{"operation": "lease", "eligibility": "active", "value": "private"}]},
        {"operations": [{"operation": "lease", "eligibility": "active"}] * 2},
    ],
)
def test_invalid_catalog_is_not_delivered(change: Message):
    with pytest.raises((ProtocolError, BindingRefused)):
        access.listed({**PUBLIC, **change})


@pytest.mark.parametrize("action", ["request", "cancel", "status"])
def test_original_generation_required_before_contact(action: str):
    args: Message = dict(REQUEST) if action == "request" else {**TICKET, "action": action}
    words = shlex.split(AccessCommand(args).command())
    assert words[words.index("--generation") + 1] == GENERATION
    del args["generation"]
    with pytest.raises(BindingRefused):
        AccessCommand(args).command()


def test_installed_contract_matches_shared_grantor():
    enrolled = Route(UUID(OWNER), UUID(GENERATION), "workspace", "app-test")
    caller = Caller(enrolled, UUID(USER.identity))
    packet = caller.query("status", UUID(ID))
    reply = validate(packet, encode(packet | {"result": RESULT}))
    assert access.project(USER, {**TICKET, "action": "status"}, reply) == {
        **ROUTE,
        "id": ID,
        "result": RESULT,
    }


SNAPSHOT = "1" * 64 + "."
AFTER = SNAPSHOT + "alpha"
LIST: Message = {"action": "list", "cursor": AFTER}


def test_next_page_uses_literal_cursor_and_signals_restart(monkeypatch: pytest.MonkeyPatch):
    assert shlex.split(AccessCommand(LIST).command())[-3:] == ["list", "--cursor", AFTER]
    calls: list[Message] = []

    async def changed(user: DomainUser, op: AccessCommand) -> Message:
        calls.append(op.args)
        raise CatalogChanged

    monkeypatch.setattr(DomainUser, "exchange", changed)
    assert answer(LIST) == {
        "success": False,
        "contentItems": [{"type": "inputText", "text": "CATALOG_CHANGED"}],
    }
    assert calls == [LIST]


@pytest.mark.parametrize(
    "token",
    [
        None,
        False,
        "",
        "f" * 63 + ".target",
        SNAPSHOT + "--flag",
        SNAPSHOT + "a" * 49,
        AFTER + " x",
        AFTER + "\n",
        SNAPSHOT + "synthetic-hidden",
    ],
)
def test_unsafe_cursors_never_leave_controller(token: object, monkeypatch: pytest.MonkeyPatch):
    async def unexpected(user: DomainUser, op: AccessCommand) -> Message:
        raise AssertionError

    monkeypatch.setattr(DomainUser, "exchange", unexpected)
    assert answer({**LIST, "cursor": token})["success"] is False
    assert answer({**REQUEST, "cursor": AFTER})["success"] is False


def test_partial_and_empty_pages_advance_without_private_details():
    empty: Message = {"targets": [], "next": SNAPSHOT + "archive"}
    assert access.project(USER, LIST, {"version": 1, **empty}) == empty
    missing = {**ROUTE, "availability": "unavailable"}
    partial: Message = {
        "targets": [{**missing, "version": 1}],
        "incomplete": True,
        "next": SNAPSHOT + "app-test",
    }
    assert access.project(USER, LIST, {"version": 1, **partial}) == {
        **partial,
        "targets": [missing],
    }


@pytest.mark.parametrize(
    "changes",
    [
        {"next": "2" * 64 + ".app-test"},
        {"next": AFTER},
        {"next": SNAPSHOT + "ant"},
        {"next": AFTER + " extra"},
        {"targets": [{**PUBLIC, "target": "alpha"}]},
        {"targets": [{**PUBLIC, "target": "zebra"}, PUBLIC]},
        {"targets": [{**ROUTE, "version": 1, "availability": "unverified"}]},
        {"targets": [{**ROUTE, "version": 1, "availability": "unavailable"}], "incomplete": 1},
        {"incomplete": True},
        {"incomplete": False},
        {"other": True},
    ],
)
def test_page_refuses_mixed_snapshots_and_inconsistent_or_backwards_results(changes: Message):
    with pytest.raises((ProtocolError, BindingRefused)):
        access.project(USER, LIST, {"version": 1, "targets": [PUBLIC], **changes})
