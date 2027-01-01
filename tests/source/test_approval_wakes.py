"""Verify the exact read-only Domain CLI protocol at the SSH boundary."""

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import cast
from uuid import UUID

import pytest

from domain_agent_server import approval_wakes
from domain_agent_server.binding import (
    ApprovalReference,
    BindingRefused,
    DomainUser,
    Operation,
    bindings,
)
from domain_agent_server.stock import Message


def uid(i: int) -> str:
    return str(UUID(int=i))


USER = DomainUser(
    uid(1), "example", "system", 22, Path("/keys"), Path("/stock"), contact_binding=uid(2)
)
NOTICE = ApprovalReference("repository", uid(3), uid(4))
GROUP: Message = {"resource": "repository", "owner": uid(3), "ids": [uid(4)]}
PAGE: Message = {"version": 1, "identity": uid(1), "unavailable": ["offline"], "pending": [GROUP]}


def exchange(monkeypatch: pytest.MonkeyPatch, packet: Message, expected: Operation) -> None:
    @asynccontextmanager
    async def connect(
        self: DomainUser, *, operation: Operation
    ) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter], None]:
        assert self == USER and operation == expected
        reader = asyncio.StreamReader()
        reader.feed_data(json.dumps(packet).encode() + b"\n")
        reader.feed_eof()
        yield reader, cast(asyncio.StreamWriter, object())

    monkeypatch.setattr(DomainUser, "connect", connect)


def test_minimal_poll_confirmation_and_commands(monkeypatch: pytest.MonkeyPatch):
    def credentials(self: DomainUser) -> None:
        assert self == USER

    monkeypatch.setattr(DomainUser, "verify_credentials", credentials)
    start = USER.command(operation="whoami")
    watch = USER.command(operation="approval-watch")
    assert watch == (
        *start[:-1],
        start[-1] + " && exec /usr/local/bin/domain --require-version 1 approval-watch",
    )
    assert USER.command(operation=NOTICE) == (
        *watch[:-1],
        watch[-1] + f" --resource repository --owner {uid(3)} --id {uid(4)}",
    )
    exchange(monkeypatch, PAGE, "approval-watch")
    assert asyncio.run(approval_wakes.poll(USER)) == approval_wakes.Poll((NOTICE,), True)
    packet: Message = {
        "version": 1,
        "identity": uid(1),
        "resource": "repository",
        "owner": uid(3),
        "id": uid(4),
    }
    exchange(monkeypatch, packet, NOTICE)
    asyncio.run(approval_wakes.confirm(USER, NOTICE))
    for change in (
        {"owner": uid(5)},
        {"id": uid(6)},
        {"identity": uid(7)},
        {"resource": "elsewhere"},
        {"version": True},
        {"approve": True},
        {"description": "unexpected"},
    ):
        exchange(monkeypatch, {**packet, **change}, NOTICE)
        with pytest.raises(BindingRefused):
            asyncio.run(approval_wakes.confirm(USER, NOTICE))


@pytest.mark.parametrize(
    "change",
    [
        {"version": True},
        {"identity": uid(5)},
        {"pending": None},
        {"pending": [None]},
        {"destination": uid(5)},
        {"unavailable": ["repository"]},
        {"unavailable": ["a", "a"]},
        {"unavailable": [f"key{i}" for i in range(128)]},
        {"pending": [GROUP, GROUP]},
        {"pending": [{**GROUP, "ids": list[str]()}]},
        {"pending": [{**GROUP, "ids": [uid(4), uid(4)]}]},
        {"pending": [{**GROUP, "ids": [uid(i + 4) for i in range(65)]}]},
        {"pending": [{**GROUP, "ids": [uid(0)]}]},
        {"pending": [{**GROUP, "resource": "invalid name"}]},
        {"pending": [{**GROUP, "owner": 1}]},
        {"pending": [{**GROUP, "message": "unexpected"}]},
    ],
)
def test_refuse_invalid_routing_and_payloads(monkeypatch: pytest.MonkeyPatch, change: Message):
    exchange(monkeypatch, {**PAGE, **change}, "approval-watch")
    with pytest.raises(BindingRefused):
        asyncio.run(approval_wakes.poll(USER))


def test_separate_binding_and_request_namespaces():
    with pytest.raises(BindingRefused):
        replace(USER, wake_binding=USER.contact_binding)
    other = replace(
        USER,
        name="other",
        identity=uid(8),
        credentials=Path("/other"),
        contact_binding=uid(9),
        wake_binding=USER.contact_binding,
    )
    for pair in ((USER, other), (other, USER)):
        with pytest.raises(BindingRefused):
            bindings(pair)
    assert replace(NOTICE, resource="alias").key == NOTICE.key
    assert replace(NOTICE, owner=uid(10)).key != NOTICE.key
    with pytest.raises(BindingRefused):
        replace(NOTICE, resource="untrusted\n")
