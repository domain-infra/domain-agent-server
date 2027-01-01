"""Exercise the trusted control channel without starting any service in source CI."""

import asyncio
import json
from pathlib import Path
from typing import cast

import pytest

from domain_agent_server.binding import BindingRefused
from domain_agent_server.server import Channel, Refused, catalog, check_home
from domain_agent_server.stock import Message, ProtocolError, frame


class Requests:
    def __init__(self):
        self.sent: list[Message] = []

    def write(self, line: bytes) -> None:
        self.sent.append(frame(line))

    async def drain(self) -> None:
        pass


def fake(messages: list[Message], requests: Requests, notices: list[Message]) -> Channel:
    reader = asyncio.StreamReader()
    for message in messages:
        reader.feed_data(json.dumps(message).encode() + b"\n")
    reader.feed_eof()
    return Channel(reader, cast(asyncio.StreamWriter, requests), notices.append)


@pytest.mark.parametrize("thread", [None, "fixture-thread"])
@pytest.mark.parametrize("page", [{"data": []}, {"data": [], "nextCursor": None}])
def test_empty_tool_inventory(thread: str | None, page: Message):
    async def run():
        calls = Requests()
        app = fake([{"id": 1, "result": page}], calls, [])
        await app.require_no_mcp(thread)
        params: Message = {"threadId": thread} if thread else {}
        assert calls.sent == [{"id": 1, "method": "mcpServerStatus/list", "params": params}]

    asyncio.run(run())


INVALID_INVENTORIES: list[Message] = [
    {"result": {"data": [{"name": "fixture", "tools": {}}]}},
    {"result": {"data": [], "nextCursor": "unread"}},
    {"result": {"data": None}},
    {"result": {"data": [], "unexpected": True}},
    {"result": {}},
    {"error": {"code": -32603, "message": "synthetic diagnostic"}},
]


@pytest.mark.parametrize("response", INVALID_INVENTORIES)
def test_unconfirmed_tool_inventory_refuses_admission(response: Message):
    async def run():
        calls = Requests()
        app = fake([{"id": 1, **response}], calls, [])
        with pytest.raises(BindingRefused) as failure:
            await app.require_no_mcp()
        assert not str(failure.value) and len(calls.sent) == 1

    asyncio.run(run())


def test_all_stock_fields_and_opaque_cursor_survive():
    async def run():
        models: list[Message] = [
            {"id": "one", "supportedReasoningEfforts": [{"reasoningEffort": "high"}]},
            {"id": "future", "futureField": {"value": 42}},
        ]
        notice: Message = {"method": "configWarning", "params": {"summary": "fixture"}}
        calls = Requests()
        notices: list[Message] = []
        app = fake(
            [
                notice,
                {"id": 1, "result": {"data": models[:1], "nextCursor": "opaque"}},
                {"id": 2, "result": {"data": models[1:], "nextCursor": None}},
            ],
            calls,
            notices,
        )
        assert await catalog(app, page_size=1) == models
        assert notices == [notice]
        assert calls.sent[-1]["params"] == {"limit": 1, "includeHidden": False, "cursor": "opaque"}
        assert calls.sent[0]["params"] == {"limit": 1, "includeHidden": False}

    asyncio.run(run())


@pytest.mark.parametrize(
    "second",
    [
        {"data": [{"id": "two"}], "nextCursor": "same"},
        {"data": [{"id": "one"}], "nextCursor": None},
        {"data": [], "nextCursor": "different"},
        {"data": [{"id": 1}], "nextCursor": None},
        {"data": [{"id": "two"}]},
    ],
)
def test_partial_catalog_never_returned(second: Message):
    async def run():
        app = fake(
            [
                {"id": 1, "result": {"data": [{"id": "one"}], "nextCursor": "same"}},
                {"id": 2, "result": second},
            ],
            Requests(),
            [],
        )
        with pytest.raises(ProtocolError):
            await catalog(app)

    asyncio.run(run())


def test_wrong_reply_poisoned_no_resubmission():
    async def run():
        calls = Requests()
        app = fake([{"id": 2, "result": {}}], calls, [])
        with pytest.raises(ProtocolError):
            await app.call("model/list", {})
        with pytest.raises(ProtocolError):
            await app.call("model/list", {})
        assert len(calls.sent) == 1

    asyncio.run(run())


def test_error_category_has_no_dynamic_content():
    async def run():
        app = fake(
            [
                {
                    "id": 1,
                    "error": {
                        "code": -32603,
                        "message": "synthetic local environment not configured",
                    },
                }
            ],
            Requests(),
            [],
        )
        with pytest.raises(Refused) as failure:
            await app.call("command/exec", {})
        assert failure.value.no_local
        assert str(failure.value) == "REQUEST_REFUSED"

    asyncio.run(run())


def test_home_must_have_protected_policy(tmp_path: Path):
    tmp_path.chmod(0o700)
    state = tmp_path / ".codex"
    state.mkdir(mode=0o700)
    policy = state / "environments.toml"
    with pytest.raises(FileNotFoundError):
        check_home(tmp_path)
    policy.write_text("include_local = true\n")
    policy.chmod(0o600)
    with pytest.raises(ValueError, match="External execution"):
        check_home(tmp_path)
    policy.write_text("include_local = false\n")
    policy.chmod(0o600)
    check_home(tmp_path)
    policy.chmod(0o666)
    with pytest.raises(ValueError, match="Untrusted policy"):
        check_home(tmp_path)
    policy.chmod(0o600)
    state.chmod(0o755)
    with pytest.raises(ValueError, match="Untrusted home"):
        check_home(tmp_path)


def test_stock_identity_hides_private_home(tmp_path: Path):
    async def run():
        reply: Message = {
            "codexHome": str(tmp_path / ".codex"),
            "platformFamily": "unix",
            "platformOs": "linux",
            "userAgent": "stock",
            "private": "unrelated",
        }
        app = fake([{"id": 1, "result": reply}], Requests(), [])
        with pytest.raises(ProtocolError):
            app.client_info()
        await app.initialize(tmp_path)
        assert app.client_info() == {
            "codexHome": "/home/client/.codex",
            "platformFamily": "unix",
            "platformOs": "linux",
            "userAgent": "stock",
        }
        for change in (
            {"platformFamily": "other"},
            {"userAgent": str(tmp_path)},
            {"userAgent": "line\nbreak"},
        ):
            invalid = fake([{"id": 1, "result": {**reply, **change}}], Requests(), [])
            with pytest.raises(ProtocolError):
                await invalid.initialize(tmp_path)

    asyncio.run(run())
