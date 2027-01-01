"""One private operation per publisher connection. All keys and accounts are synthetic."""

import asyncio
import socket
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import pytest
from domain_delegation import Indeterminate, decode, encode
from domain_delegation.publisher import Service
from domain_delegation.schema import Message, Refused
from domain_delegation.transport import Publisher

from administrative import __main__ as publisher_app
from domain_agent_server import hosting
from domain_agent_server.binding import BindingRefused
from tests.source.hosting_peer import listener, publisher
from tests.source.test_publication import synthetic_key
from tools.synthetic import SITE

REQUEST, THREAD, PARENT, IDENTITY, BINDING = (str(UUID(int=i)) for i in range(11, 16))
ORDER = {
    "request": REQUEST,
    "thread": THREAD,
    "parent": PARENT,
    "setup_key": synthetic_key(1),
    "login_key": synthetic_key(2),
}
REPLY: Message = {
    "version": 1,
    "thread": THREAD,
    "identity": IDENTITY,
    "login": "tester",
    "binding": BINDING,
    "setup_until": 900,
}


def test_stale_publisher_receives_nothing_and_lost_reply_needs_explicit_readback():
    async def run():
        with listener() as (issuer, path):
            async with asyncio.timeout(3):
                stale = asyncio.create_task(publisher(path, None, stale=True))
                lost = asyncio.create_task(publisher(path, None))
                with pytest.raises(Indeterminate):
                    await issuer.reserve(**ORDER)
                assert await stale == {}
                sent = await lost
                assert sent == {"version": 1, "action": "reserve", **ORDER}
                first, again = await asyncio.gather(
                    issuer.reserve(**ORDER), publisher(path, REPLY)
                )
                assert sent == again
                assert (first.identity, first.binding, first.setup_until) == (
                    IDENTITY,
                    BINDING,
                    900,
                )
                resumed, lookup = await asyncio.gather(
                    issuer.reopen(THREAD), publisher(path, REPLY | {"setup_until": None})
                )
                assert lookup == {"version": 1, "action": "reopen", "thread": THREAD}
                assert resumed.setup_until is None and resumed.identity == first.identity

    asyncio.run(run())


@pytest.mark.parametrize(
    ("result", "error"),
    [
        ({"version": 1, "error": "at_capacity"}, hosting.AtCapacity),
        ({"version": 1, "error": "refused"}, hosting.Rejected),
        ({"version": 1, "error": "publication_pending"}, Indeterminate),
        ({"version": True, "error": "refused"}, Indeterminate),
        (REPLY | {"thread": PARENT}, Indeterminate),
        (REPLY | {"binding": IDENTITY}, Indeterminate),
        (REPLY | {"login": "tester@other"}, Indeterminate),
        (REPLY | {"setup_until": False}, Indeterminate),
        (REPLY | {"extra": 1}, Indeterminate),
    ],
)
def test_issuer_distinguishes_refusal_from_uncertain_outcomes(
    result: Message, error: type[Exception]
):
    async def run():
        with listener() as (issuer, path):
            async with asyncio.timeout(3):
                peer = asyncio.create_task(publisher(path, result))
                with pytest.raises(error):
                    await issuer.reserve(**ORDER)
                assert (await peer)["thread"] == THREAD

    asyncio.run(run())


@pytest.mark.parametrize(
    "change",
    [
        {},
        {"version": True},
        {"request": PARENT},
        {"thread": PARENT},
        {"identity": PARENT},
        {"binding": PARENT},
        {"state": "suspended"},
        {"extra": True},
    ],
)
def test_exact_retirement_receipt_only(change: Message):
    async def run():
        with listener() as (issuer, path):
            receipt: Message = {
                "version": 1,
                "request": REQUEST,
                "thread": THREAD,
                "identity": IDENTITY,
                "binding": BINDING,
                "state": "retired",
            }
            async with asyncio.timeout(3):
                confirmed, query = await asyncio.gather(
                    issuer.retired(REQUEST, THREAD, IDENTITY, BINDING),
                    publisher(path, receipt | change),
                )
                assert confirmed == (not change)
                assert query == {
                    "version": 1,
                    "action": "retirement",
                    "thread": THREAD,
                    "request": REQUEST,
                }
                refused: Message = {"version": 1, "error": "refused"}
                for result in (refused, REPLY):
                    confirmed, _ = await asyncio.gather(
                        issuer.retired(REQUEST, THREAD, IDENTITY, BINDING), publisher(path, result)
                    )
                    assert not confirmed
                lost = asyncio.create_task(publisher(path, None))
                with pytest.raises(Indeterminate):
                    await issuer.retired(REQUEST, THREAD, IDENTITY, BINDING)
                assert await lost == query

    asyncio.run(run())


def test_no_invalid_keys_or_parent_can_reach_the_publisher():
    async def run():
        with listener() as (issuer, _):
            async with asyncio.timeout(1):
                for setup in (synthetic_key(2), "private", synthetic_key(3) + " note"):
                    with pytest.raises(BindingRefused):
                        await issuer.reserve(**(ORDER | {"setup_key": setup}))
                with pytest.raises(Refused):
                    await issuer.reserve(**(ORDER | {"parent": THREAD}))

    asyncio.run(run())


@pytest.mark.parametrize(
    "change",
    [
        {"action": "rotate"},
        {"action": "retire"},
        {"action": "retirement"},
        {"version": True},
        {"command": "whoami"},
        {"extra": False},
    ],
)
def test_no_lifecycle_or_other_operations_from_controller(tmp_path: Path, change: Message):
    request: Message = {"version": 1, "action": "reopen", "thread": THREAD}
    service = Service(SITE.route.owner, SITE.route.generation)
    current = Publisher(SITE.route, 60002)
    a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with a, b, patch.object(publisher_app, "current", return_value=current):
        a.sendall(encode(request | change))
        with pytest.raises(Refused):
            publisher_app.serve_hosting(service, tmp_path / "no-such-socket", b)
        assert decode(a.recv(2048)) == SITE.route.envelope()


def test_check_current_generation_again_before_issuance(tmp_path: Path):
    service = Service(SITE.route.owner, SITE.route.generation)
    current = Publisher(SITE.route, 60002)
    a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with a, b, patch.object(publisher_app, "current", side_effect=[current, Refused]) as lookup:
        a.sendall(encode({"version": 1, "action": "reopen", "thread": THREAD}))
        with pytest.raises(Refused):
            publisher_app.serve_hosting(service, tmp_path / "no-such-socket", b)
        assert lookup.call_count == 2
