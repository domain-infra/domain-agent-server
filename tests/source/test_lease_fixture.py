"""Check the stock lease driver against the installed access command schema."""

import asyncio
from collections.abc import Callable
from unittest.mock import Mock
from uuid import uuid4

import pytest

from domain_agent_server import grant_operations
from domain_agent_server.access import TOOL
from domain_agent_server.binding import AccessCommand, GrantOperation
from domain_agent_server.stock import Message
from domain_agent_server.threads import Threads
from tools.qualify_leases import QueueFixture
from tools.qualify_operations import GrantFixture


def successful_app(handle: Callable[[str, str], None]) -> Threads:
    async def turn(thread: str, prompt: str) -> Message:
        handle(thread, prompt)
        return {"status": "completed"}

    app = Mock(spec=Threads)
    app.turn = turn
    return app


@pytest.mark.parametrize("rotate", [False, True])
def test_first_lease_keeps_advertised_generation(rotate: bool):
    fixture = QueueFixture()
    routes: dict[str, Message] = {
        name: {
            "target": name,
            "resource": name,
            "owner": str(uuid4()),
            "generation": str(uuid4()),
            "availability": "available",
        }
        for name in ("repository", "workspace")
    }
    keys = str(uuid4()), str(uuid4())
    offer = {
        "operation": "lease",
        "eligibility": "requestable",
        "approval": "required",
        "revision": str(uuid4()),
        "responsible": {"kind": "group"},
        "lifetime": "lease",
        "inputs": {"seconds": {"max": 60}},
    }
    requests: list[Message] = []
    cancelled: set[str] = set()
    pending: Message = {"result": {"state": "pending", "reference": None}}
    ended: Message = {"result": {"state": "cancelled", "reference": None}}

    def handle(thread: str, prompt: str) -> None:
        assert thread == "test"
        fixture.verified = True
        args = fixture.params
        if not args:
            return
        assert fixture.tool == TOOL
        AccessCommand(args).command()
        action = args["action"]
        if action == "list":
            assert not requests
            first, second = "a" * 64 + ".first", "a" * 64 + ".repository"
            if "cursor" not in args:
                fixture.result = {"targets": [], "next": first}
            elif args["cursor"] == first:
                fixture.result = {"targets": [routes["repository"]], "next": second}
            else:
                assert args["cursor"] == second
                fixture.result = {"targets": [routes["workspace"]]}
            return
        target = str(args["target"])
        route = routes[target]
        if action == "show":
            fixture.result = route | {"result": [offer]}
            if rotate:
                fixture.result["generation"] = str(uuid4())
            return
        key = str(args["id"])
        assert key == keys[list(routes).index(target)]
        if any(args[k] != route[k] for k in ("owner", "generation")):
            assert action == "status" and key not in cancelled
            fixture.result = {"refused": True}
            return
        if action == "request":
            if args["terms"] == {"seconds": 61}:
                fixture.result = {"refused": True}
                return
            assert args["terms"] == {"seconds": 60}
            requests.append(args)
        elif action == "cancel":
            cancelled.add(key)
        else:
            assert action == "status"
        fixture.result = ended if key in cancelled else pending

    app = successful_app(handle)
    if rotate:
        with pytest.raises(RuntimeError, match="Fixture mismatch"):
            asyncio.run(fixture.first_access(app, "test", keys))
        assert not requests
        return
    tickets = asyncio.run(fixture.first_access(app, "test", keys))
    assert len(requests) == 4 and requests[0] == requests[1] and requests[2] == requests[3]
    fixture = QueueFixture()
    asyncio.run(fixture.cancel_access(app, "test", tickets))
    assert cancelled == set(keys)


@pytest.mark.parametrize("operation", ["push-main", None])
def test_reviewed_grant_keeps_the_receipt_generation(operation: str | None):
    fixture = GrantFixture()
    receipt: Message = {
        "target": "lab-forgejo-user",
        "resource": "forgejo-labdev",
        "owner": str(uuid4()),
        "generation": str(uuid4()),
        "id": str(uuid4()),
        "result": {
            "state": "active",
            "use": "lease",
            "reference": str(uuid4()),
            "revision": str(uuid4()),
        },
    }
    actions: list[Message] = []

    def handle(thread: str, prompt: str) -> None:
        assert thread == "origin" and fixture.tool == grant_operations.TOOL
        fixture.verified = True
        args = fixture.params
        if not actions:
            action = GrantOperation.parse(args)
            assert action.generation == receipt["generation"]
            assert action.operation == operation and action.request == receipt["id"]
            assert action.generation in fixture.review_terms()
            assert action.generation in grant_operations.purpose(action)
            fixture.reviews += 1
            fixture.result = {"state": "pending"}
        else:
            assert args == {"action": "status", "id": actions[0]["id"]}
            fixture.result = {"state": "completed", "result": True}
        actions.append(args)

    app = successful_app(handle)
    asyncio.run(fixture.exercise(app, "origin", receipt, operation))
    assert len(actions) == 2 and fixture.reviews == 1
