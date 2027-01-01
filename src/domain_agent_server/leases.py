"""Expose only checked binding metadata and lease receipts to the assigned thread."""

import json
from typing import cast
from uuid import UUID

from domain_agent_server.assignments import identifier
from domain_agent_server.binding import BindingRefused, DomainUser, WorkspaceStatus, reference
from domain_agent_server.files import FileRefused, admitted
from domain_agent_server.lease_command import RESOURCE, TOOL, LeaseCommand
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import Message, ProtocolError, mapping

_STATES = (
    "queued",
    "pending",
    "offered",
    "provisioning",
    "active",
    "reclaiming",
    "released",
    "cancelled",
    "expired",
    "denied",
    "revoked",
)


def names(value: object) -> list[str]:
    if not isinstance(value, list) or len(cast(list[object], value)) > 64:
        raise ProtocolError
    items = cast(list[object], value)
    if any(not isinstance(x, str) or not RESOURCE.fullmatch(x) for x in items) or len(
        set(items)
    ) != len(items):
        raise ProtocolError
    return cast(list[str], items)


def project(user: DomainUser, query: LeaseCommand | WorkspaceStatus, reply: Message) -> Message:
    if type(reply.get("version")) is not int or reply["version"] != 1:
        raise ProtocolError
    if isinstance(query, LeaseCommand) and query.action == "list":
        if set(reply) != {"version", "resources"}:
            raise ProtocolError
        return {"resources": [r for r in names(reply["resources"]) if r in user.lease_resources]}
    if isinstance(query, WorkspaceStatus):
        command, action, request = "lease", "status", query.request
    else:
        command, action = query.route
        request = query.id
    expected = {
        "identity": user.identity,
        "resource": query.resource,
        "command": command,
        "action": action,
    }
    if any(reply.get(k) != v for k, v in expected.items()):
        raise ProtocolError
    common = set(expected) | {"version"}
    if command == "binding":
        if (
            set(reply) != common | {"approval", "grant", "operations"}
            or type(reply["approval"]) is not bool
        ):
            raise ProtocolError
        identifier(reply["grant"])
        return {
            "resource": query.resource,
            "approval": reply["approval"],
            "operations": names(reply["operations"]),
        }
    fields = common | {"id", "state", "deadline", "position"}
    states = _STATES
    workspace = isinstance(query, WorkspaceStatus)
    if workspace:
        states += ("approved", "blocked")
        if reply.get("state") == "offered":
            fields.add("offer")
    if set(reply) != fields or reply["id"] != request or reply["state"] not in states:
        raise ProtocolError
    for field in ("position", "deadline"):
        value = reply[field]
        if type(value) is not int or not 0 <= value < 2**63:
            raise ProtocolError
    result = {k: reply[k] for k in ("resource", "id", "state", "position", "deadline")}
    if workspace:
        if (reply["state"] == "queued") != (reply["position"] != 0):
            raise ProtocolError
        if "offer" in reply:
            offer = reference(reply["offer"])
            if UUID(offer).version != 4 or not reply["deadline"]:
                raise ProtocolError
            result["offer"] = offer
    return result


async def query(user: DomainUser, op: LeaseCommand) -> Message:
    """The remote process must wait until this connection's identity has been verified."""
    return project(user, op, await user.exchange(op))


async def answer(user: DomainUser, rules: Redactor, params: Message) -> Message:
    if params.get("tool") != TOOL or params.get("namespace") is not None:
        raise ProtocolError
    try:
        args = mapping(params.get("arguments"))
        if not user.lease_resources or any(v is None for v in args.values()):
            raise BindingRefused
        if args.keys() - {"action", "resource", "id", "seconds", "until"}:
            raise BindingRefused
        action, resource, key = args.get("action"), args.get("resource"), args.get("id")
        seconds, until = args.get("seconds"), args.get("until")
        if (
            not isinstance(action, str)
            or (resource is not None and not isinstance(resource, str))
            or (key is not None and not isinstance(key, str))
        ):
            raise BindingRefused
        if (seconds is not None and type(seconds) is not int) or (
            until is not None and type(until) is not int
        ):
            raise BindingRefused
        op = LeaseCommand(action, resource, key, seconds, until)
        op.command(user.lease_resources)
        data = await query(user, op)
        text = admitted(json.dumps(data, separators=(",", ":")).encode("ascii"), rules).decode(
            "ascii"
        )
    except (
        BindingRefused,
        ProtocolError,
        OSError,
        TimeoutError,
        FileRefused,
        TypeError,
        ValueError,
    ):
        return {
            "success": False,
            "contentItems": [{"type": "inputText", "text": "LEASE_UNAVAILABLE"}],
        }
    return {"success": True, "contentItems": [{"type": "inputText", "text": text}]}
