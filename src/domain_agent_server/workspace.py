"""Use personal Development Workspaces and verify saved SSH connections."""

import json

from domain_agent_server import access, leases
from domain_agent_server.binding import (
    AccessCommand,
    BindingRefused,
    ConnectionChanged,
    DomainUser,
    OwnerRefused,
    WorkspaceCheck,
    WorkspaceSession,
    WorkspaceStatus,
    adapter,
    reference,
)
from domain_agent_server.files import FileRefused, admitted
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import Message, ProtocolError, mapping

TOOL = "domain_workspace_check"
LEASE_TOOL = "domain_workspace"


def lease_specification() -> Message:
    return {
        "type": "function",
        "name": LEASE_TOOL,
        "description": (
            "Use your personal Development Workspace after domain_access. Keep the original "
            "target, owner, publisher generation and request id. Use status without offer to "
            "check the queue and get the current offer. Claim that offer once. Wait for active "
            "status, then connect with the same offer for a pinned SSH command. Recheck with "
            "connect after a wait. Use release with that offer to end the lease. On "
            "WORKSPACE_OUTCOME_UNKNOWN check status before continuing. Never replay a claim."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["status", "claim", "connect", "release"]},
                **{key: {"type": "string"} for key in ("target", "owner", "generation", "id")},
                "offer": {
                    "type": "string",
                    "description": "Exact allocation UUID from offered status. Required except for status.",
                },
            },
            "required": ["action", "target", "owner", "generation", "id"],
            "additionalProperties": False,
        },
    }


def session_reply(
    user: DomainUser, op: WorkspaceSession, resource: str, reply: Message
) -> Message:
    """Return a fixed OpenSSH invocation only after a matching installed CLI receipt."""
    expected: Message = {
        "command": "workspace",
        "action": op.action,
        "version": 1,
        "identity": user.identity,
        "target": op.target,
        "owner": op.owner,
        "generation": op.generation,
        "resource": resource,
        "id": op.request,
        "offer": op.offer,
    }
    fields = expected.keys() | {"state", "deadline"}
    if op.action == "connect":
        fields.add("directory")
    if (
        reply.keys() != fields
        or type(reply["version"]) is not int
        or any(reply[key] != value for key, value in expected.items())
    ):
        raise ProtocolError
    states = {
        "claim": ("provisioning", "active"),
        "connect": ("active",),
        "release": ("reclaiming", "released"),
    }
    deadline = reply["deadline"]
    if (
        reply["state"] not in states[op.action]
        or type(deadline) is not int
        or not 0 <= deadline < 2**63
        or (deadline == 0) != (op.action == "release")
    ):
        raise ProtocolError
    result: Message = {
        "resource": resource,
        "id": op.request,
        "offer": op.offer,
        "state": reply["state"],
        "deadline": deadline,
    }
    if op.action == "connect":
        directory = op.directory(user.identity)
        if reply["directory"] != directory:
            raise ProtocolError
        base = user.home / directory
        result["ssh"] = (
            f"ssh -F {base}/access/config -o IdentityAgent={base}/agent "
            f"-i {base}/client.pub workspace"
        )
    return result


async def status(user: DomainUser, args: Message, rules: Redactor) -> Message:
    """Resolve the resource from the caller's original access ticket."""
    if (
        args.keys() != {"action", "target", "owner", "generation", "id"}
        or args["action"] != "status"
    ):
        raise BindingRefused
    ticket = AccessCommand(args)
    ticket.command()
    route = access.project(user, args, await user.exchange(ticket))
    resource = adapter(route["resource"])
    admitted(resource.encode("ascii"), rules)
    query = WorkspaceStatus(resource, reference(args["id"]))
    result = leases.project(user, query, await user.exchange(query))
    # A resource can be reassigned while the second CLI call is in flight.
    current = access.project(user, args, await user.exchange(ticket))
    if current != route:
        raise BindingRefused
    if (
        result["state"] in ("offered", "queued")
        and mapping(current["result"])["state"] != "approved"
    ):
        raise BindingRefused
    return result


def specification() -> Message:
    return {
        "type": "function",
        "name": TOOL,
        "description": (
            "After a wait, check an existing Development System SSH connection before reuse. "
            "Use the original lease request id, allocation generation (not publisher generation), "
            "resource and directory name in your domain home. No login, renewal or repair. "
            "Stop on failure and reconcile with the owner before proceeding."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                k: {"type": "string"} for k in ("resource", "id", "generation", "directory")
            },
            "required": ["resource", "id", "generation", "directory"],
            "additionalProperties": False,
        },
    }


def parse(args: Message) -> WorkspaceCheck:
    if args.keys() != {"resource", "id", "generation", "directory"}:
        raise BindingRefused
    directory = args["directory"]
    if not isinstance(directory, str):
        raise BindingRefused
    return WorkspaceCheck(
        adapter(args["resource"]), reference(args["id"]), reference(args["generation"]), directory
    )


def project(user: DomainUser, op: WorkspaceCheck, reply: Message) -> Message:
    deadline = reply.get("deadline")
    if (
        type(deadline) is not int
        or not 0 < deadline < 2**63
        or type(reply.get("version")) is not int
        or reply.get("verified") is not True
        or reply
        != {
            "version": 1,
            "identity": user.identity,
            "command": "lease",
            "action": "ssh",
            "resource": op.resource,
            "id": op.request,
            "generation": op.generation,
            "deadline": deadline,
            "verified": True,
        }
    ):
        raise ProtocolError
    return {"verified": True, "generation": op.generation, "deadline": deadline}


async def answer(user: DomainUser, rules: Redactor, params: Message) -> Message:
    if params.get("tool") not in (TOOL, LEASE_TOOL) or params.get("namespace") is not None:
        raise ProtocolError
    mutating = False
    try:
        args = mapping(params.get("arguments"))
        if params["tool"] == LEASE_TOOL and args.get("action") != "status":
            session = WorkspaceSession.parse(args)
            session.command()
            lookup = {k: v for k, v in args.items() if k != "offer"} | {"action": "status"}
            ticket = AccessCommand(lookup)
            ticket.command()
            route = access.project(user, lookup, await user.exchange(ticket))
            resource = adapter(route["resource"])
            admitted(resource.encode("ascii"), rules)
            mutating = session.action in ("claim", "release")
            data = session_reply(user, session, resource, await user.exchange(session))
        elif params["tool"] == LEASE_TOOL:
            data = await status(user, args, rules)
        else:
            op = parse(args)
            admitted(op.directory.encode("ascii"), rules)
            data = project(user, op, await user.exchange(op))
        text = admitted(json.dumps(data, separators=(",", ":")).encode("ascii"), rules).decode(
            "ascii"
        )
    except ConnectionChanged:
        text = "WORKSPACE_CHANGED"
    except OwnerRefused:
        text = "WORKSPACE_REFUSED"
    except (
        BindingRefused,
        ProtocolError,
        FileRefused,
        KeyError,
        ValueError,
        TypeError,
        OSError,
        RecursionError,
    ):
        text = "WORKSPACE_OUTCOME_UNKNOWN" if mutating else "WORKSPACE_UNAVAILABLE"
    else:
        return {"success": True, "contentItems": [{"type": "inputText", "text": text}]}
    return {"success": False, "contentItems": [{"type": "inputText", "text": text}]}
