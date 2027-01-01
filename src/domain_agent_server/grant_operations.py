"""Operations against an active self-service lease, including explicit release."""

import time

from domain_agent_server import access
from domain_agent_server.binding import AccessCommand, BindingRefused, DomainUser, GrantOperation
from domain_agent_server.stock import Message, ProtocolError, mapping

TOOL = "domain_operation"


def specification() -> Message:
    return {
        "type": "function",
        "name": TOOL,
        "description": (
            "Submit a named operation or release a lease from an active domain_access status. "
            "Copy the target, owner, generation, resource, original request UUID, revision and lease "
            "reference. Use a new operation id. Finish the turn for automatic review. "
            "Check status with only that id on a later turn. A pending or unconfirmed operation "
            "may have effects. Never replay it. Check domain_access status after release."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["submit", "release", "status"]},
                "id": {"type": "string", "description": "Unique operation UUID."},
                "target": {"type": "string"},
                "owner": {"type": "string"},
                "generation": {
                    "type": "string",
                    "description": "Enrolled publisher generation UUID.",
                },
                "resource": {"type": "string"},
                "request": {"type": "string", "description": "Original domain_access request id."},
                "revision": {"type": "string", "description": "Granted policy revision."},
                "lease": {"type": "string", "description": "Active lease reference."},
                "operation": {
                    "type": "string",
                    "description": "Named owner operation for submit only.",
                },
            },
            "required": ["action", "id"],
            "additionalProperties": False,
        },
    }


def purpose(action: GrantOperation) -> str:
    effect = (
        "Release the lease"
        if action.operation is None
        else f"Run the owner's named operation {action.operation}"
    )
    return (
        f"{effect} for {action.target} ({action.resource}). "
        f"Grantor {action.owner}, generation {action.generation}, request {action.request}, policy revision {action.revision}."
    )


async def require_active(user: DomainUser, action: GrantOperation) -> None:
    """Recheck the signed-in user's exact grant after review. The owner checks again on use."""
    args: Message = {
        "action": "status",
        "target": action.target,
        "owner": action.owner,
        "generation": action.generation,
        "id": action.request,
    }
    status = access.project(user, args, await user.exchange(AccessCommand(args)))
    result = mapping(status["result"])
    deadline = result["deadline"]
    if (
        status["resource"] != action.resource
        or result["operation"] != "lease"
        or result["state"] != "active"
        or result["use"] != "lease"
        or result["reference"] != action.lease
        or result["revision"] != action.revision
        or type(deadline) is not int
        or deadline <= time.time()
    ):
        raise BindingRefused


async def execute(user: DomainUser, action: GrantOperation) -> bool:
    reply = await user.exchange(action)
    expected: Message = {
        "version": 1,
        "identity": user.identity,
        "resource": action.resource,
        "id": action.lease,
    }
    if type(reply.get("version")) is not int:
        raise ProtocolError
    if action.operation is None:
        # The owner can acknowledge the fence before retirement finishes.
        state, position, deadline = (reply.get(k) for k in ("state", "position", "deadline"))
        if (
            state not in ("reclaiming", "released")
            or type(position) is not int
            or position < 0
            or type(deadline) is not int
            or deadline < 0
            or reply
            != {
                **expected,
                "command": "lease",
                "action": "release",
                "state": state,
                "position": position,
                "deadline": deadline,
            }
        ):
            raise ProtocolError
        return True
    result = reply.get("result")
    if type(result) is not bool or reply != {
        **expected,
        "command": "admin",
        "action": "run",
        "operation": action.operation,
        "result": result,
    }:
        raise ProtocolError
    return result
