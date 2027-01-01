"""One proposed owner operation. Review it on the originating thread after the turn."""

from domain_agent_server.binding import DomainUser
from domain_agent_server.login import Action
from domain_agent_server.stock import Message, ProtocolError

TOOL = "domain_ssh"


def specification() -> Message:
    return {
        "name": TOOL,
        "type": "function",
        "description": (
            "Propose one named operation on an active SSH lease. Supply a new request UUID, "
            "resource, lease UUID and operation. Keep the lease active. Finish the turn for "
            "automatic review. Pending is not success. On a later turn or self-wake use "
            "status with only the request ID. Never retry an unconfirmed operation."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["submit", "status"]},
                "id": {"type": "string", "description": "Unique operation request UUID."},
                "lease": {"type": "string"},
                "resource": {"type": "string"},
                "operation": {"type": "string"},
            },
            "required": ["action", "id"],
            "additionalProperties": False,
        },
    }


async def execute(user: DomainUser, action: Action) -> bool:
    """The owner issues the login and enforces the active allocation on every use."""
    data = await user.exchange(action)
    if (
        set(data) != {"version", "operation", "result"}
        or type(data["version"]) is not int
        or data["version"] != 1
        or data["operation"] != action.operation
        or type(data["result"]) is not bool
    ):
        raise ProtocolError
    return data["result"]
