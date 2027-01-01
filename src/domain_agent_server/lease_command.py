"""The subset of version 1 Domain CLI operations available to a stock thread."""

import re
from dataclasses import dataclass
from uuid import UUID

from domain_agent_server.stock import Message

TOOL = "domain_lease"
RESOURCE = re.compile(r"[a-z][a-z0-9-]{0,47}")
ACTIONS = ("list", "binding", "request", "status", "claim", "renew", "cancel", "release")


def specification() -> Message:
    return {
        "type": "function",
        "name": TOOL,
        "description": (
            "List configured resources or inspect a binding. For a lease, choose a new request "
            "UUID and duration in seconds. Reuse that ID to check status, claim an offer, "
            "renew to an absolute UTC timestamp, cancel a wait or release. "
            "After an uncertain operation check status before taking further action. "
            "Owner approval and command review are separate."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": list(ACTIONS)},
                "resource": {"type": "string", "description": "Required except for list."},
                "id": {"type": "string", "description": "Request UUID for lease actions only."},
                "seconds": {"type": "integer", "description": "Duration for request only."},
                "until": {"type": "integer", "description": "UTC epoch seconds for renew only."},
            },
            "required": ["action"],
            "additionalProperties": False,
        },
    }


@dataclass(frozen=True)
class LeaseCommand:
    action: str
    resource: str | None = None
    id: str | None = None
    seconds: int | None = None
    until: int | None = None

    @property
    def route(self) -> tuple[str, str]:
        if self.action == "list":
            return "binding", "list"
        if self.action == "binding":
            return "binding", "status"
        return "lease", self.action

    def command(self, resources: tuple[str, ...]) -> str:
        """Only fixed tokens, enrolled names, canonical UUIDs and positive integers."""
        if not resources or type(self.action) is not str or self.action not in ACTIONS:
            raise ValueError
        command, action = self.route
        parts = ["/usr/local/bin/domain", "--require-version", "1", command, action]
        if (self.action == "list") != (self.resource is None):
            raise ValueError
        if self.resource is not None:
            if (
                type(self.resource) is not str
                or not RESOURCE.fullmatch(self.resource)
                or self.resource not in resources
            ):
                raise ValueError
            parts.extend(("--resource", self.resource))
        if (command == "lease") != (self.id is not None):
            raise ValueError
        if self.id is not None:
            if type(self.id) is not str or str(UUID(self.id)) != self.id:
                raise ValueError
            parts.extend(("--id", self.id))
        for verb, option, value in (
            ("request", "--seconds", self.seconds),
            ("renew", "--until", self.until),
        ):
            if (action == verb) != (value is not None):
                raise ValueError
            if value is not None:
                if type(value) is not int or not 0 < value < 2**63:
                    raise ValueError
                parts.extend((option, str(value)))
        return " ".join(parts)
