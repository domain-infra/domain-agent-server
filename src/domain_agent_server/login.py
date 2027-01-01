"""Owner-installed SSH client contract. The model cannot select a path or login."""

import re
from dataclasses import dataclass
from uuid import UUID

from domain_agent_server.lease_command import RESOURCE


@dataclass(frozen=True)
class Login:
    resource: str
    client: str
    operations: tuple[tuple[str, str], ...]

    def __post_init__(self) -> None:
        if (
            not RESOURCE.fullmatch(self.resource)
            or not re.fullmatch(r"/opt/(?:[a-zA-Z0-9_-]+/)+[a-zA-Z0-9_-]+\.py", self.client)
            or not 1 <= len(self.operations) <= 32
            or len(dict(self.operations)) != len(self.operations)
            or any(
                not RESOURCE.fullmatch(name)
                or not purpose.isprintable()
                or not purpose.strip()
                or len(purpose) > 300
                for name, purpose in self.operations
            )
        ):
            raise ValueError


@dataclass(frozen=True)
class Action:
    lease: str
    operation: str

    def command(self, route: Login | None) -> str:
        if (
            not route
            or self.operation not in dict(route.operations)
            or str(UUID(self.lease)) != self.lease
        ):
            raise ValueError
        return f"/usr/bin/python3 -IB {route.client} {self.lease} {self.operation}"
