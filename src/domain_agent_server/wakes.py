"""Pull only context-only wakes for the authorized domain user."""

import asyncio
import time
from dataclasses import dataclass, replace
from uuid import UUID, uuid5

from domain_agent_server.assignments import identifier
from domain_agent_server.binding import BindingRefused, DomainUser, WakeCommand, reference
from domain_agent_server.stock import Message, ProtocolError, frame, mapping

INSTRUCTION = "Resume from the latest thread context."


def hosted(user: DomainUser, challenge: str) -> DomainUser:
    """Use the System v1 queue for this specific verified contact version."""
    if user.wake_binding is not None:
        raise BindingRefused
    grant = uuid5(UUID(user.contact_binding), "wake/" + reference(challenge))
    return replace(user, wake_binding=str(grant))


@dataclass(frozen=True)
class Request:
    key: str
    due: int
    expires: int

    def valid(self, now: int) -> bool:
        return self.due <= now < self.expires <= self.due + 86400


def parse(user: DomainUser, command: WakeCommand, response: Message, now: int) -> Request | None:
    if (
        not user.wake_binding
        or set(response) != {"version", "identity", "binding", "wake"}
        or type(response["version"]) is not int
        or response["version"] != 1
        or response["identity"] != user.identity
        or response["binding"] != user.wake_binding
    ):
        raise BindingRefused
    if command.action == "next" and response["wake"] is None:
        return None
    item = mapping(response["wake"])
    states = {"next": ("queued", "claimed"), "claim": ("claimed",), "ack": ("acknowledged",)}
    if (
        set(item) != {"request", "due", "expires", "state"}
        or item["state"] not in states[command.action]
    ):
        raise BindingRefused
    due, expires = item["due"], item["expires"]
    if type(due) is not int or type(expires) is not int:
        raise BindingRefused
    request = Request(identifier(item["request"]), due, expires)
    if not request.valid(now) or (command.key is not None and request.key != command.key):
        raise BindingRefused
    return request


async def query(user: DomainUser, command: WakeCommand) -> Request | None:
    try:
        async with asyncio.timeout(15), user.connect(operation=command) as (reader, _):
            line = await reader.readline()
            if len(line) > 1024:
                raise BindingRefused
            return parse(user, command, frame(line), int(time.time()))
    except (OSError, TimeoutError, ProtocolError, ValueError):
        raise BindingRefused from None
