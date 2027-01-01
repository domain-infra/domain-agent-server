"""A private System contact exchange. Only an opaque challenge ID enters stock."""

import asyncio
import json
import re
import time
from collections.abc import Callable

from domain_agent_server import review
from domain_agent_server.binding import BindingRefused, DomainUser, reference
from domain_agent_server.models import Choice
from domain_agent_server.server import Channel
from domain_agent_server.stock import Message, ProtocolError, frame, mapping

LIMIT = 2048


def scope(user: DomainUser) -> Message:
    return {
        "version": 1,
        "identity": reference(user.identity),
        "binding": reference(user.contact_binding),
    }


async def send(writer: asyncio.StreamWriter, packet: Message) -> None:
    data = json.dumps(packet, separators=(",", ":"), allow_nan=False).encode("ascii") + b"\n"
    if len(data) > LIMIT:
        raise BindingRefused
    writer.write(data)
    await writer.drain()


async def receive(reader: asyncio.StreamReader) -> Message:
    data = await reader.readline()
    if len(data) > LIMIT or not data.isascii():
        raise BindingRefused
    reply = frame(data)
    if type(reply.get("version")) is not int or reply["version"] != 1:
        raise BindingRefused
    return reply


async def request(user: DomainUser, packet: Message) -> Message:
    try:
        async with asyncio.timeout(55), user.setup() as (reader, writer):
            await send(writer, packet)
            return await receive(reader)
    except (OSError, ValueError, TimeoutError):
        raise BindingRefused from None


async def available(user: DomainUser) -> None:
    packet = dict(scope(user), action="available")
    if await request(user, packet) != packet:
        raise BindingRefused


async def replacement(user: DomainUser, thread: str, previous: str) -> None:
    """Require the System owner's exact, still pending retirement grant."""
    packet = dict(
        scope(user), action="replacement", thread=reference(thread), previous=reference(previous)
    )
    if await request(user, packet) != packet:
        raise BindingRefused


async def require_pending(user: DomainUser, thread: str) -> None:
    base = dict(scope(user), thread=reference(thread))
    if await request(user, dict(base, action="status")) != dict(base, action="pending"):
        raise BindingRefused


async def verified(user: DomainUser, thread: str) -> str:
    base = dict(scope(user), thread=reference(thread))
    reply = await request(user, dict(base, action="status"))
    challenge = reference(reply.pop("challenge", None))
    if reply != dict(base, action="verified"):
        raise BindingRefused
    return challenge


async def acknowledge(channel: Channel, thread: str, choice: Choice, challenge: str) -> str:
    """Require a single matching answer from the scoped, tool-free verification turn."""
    expected = "Acknowledged " + reference(challenge)
    accepted = False

    def observe(item: Message) -> None:
        nonlocal accepted
        if item.get("type") in ("userMessage", "reasoning"):
            return
        if accepted or item.get("type") != "agentMessage" or item.get("text") != expected:
            raise ProtocolError
        accepted = True

    await channel.require_no_mcp(thread)
    started = await channel.call(
        "turn/start",
        {
            "threadId": thread,
            "input": [
                {"type": "text", "text": "Contact verification. Reply only with " + expected}
            ],
            "environments": [],
            **choice.settings(),
            **review.settings(),
            "sandboxPolicy": {"type": "readOnly", "networkAccess": False},
        },
    )
    turn = reference(mapping(started.get("turn")).get("id"))
    report = await channel.completed(thread, turn, timeout=90, on_item=observe)
    if (
        not accepted
        or report.get("id") != turn
        or report.get("status") != "completed"
        or report.get("error") is not None
    ):
        raise BindingRefused
    return turn


async def enroll(
    user: DomainUser,
    channel: Channel,
    thread: str,
    choice: Choice,
    record: Callable[[str, str], None],
) -> str:
    """Record completion before the one private acknowledgment. Never retry a turn."""
    base = dict(scope(user), thread=reference(thread))
    try:
        async with asyncio.timeout(180), user.setup() as (reader, writer):
            await send(writer, dict(base, action="register"))
            packet = await receive(reader)
            proof = packet.pop("proof", None)
            expires = packet.pop("expires", None)
            version = reference(packet.pop("challenge", None))
            if (
                packet != dict(base, action="verify")
                or not isinstance(proof, str)
                or not re.fullmatch("[0-9a-f]{64}", proof)
                or type(expires) is not int
                or not time.time() < expires <= int(time.time()) + 300
            ):
                raise BindingRefused
            turn = await acknowledge(channel, thread, choice, version)
            if time.time() >= expires:
                raise BindingRefused
            record(version, turn)
            receipt = dict(base, challenge=version, turn=turn)
            await send(writer, dict(receipt, action="ack", proof=proof))
            if await receive(reader) != dict(receipt, action="verified"):
                raise BindingRefused
            return version
    except (OSError, ValueError, TimeoutError):
        raise BindingRefused from None
