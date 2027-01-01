"""Private controller requests to the System hosting publisher. Never a client operation."""

import asyncio
import re
import select
import socket
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass

from domain_delegation import Indeterminate, decode, encode
from domain_delegation.schema import Message, check, key, natural

from domain_agent_server import delegation
from domain_agent_server.installation import Installation
from domain_agent_server.publication import enrollment

LIMIT = 2048


class AtCapacity(Exception):
    """The System has no free assignment for this hosting grant."""


@dataclass(frozen=True, slots=True, repr=False)
class Reservation:
    thread: str
    identity: str
    login: str
    binding: str
    setup_until: int | None

    @classmethod
    def read(cls, thread: str, reply: Message) -> "Reservation":
        check(natural(reply["version"]) == 1)
        if reply.keys() == {"version", "error"}:
            if reply["error"] == "at_capacity":
                raise AtCapacity
            if reply["error"] == "refused":
                raise Rejected
            # Includes publication_pending. The reservation may already exist.
            raise Indeterminate
        check(reply.keys() == {"version", "thread", "identity", "login", "binding", "setup_until"})
        check(reply["thread"] == thread)
        identity, binding = str(key(reply["identity"])), str(key(reply["binding"]))
        check(len({thread, identity, binding}) == 3)
        login = reply["login"]
        if not isinstance(login, str) or not re.fullmatch("[a-z][a-z0-9_-]{0,30}", login):
            raise Indeterminate
        until = reply["setup_until"]
        return cls(thread, identity, login, binding, None if until is None else natural(until))


class Issuer:
    """One connection and one reply per operation. Only the caller can request readback."""

    def __init__(self, installation: Installation, listener: socket.socket):
        self.installation = installation
        self._listener = listener
        self._lock = asyncio.Lock()

    async def wait_for_peer(self, stop: asyncio.Event) -> bool:
        """Wait outside the creation lock. Only the exchange authenticates the peer."""
        poll = select.poll()
        poll.register(self._listener, select.POLLIN)
        while not stop.is_set():
            if not self._lock.locked() and poll.poll(0):
                return True
            try:
                await asyncio.wait_for(stop.wait(), timeout=0.25)
            except TimeoutError:
                continue
        return False

    async def reserve(
        self, *, request: str, thread: str, parent: str | None, setup_key: str, login_key: str
    ) -> Reservation:
        key(request)
        key(thread)
        if parent is not None:
            key(parent)
            check(parent != thread)
        enrollment([setup_key, login_key])
        return await self._exchange(
            thread,
            {
                "version": 1,
                "action": "reserve",
                "thread": thread,
                "request": request,
                "parent": parent,
                "setup_key": setup_key,
                "login_key": login_key,
            },
        )

    async def reopen(self, thread: str) -> Reservation:
        key(thread)
        return await self._exchange(thread, {"version": 1, "action": "reopen", "thread": thread})

    async def retired(self, request: str, thread: str, identity: str, binding: str) -> bool:
        """A withdrawn login, missed deadline or missing publisher is not a receipt."""
        for value in (request, thread, identity, binding):
            key(value)
        query: Message = {
            "version": 1,
            "action": "retirement",
            "thread": thread,
            "request": request,
        }
        try:
            raw = await self._call(encode(query, LIMIT))
            result = decode(raw, LIMIT)
        except (OSError, ValueError, TypeError):
            raise Indeterminate from None
        return type(result.get("version")) is int and result == {
            "version": 1,
            "state": "retired",
            "request": request,
            "thread": thread,
            "identity": identity,
            "binding": binding,
        }

    async def _call(self, wire: bytes) -> bytes:
        async with asyncio.timeout(15), self._lock:
            while True:
                peer, _ = await asyncio.get_running_loop().sock_accept(self._listener)
                with peer:
                    # Reject unrelated users, retired generations and closed idle
                    # connections before sending any part of the operation.
                    try:
                        async with asyncio.timeout(1):
                            hello = await delegation.packet(
                                peer, LIMIT, owner=self.installation.publisher
                            )
                            check(hello == encode(self.installation.route.envelope(), LIMIT))
                    except (OSError, ValueError):
                        await asyncio.sleep(0)
                        continue
                    check(peer.send(wire) == len(wire))
                    return await delegation.packet(peer, LIMIT, owner=self.installation.publisher)

    async def _exchange(self, thread: str, query: Message) -> Reservation:
        wire = encode(query, LIMIT)
        try:
            reply = decode(await self._call(wire), LIMIT)
            return Reservation.read(thread, reply)
        except (OSError, KeyError, TypeError, ValueError):
            raise Indeterminate from None


class Rejected(Exception):
    """The authenticated issuer explicitly refused this request."""


@contextmanager
def listen(installation: Installation) -> Generator[Issuer]:
    with delegation.open_listener(installation.endpoint.with_name("hosting.sock")) as listener:
        yield Issuer(installation, listener)
