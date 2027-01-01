"""App-owned, read-only binding checks from the enrolled Domain System publisher."""

import asyncio
import os
import socket
import sqlite3
import stat
from collections.abc import Callable, Generator, Iterable
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path

from domain_delegation import (
    REQUEST_LIMIT,
    Caller,
    Indeterminate,
    Invocation,
    Operation,
    Ticket,
    decode,
    dispatch,
    encode,
)
from domain_delegation.schema import Message, Refused, check, key
from domain_delegation.transport import credentials, receive

from domain_agent_server import contact
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import BindingRefused, DomainUser
from domain_agent_server.installation import BINDING, Installation
from domain_agent_server_ingress.ingress import verify_parent


@dataclass(frozen=True)
class Checks:
    installation: Installation
    db: Assignments
    user: DomainUser | None
    challenge: str | None = None

    def current(self, caller: Caller) -> str | None:
        check(self.installation.binding_enabled and caller.route == self.installation.route)
        if self.user is None or str(caller.identity) != self.user.identity:
            return None
        thread = self.db.assigned_thread(self.user.identity)
        if thread is not None and self.db.bound(thread, self.user.contact_binding, self.challenge):
            return thread
        return None

    def describe(self, caller: Caller) -> tuple[Operation, ...]:
        if not self.installation.binding_enabled:
            return ()
        return (
            Operation(
                {
                    "operation": BINDING,
                    "revision": str(self.installation.revision),
                    "description": "Verify your active thread and current contact. The receipt grants no access.",
                    "responsible": self.installation.principal,
                    "eligibility": "requestable" if self.current(caller) else "ineligible",
                    "approval": "standing",
                    "lifetime": "once",
                    "renewable": False,
                    "inputs": {},
                    "requires": [],
                }
            ),
        )

    def authorize(self, request: Invocation) -> bool:
        caller = request.ticket.caller
        return (
            caller.identity == request.consumer
            and not request.terms
            and self.current(caller) is not None
            and (request.offer,) == self.describe(caller)
        )

    def result(self, ticket: Ticket, *, create: bool) -> Message:
        thread = self.current(ticket.caller)
        if self.user is None or thread is None or self.challenge is None:
            raise Refused
        receipt = self.db.binding_check(
            str(ticket.identifier),
            self.user.identity,
            thread,
            self.user.contact_binding,
            self.challenge,
            str(self.installation.revision),
            create=create,
        )
        return {
            "operation": BINDING,
            "revision": str(self.installation.revision),
            "consumer": self.user.identity,
            "state": "active",
            "use": "binding",
            "reference": receipt,
            "deadline": None,
        }

    def request(self, request: Invocation) -> Message:
        check(self.authorize(request))
        return self.result(request.ticket, create=True)

    def status(self, ticket: Ticket) -> Message:
        return self.result(ticket, create=False)

    def cancel(self, ticket: Ticket) -> Message:
        raise Refused


async def answer(
    installation: Installation, db: Assignments, users: Iterable[DomainUser], raw: bytes
) -> bytes:
    packet = decode(raw, REQUEST_LIMIT)
    caller = Caller(installation.route, key(packet["identity"]))
    check(all(packet.get(k) == v for k, v in installation.route.envelope().items()))
    user = next((u for u in users if u.identity == str(caller.identity)), None)
    checks = Checks(installation, db, user)
    if packet["action"] in ("request", "status"):
        check(installation.binding_enabled)
        ticket = key(packet["id"])
        if packet["action"] == "request":
            (offer,) = checks.describe(caller)
            check(packet == caller.request(ticket, offer, caller.identity, {}))
        else:
            check(packet == caller.query("status", ticket))
        thread = checks.current(caller)
        if user is None or thread is None:
            raise Refused
        # No SQLite transaction spans SSH. Recheck the binding after the round trip.
        challenge = await contact.verified(user, thread)
        checks = Checks(installation, db, user, challenge)
    return dispatch(caller, checks, raw)


async def packet(peer: socket.socket, limit: int, *, owner: int) -> bytes:
    """Compare the accepted peer and the packet sender before trusting the forwarded user."""
    check(credentials(peer)[1] == owner)
    loop = asyncio.get_running_loop()
    ready = asyncio.Event()
    loop.add_reader(peer.fileno(), ready.set)
    try:
        await ready.wait()
        return receive(peer, limit, server=True)
    finally:
        loop.remove_reader(peer.fileno())


async def handle(
    installation: Installation,
    peer: socket.socket,
    db: Assignments,
    users: Iterable[DomainUser],
    verify: Callable[[], None] | None = None,
) -> None:
    if installation.inspector is not None and credentials(peer)[1] == installation.inspector:
        check(installation.inspector != installation.publisher)
        raw = await packet(peer, REQUEST_LIMIT, owner=installation.inspector)
        request = decode(raw, REQUEST_LIMIT)
        expected: Message = {
            "version": 1,
            "action": "verify-controller",
            "installation": installation.digest,
            "challenge": str(key(request["challenge"])),
        }
        check(encode(expected) == raw)
        if verify is None:
            raise Refused
        await asyncio.to_thread(verify)
        response = encode(expected | {"ready": True})
    else:
        response = await answer(
            installation,
            db,
            users,
            await packet(peer, REQUEST_LIMIT, owner=installation.publisher),
        )
    check(peer.send(response) == len(response))


def allocation(path: Path) -> None:
    verify_parent(path, os.geteuid())
    parent = path.parent.lstat()
    check(parent.st_uid == os.geteuid() and stat.S_IMODE(parent.st_mode) == 0o711)


def endpoint(path: Path) -> os.stat_result:
    info = path.lstat()
    check(stat.S_ISSOCK(info.st_mode) and info.st_uid == os.geteuid() and info.st_nlink == 1)
    return info


def health(installation: Installation, pid: int) -> None:
    allocation(installation.endpoint)
    info = endpoint(installation.endpoint)
    check(stat.S_IMODE(info.st_mode) == 0o666)
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as peer:
        peer.settimeout(2)
        peer.connect(str(installation.endpoint))
        check(credentials(peer)[:2] == (pid, os.geteuid()))
        check(os.path.samestat(info, endpoint(installation.endpoint)))


@contextmanager
def open_listener(path: Path) -> Generator[socket.socket]:
    """Controller endpoints share a protected parent. Each verifies its own caller."""
    allocation(path)
    if os.path.lexists(path):
        stale = endpoint(path)
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as probe:
            probe.setblocking(False)
            try:
                probe.connect(str(path))
            except ConnectionRefusedError:
                check(os.path.samestat(stale, endpoint(path)))
                path.unlink()
            else:
                raise Refused
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener:
        listener.setblocking(False)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        listener.bind(str(path))
        owned = endpoint(path)
        try:
            path.chmod(0o666)
            listener.listen(8)
            yield listener
        finally:
            if os.path.samestat(owned, endpoint(path)):
                path.unlink()


async def listen(
    installation: Installation,
    db: Assignments,
    users: Iterable[DomainUser],
    verify: Callable[[], None],
) -> None:
    with open_listener(installation.endpoint) as listener:
        while True:
            peer, _ = await asyncio.get_running_loop().sock_accept(listener)
            with (
                peer,
                suppress(
                    OSError,
                    KeyError,
                    TypeError,
                    ValueError,
                    sqlite3.Error,
                    BindingRefused,
                    Indeterminate,
                ),
            ):
                async with asyncio.timeout(2.5):
                    await handle(installation, peer, db, users, verify)


async def maintain(
    installation: Installation,
    db: Assignments,
    users: Iterable[DomainUser],
    verify: Callable[[], None],
) -> None:
    """A missing mount or unreachable publisher cannot take down native admission."""
    while True:
        with suppress(OSError, ValueError):
            await listen(installation, db, users, verify)
        await asyncio.sleep(3)
