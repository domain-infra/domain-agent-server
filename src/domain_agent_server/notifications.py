"""Private hosted notifications. Keep provider TLS out of the controller account."""

import asyncio
import os
import pwd
import socket
import sqlite3
import stat
from collections.abc import Awaitable, Callable
from contextlib import suppress
from pathlib import Path

from domain_config.statements import check
from domain_delegation.transport import credentials, receive
from domain_notifications.handoff import LIMIT, Dispatch
from domain_notifications.receiver import receive as receive_https
from domain_notifications.transport import Identity

from domain_agent_server import delegation
from domain_agent_server.binding import BindingRefused
from domain_agent_server.installation import Installation
from domain_agent_server_ingress.ingress import verify_parent

CONCURRENCY = 8
type Accept = Callable[[bytes], Awaitable[bytes]]


def relay(installation: Installation, body: bytes, owner: int) -> bytes:
    """The pinned controller must return the exact receipt for the single request."""
    endpoint = installation.notification_endpoint
    check(owner not in (0, os.geteuid(), installation.publisher))
    expected = Dispatch.decode(body).accepted()
    verify_parent(endpoint, owner)
    info = endpoint.lstat()
    check(info.st_mode == stat.S_IFSOCK | 0o666 and info.st_uid == owner and info.st_nlink == 1)
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as peer:
        peer.settimeout(6)
        peer.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        peer.connect(str(endpoint))
        check(credentials(peer)[1] == owner and os.path.samestat(info, endpoint.lstat()))
        check(peer.send(body) == len(body))
        check(receive(peer, LIMIT, server=False) == expected)
        check(os.path.samestat(info, endpoint.lstat()))
    return expected


def main() -> None:
    """Socket activation provides a single connection and only this provider's credentials."""
    root = Path(os.environ["CREDENTIALS_DIRECTORY"])
    installation = Installation.read(root / "installation.json")
    address = ("127.0.0.1", installation.port)
    check(os.getuid() == os.geteuid() == pwd.getpwnam(installation.account).pw_uid != 0)
    owner = pwd.getpwnam((root / "controller").read_text(encoding="ascii")).pw_uid
    identity = Identity(root / "receiver.pem", root / "receiver.key", root / "sender.pem")
    with socket.socket(fileno=0) as connection:
        check(connection.family == socket.AF_INET and connection.type == socket.SOCK_STREAM)
        check(connection.getsockname() == address and connection.getpeername()[0] == address[0])
        receive_https(
            connection,
            identity,
            f"{address[0]}:{address[1]}",
            lambda body: relay(installation, body, owner),
        )


async def handle(
    installation: Installation, peer: socket.socket, accept: Accept, owner: int
) -> None:
    """The controller checks both the connecting identity and the individual packet."""
    with peer, suppress(OSError, ValueError, KeyError, sqlite3.Error, BindingRefused):
        async with asyncio.timeout(5):
            check(owner == pwd.getpwnam(installation.account).pw_uid != 0)
            body = await delegation.packet(peer, LIMIT, owner=owner)
            receipt = await accept(body)
            check(peer.send(receipt) == len(receipt))


async def listen(
    installation: Installation, listener: socket.socket, accept: Accept, owner: int
) -> None:
    """One slow authenticated lookup must not block another assigned user."""
    loop = asyncio.get_running_loop()
    active: set[asyncio.Task[None]] = set()
    try:
        while True:
            if len(active) >= CONCURRENCY:
                await asyncio.wait(active, return_when=asyncio.FIRST_COMPLETED)
            for task in tuple(active):
                if task.done():
                    active.remove(task)
                    task.result()
            peer, _ = await loop.sock_accept(listener)
            active.add(asyncio.create_task(handle(installation, peer, accept, owner)))
    finally:
        for task in active:
            task.cancel()
        await asyncio.gather(*active, return_exceptions=True)


async def maintain(installation: Installation, accept: Accept) -> None:
    """Keep normal retrieval and native sessions independent of receiver availability."""
    while True:
        try:
            owner = pwd.getpwnam(installation.account).pw_uid
        except KeyError:
            # The adapter is optional on an unenrolled host.
            await asyncio.sleep(30)
            continue
        with suppress(OSError, ValueError):
            check(owner not in (0, os.geteuid(), installation.publisher))
            with delegation.open_listener(installation.notification_endpoint) as listener:
                await listen(installation, listener, accept, owner)
        await asyncio.sleep(3)
