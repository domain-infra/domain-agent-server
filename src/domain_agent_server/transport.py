"""Bounded native WebSockets on an app-owned Unix socket, one login per listener."""

import asyncio
import logging
import os
import socket
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from http import HTTPStatus
from pathlib import Path
from typing import cast

from websockets.asyncio.server import ServerConnection, unix_serve
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request, Response

from domain_agent_server.native import Client, Session
from domain_agent_server.stock import FRAME_LIMIT, ProtocolError
from domain_agent_server_ingress.ingress import peer_uid, verify_parent, verify_path

MAX_SESSIONS = 8
MAX_REQUESTS_PER_SESSION = 8
MAX_REQUESTS = MAX_SESSIONS * MAX_REQUESTS_PER_SESSION
INITIALIZE_TIMEOUT = 300
PING_INTERVAL = 20
PING_TIMEOUT = 20


async def _exchange(
    connection: ServerConnection, session: Session, pending: set[asyncio.Task[None]]
) -> None:
    """Detach the socket promptly. The listener owns outstanding dispatches."""
    initialize_by = asyncio.get_running_loop().time() + INITIALIZE_TIMEOUT
    outbox: asyncio.Queue[str] = asyncio.Queue(32)
    queued = 0
    disconnected = False
    jobs: set[asyncio.Task[None]] = set()

    def publish(frame: str) -> None:
        nonlocal queued
        if disconnected:
            return
        size = len(frame.encode())
        if queued + size > 4 * FRAME_LIMIT or outbox.full():
            # The socket must close on loss. Do not cancel the command.
            connection.transport.abort()
            return
        outbox.put_nowait(frame)
        queued += size

    async def send() -> None:
        nonlocal queued
        try:
            while True:
                frame = await outbox.get()
                async with asyncio.timeout(10):
                    await connection.send(frame)
                queued -= len(frame.encode())
        except (TimeoutError, ConnectionClosed):
            connection.transport.abort()

    async def dispatch(raw: str | bytes) -> None:
        try:
            await session.dispatch(raw, publish)
        except ProtocolError:
            await connection.close(1008)
        except Exception:
            await connection.close(1011)

    def finished(task: asyncio.Task[None]) -> None:
        jobs.discard(task)
        pending.discard(task)
        if not task.cancelled():
            # Never let an exception closing a failed peer reach the global logger.
            task.exception()

    writer = asyncio.create_task(send())
    try:
        while True:
            # A healthy observer may send no RPCs for the entire turn.
            if session.started:
                raw = await connection.recv()
            else:
                async with asyncio.timeout_at(initialize_by):
                    raw = await connection.recv()
            if len(jobs) >= MAX_REQUESTS_PER_SESSION or len(pending) >= MAX_REQUESTS:
                await connection.close(1013)
                return
            task = asyncio.create_task(dispatch(raw))
            jobs.add(task)
            pending.add(task)
            task.add_done_callback(finished)
            await asyncio.sleep(0)
    except ConnectionClosed:
        pass
    except TimeoutError:
        await connection.close(1008)
    finally:
        disconnected = True
        session.close()
        writer.cancel()
        with suppress(asyncio.CancelledError):
            await writer
        while not outbox.empty():
            outbox.get_nowait()


class Connections:
    """Bound live sessions and all unfinished requests for one listener."""

    def __init__(self, client: Client):
        self._client = client
        self._active = 0
        self._pending: set[asyncio.Task[None]] = set()

    async def handle(self, connection: ServerConnection) -> None:
        if self._active >= MAX_SESSIONS:
            await connection.close(1013)
            return
        self._active += 1
        try:
            await _exchange(connection, Session(self._client), self._pending)
        finally:
            self._active -= 1

    async def drain(self) -> None:
        """Called only after accepting new connections and dispatches has stopped."""
        if self._pending:
            await asyncio.wait(self._pending)


@asynccontextmanager
async def listen(path: Path, login: int, client: Client) -> AsyncGenerator[None, None]:
    owner = os.geteuid()
    if not owner or type(login) is not int or login <= 0 or owner == login:
        raise ValueError("Separate unprivileged SSH login required")
    verify_parent(path, owner)
    # Never forward HTTP diagnostics, raw frames or close reasons into global logging.
    logger = logging.Logger("client")
    logger.addHandler(logging.NullHandler())
    logger.propagate = False
    connections = Connections(client)

    def authorize(connection: ServerConnection, request: Request) -> Response | None:
        peer = cast(socket.socket, connection.transport.get_extra_info("socket"))
        if request.path != "/" or peer_uid(peer) != login:
            return connection.respond(HTTPStatus.FORBIDDEN, "Refused")
        return None

    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(path))
        identity = path.lstat()
        try:
            path.chmod(0o660)
            verify_path(path, owner)
            server = await unix_serve(
                connections.handle,
                sock=listener,
                process_request=authorize,
                origins=[None],
                server_header=None,
                compression=None,
                logger=logger,
                open_timeout=5,
                ping_interval=PING_INTERVAL,
                ping_timeout=PING_TIMEOUT,
                close_timeout=3,
                max_size=FRAME_LIMIT,
                max_queue=4,
                write_limit=65536,
            )
            try:
                async with server:
                    yield
            finally:
                # The server closes sockets and joins handlers before this drain.
                # Keep the controller, stock channel and stores alive until it ends.
                await connections.drain()
        finally:
            try:
                current = path.lstat()
            except FileNotFoundError:
                pass
            else:
                if os.path.samestat(identity, current):
                    path.unlink()
