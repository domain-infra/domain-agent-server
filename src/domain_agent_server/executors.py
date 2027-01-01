"""Controller-only registration of stock executor connections for admitted assignments."""

import asyncio
import json
import logging
import secrets
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from http import HTTPStatus

from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosedOK
from websockets.http11 import Request, Response
from websockets.protocol import State

from domain_agent_server.assignments import Assignments
from domain_agent_server.audit import Ledger
from domain_agent_server.binding import BindingRefused, DomainUser
from domain_agent_server.environment import Environment
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Channel
from domain_agent_server.stock import FRAME_LIMIT, Message, ProtocolError

_CONNECT_SECONDS = 5


@dataclass(repr=False)
class _Link:
    thread: str
    user: DomainUser
    checked: asyncio.Event = field(default_factory=asyncio.Event)
    connection: ServerConnection | None = None
    ready: bool = False


class _Stream:
    """One stock JSON frame per WebSocket message. Bound queued output by bytes and count."""

    def __init__(self, connection: ServerConnection, verify: Callable[[], None]):
        self._socket = connection
        self._verify = verify
        self._outbox: asyncio.Queue[bytes] = asyncio.Queue(64)
        self._size = 0

    async def readline(self) -> bytes:
        try:
            data = await self._socket.recv()
        except ConnectionClosedOK:
            return b""
        self._verify()
        if not isinstance(data, str):
            raise ProtocolError
        return data.encode() + b"\n"

    def publish(self, message: Message) -> None:
        data = json.dumps(message, allow_nan=False, separators=(",", ":")).encode()
        if (
            len(data) > FRAME_LIMIT
            or self._size + len(data) > 4 * FRAME_LIMIT
            or self._outbox.full()
        ):
            raise ProtocolError
        self._size += len(data)
        self._outbox.put_nowait(data)

    async def write(self) -> None:
        while True:
            data = await self._outbox.get()
            async with asyncio.timeout(10):
                await self._socket.send(data, text=True)
            self._size -= len(data)


class Executors:
    """One listener for one private stock process. A second add would evict the first."""

    def __init__(self, db: Assignments, rules: Redactor, audit: Ledger):
        self._db = db
        self._rules = rules
        self._audit = audit
        self._links: dict[str, _Link] = {}
        self._pending: dict[str, _Link] = {}
        self._address = ""
        self._channel: Channel | None = None

    def _verify(self, link: _Link) -> None:
        user = link.user
        if self._db.lookup(link.thread) != user.identity or not self._db.bound(
            link.thread, user.contact_binding
        ):
            raise BindingRefused

    def _authorize(self, connection: ServerConnection, request: Request) -> Response | None:
        headers = request.headers.get_all("Authorization")
        if (
            request.path != "/"
            or request.headers.get_all("Host") != [self._address]
            or len(headers) != 1
            or headers[0] not in self._pending
        ):
            return connection.respond(HTTPStatus.FORBIDDEN, "Refused")
        return None

    async def _handle(self, connection: ServerConnection) -> None:
        request = connection.request
        if request is None:
            return
        link = self._pending.pop(request.headers["Authorization"], None)
        if link is None or link.connection is not None:
            return
        # Do not retain a bearer in the long-lived connection.
        del request.headers["Authorization"]
        link.connection = connection
        try:
            wire = _Stream(connection, lambda: self._verify(link))

            def authorized() -> bool:
                receipt = self._db.turns.latest(link.thread)
                return (
                    link.ready
                    and receipt is not None
                    and receipt.state == "accepted"
                    and receipt.intent.identity == link.user.identity
                    and not receipt.stopped
                )

            adapter = Environment(
                link.user, self._rules, self._audit, wire.publish, authorized=authorized
            )
            async with asyncio.TaskGroup() as jobs:
                sender = jobs.create_task(wire.write())
                try:
                    await adapter.serve(wire)
                finally:
                    sender.cancel()
        except Exception:
            await connection.close(1011)
        finally:
            link.ready = False
            link.connection = None

    @asynccontextmanager
    async def listen(self) -> AsyncGenerator[None]:
        if self._address or self._channel:
            raise BindingRefused
        logger = logging.Logger("executor")
        logger.addHandler(logging.NullHandler())
        logger.propagate = False
        async with serve(
            self._handle,
            "127.0.0.1",
            0,
            process_request=self._authorize,
            origins=[None],
            server_header=None,
            compression=None,
            logger=logger,
            open_timeout=4,
            close_timeout=3,
            max_size=FRAME_LIMIT,
            max_queue=4,
            write_limit=65536,
        ) as server:
            (sock,) = server.sockets
            self._address = f"127.0.0.1:{sock.getsockname()[1]}"
            try:
                yield
            finally:
                self._pending.clear()
                self._address = ""

    async def ensure(self, channel: Channel, thread: str, user: DomainUser) -> None:
        """Authorize once, before reserving work. An ambiguous registration stays held."""
        if not self._address or (self._channel is not None and self._channel is not channel):
            raise BindingRefused
        self._channel = channel
        candidate = _Link(thread, user)
        self._verify(candidate)
        link = self._links.setdefault(user.identity, candidate)
        if link is candidate:
            try:
                await self._register(channel, link)
            finally:
                link.checked.set()
        elif link.thread == thread and link.user == user:
            await link.checked.wait()
        else:
            raise BindingRefused
        self._verify(link)
        if not link.ready or link.connection is None or link.connection.state is not State.OPEN:
            raise BindingRefused

    async def _register(self, channel: Channel, link: _Link) -> None:
        key = secrets.token_urlsafe(32)
        header = "Bearer " + key
        self._pending[header] = link
        target: Message = {"environmentId": link.user.identity}
        try:
            added = await channel.call(
                "environment/add",
                {
                    **target,
                    "execServerUrl": "ws://" + self._address + "/",
                    "authBearerToken": key,
                    "connectTimeoutMs": _CONNECT_SECONDS * 1000,
                },
            )
            if added != {}:
                raise BindingRefused
            # Stock can acknowledge add before the SSH executor finishes initialization.
            # Poll only the read. A second add would replace the live connection.
            deadline = asyncio.get_running_loop().time() + _CONNECT_SECONDS
            while (status := await channel.call("environment/status", target)) == {
                "status": "pending"
            }:
                self._verify(link)
                if asyncio.get_running_loop().time() >= deadline:
                    raise BindingRefused
                await asyncio.sleep(0.1)
            if status != {"status": "ready"}:
                raise BindingRefused
            info = await channel.call("environment/info", target)
            if info.get("cwd") != link.user.home.as_uri():
                raise BindingRefused
            self._verify(link)
            link.ready = True
        finally:
            self._pending.pop(header, None)
            if not link.ready and link.connection is not None:
                await link.connection.close(1008)
