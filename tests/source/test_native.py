"""Client isolation and framing without an installed stock runtime."""

import asyncio
import base64
import json
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path
from typing import cast

import pytest
from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed

from domain_agent_server import transport
from domain_agent_server.models import Catalog
from domain_agent_server.native import Client, Session, decode, encode
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import FRAME_LIMIT, Message, ProtocolError, mapping
from domain_agent_server.transport import Connections
from domain_agent_server.uploads import UploadStore

INFO: Message = {
    "codexHome": "/home/client/.codex",
    "platformOs": "linux",
    "platformFamily": "unix",
    "userAgent": "fixture",
}
MODEL: Message = {
    "id": "example",
    "model": "example",
    "hidden": False,
    "isDefault": True,
    "defaultReasoningEffort": "basic",
    "supportedReasoningEfforts": [{"reasoningEffort": "basic"}],
    "extra": [42],
}
HELLO: Message = {
    "clientInfo": {"name": "client", "version": "1"},
    "capabilities": {"experimentalApi": True},
}
ERROR = {"code": -32602, "message": "REQUEST_REFUSED"}


@pytest.fixture
def client(tmp_path: Path) -> Iterator[Client]:
    tmp_path.chmod(0o700)
    with closing(UploadStore(tmp_path, Redactor([b"fixture-rule"]))) as store:
        yield Client(INFO, Catalog([MODEL]), store)


def respond(session: Session, raw: str | bytes) -> str | None:
    output: list[str] = []
    asyncio.run(session.dispatch(raw, output.append))
    assert len(output) <= 1
    return output[0] if output else None


def request(session: Session, method: str, params: Message, *, ok: bool = True) -> Message:
    reply = respond(session, encode({"id": "client-id", "method": method, "params": params}))
    assert reply is not None
    response = decode(reply)
    assert response["id"] == "client-id"
    if not ok:
        assert response == {"id": "client-id", "error": ERROR}
        return {}
    return mapping(response["result"])


@pytest.mark.parametrize(
    "method", ["mcpServer/tool/call", "mcpServerStatus/list", "config/mcpServer/reload"]
)
def test_client_cannot_access_the_tool_transport(client: Client, method: str):
    session = Session(client)
    request(session, "initialize", HELLO)
    request(session, method, {"server": "fixture", "tool": "confirm", "arguments": {}}, ok=False)


def test_virtual_home_is_metadata_only(client: Client):
    session = Session(client)
    request(session, "initialize", HELLO)
    for path in ("/home/client", "/home/client/.codex"):
        args: Message = {"path": path}
        assert request(session, "fs/getMetadata", args)["isDirectory"] is True
        listing = request(session, "fs/readDirectory", args)
        assert listing["entries"] == (
            [{"fileName": ".codex", "isDirectory": True, "isFile": False}]
            if path == "/home/client"
            else []
        )
        request(session, "fs/readFile", args, ok=False)
        request(session, "fs/createDirectory", args, ok=False)
        request(session, "fs/getMetadata", {**args, "extra": True}, ok=False)
    for path in (
        "/home",
        "/home/client/..",
        "/home/client/.codex/config.toml",
        "/home/client/.codex/auth.json",
    ):
        request(session, "fs/getMetadata", {"path": path}, ok=False)
    request(session, "account/read", {}, ok=False)


def test_initialize_once_per_connection(client: Client):
    session = Session(client)
    request(session, "model/list", {}, ok=False)
    request(session, "initialize", {**HELLO, "extra": "value"}, ok=False)
    assert request(session, "initialize", HELLO) == INFO
    request(session, "initialize", HELLO, ok=False)
    assert respond(session, '{"method":"initialized"}') is None
    with pytest.raises(ProtocolError):
        respond(session, '{"method":"initialized"}')
    assert request(session, "model/list", {"modelProvider": "openai"}) == {
        "data": [MODEL],
        "nextCursor": None,
    }
    other = Session(client)
    request(other, "model/list", {}, ok=False)
    with pytest.raises(ProtocolError):
        respond(other, '{"method":"initialized"}')
    assert request(other, "initialize", HELLO) == INFO
    result = respond(other, '{"method":"model/list","id":0}')
    assert result and decode(result)["id"] == 0


@pytest.mark.parametrize(
    "method",
    [
        "command/exec",
        "fs/remove",
        "fs/copy",
        "config/value/write",
        "account/login/start",
        "process/start",
        "unknown",
    ],
)
def test_no_private_passthrough(client: Client, method: str):
    session = Session(client)
    request(session, "initialize", HELLO)
    request(session, method, {"value": "sensitive"}, ok=False)
    assert request(session, "model/list", {})["data"] == [MODEL]


@pytest.mark.parametrize(
    "raw",
    [
        b"{}",
        "[]",
        '{"id":true,"method":"m"}',
        '{"id":null,"method":"m"}',
        '{"method":"m"}',
        '{"id":1,"method":"m","id":2}',
        '{"id":1,"method":"m","params":{"x":1,"x":2}}',
        '{"id":2,"method":"m","result":{}}',
        '{"id":2,"method":"m","params":[NaN]}',
        '{"id":1,"method":"m","params":[1e999]}',
        r'{"id":"\ud800","method":"m"}',
        '{"id":1,"method":"m"}{}',
    ],
)
def test_bad_envelopes_close_without_dispatch(client: Client, raw: str | bytes):
    with pytest.raises(ProtocolError):
        respond(Session(client), raw)


def test_wire_limits_apply_to_bytes_in_both_directions():
    oversized: Message = {"x": "€" * (FRAME_LIMIT // 3 + 1)}
    with pytest.raises(ProtocolError):
        encode(oversized)
    with pytest.raises(ProtocolError):
        decode(json.dumps(oversized, ensure_ascii=False))


def test_draft_stays_in_the_authenticated_store(client: Client, tmp_path: Path):
    directory = "/tmp/codex-remote-attachments/test"
    path = directory + "/file.bin"
    first = Session(client)
    request(first, "initialize", HELLO)
    request(first, "fs/createDirectory", {"path": directory, "recursive": True})
    data = {"dataBase64": base64.b64encode(bytes(range(256))).decode()}
    request(first, "fs/writeFile", {"path": path, **data})
    resumed = Session(client)
    request(resumed, "initialize", HELLO)
    assert request(resumed, "fs/readFile", {"path": path}) == data
    for denied in ("/home/client/.codex/config.toml", "/etc/passwd", directory + "/../file.bin"):
        request(resumed, "fs/readFile", {"path": denied}, ok=False)
    other = tmp_path / "other"
    other.mkdir(mode=0o700)
    with closing(UploadStore(other, Redactor([b"fixture-rule"]))) as store:
        peer = Session(Client(INFO, client.models, store))
        request(peer, "initialize", HELLO)
        request(peer, "fs/readFile", {"path": path}, ok=False)


class Peer:
    def __init__(self):
        self.incoming: asyncio.Queue[str | None] = asyncio.Queue()
        self.replies: asyncio.Queue[str] = asyncio.Queue()
        self.closed: int | None = None
        self.transport = self

    def serve(self, listener: Connections) -> asyncio.Task[None]:
        return asyncio.create_task(listener.handle(cast(ServerConnection, self)))

    async def recv(self) -> str:
        raw = await self.incoming.get()
        if raw is None:
            raise ConnectionClosed(None, None)
        return raw

    async def send(self, frame: str) -> None:
        self.replies.put_nowait(frame)

    async def close(self, code: int) -> None:
        self.closed = code
        self.disconnect()

    def disconnect(self) -> None:
        self.incoming.put_nowait(None)

    def abort(self) -> None:
        self.disconnect()

    async def initialize(self) -> None:
        self.incoming.put_nowait(
            encode(
                {
                    "id": 1,
                    "method": "initialize",
                    "params": {"clientInfo": {"name": "fixture", "version": "1"}},
                }
            )
        )
        assert "result" in decode(await self.replies.get())


def test_quiet_peer_after_initialize(client: Client, monkeypatch: pytest.MonkeyPatch):
    async def run():
        listener = Connections(client)
        quiet = Peer()
        task = quiet.serve(listener)
        await quiet.initialize()
        silent = Peer()
        # An invalid initialize request cannot turn off the handshake timer.
        silent.incoming.put_nowait(encode({"id": 1, "method": "initialize", "params": {}}))
        stalled = silent.serve(listener)
        assert "error" in decode(await silent.replies.get())
        await stalled
        assert silent.closed == 1008 and quiet.closed is None and not task.done()
        quiet.incoming.put_nowait(encode({"id": 2, "method": "model/list", "params": {}}))
        assert "result" in decode(await quiet.replies.get())
        quiet.disconnect()
        await task
        await listener.drain()

    monkeypatch.setattr(transport, "INITIALIZE_TIMEOUT", 0.15)
    asyncio.run(asyncio.wait_for(run(), 4))


def test_session_slots_release_on_disconnect(client: Client):
    async def run():
        listener = Connections(client)
        connected = [Peer() for _ in range(transport.MAX_SESSIONS)]
        tasks = [p.serve(listener) for p in connected]
        await asyncio.gather(*(p.initialize() for p in connected))
        refused = Peer()
        await refused.serve(listener)
        assert refused.closed == 1013
        connected[0].disconnect()
        await tasks[0]
        new = Peer()
        task = new.serve(listener)
        await new.initialize()
        new.disconnect()
        for p in connected[1:]:
            p.disconnect()
        await asyncio.gather(task, *tasks)
        await listener.drain()

    asyncio.run(asyncio.wait_for(run(), 4))


@pytest.mark.parametrize("scenario", ["disconnect", "session-full", "listener-full", "overflow"])
def test_pending_work_survives_disconnect(
    client: Client, monkeypatch: pytest.MonkeyPatch, scenario: str
):
    async def run():
        started: asyncio.Queue[str] = asyncio.Queue()
        release = asyncio.Event()
        completed: list[str] = []
        original = Session.dispatch

        async def blocked(self: Session, raw: str | bytes, publish: Callable[[str], None]) -> None:
            if isinstance(raw, str) and raw.startswith("work-"):
                started.put_nowait(raw)
                if scenario == "overflow":
                    for _ in range(33):
                        publish("x")
                await release.wait()
                publish("late")
                completed.append(raw)
            else:
                await original(self, raw, publish)

        monkeypatch.setattr(Session, "dispatch", blocked)
        listener = Connections(client)
        n = {
            "disconnect": transport.MAX_SESSIONS + 1,
            "session-full": 1,
            "listener-full": 2,
            "overflow": 1,
        }[scenario]
        if scenario == "listener-full":
            monkeypatch.setattr(transport, "MAX_REQUESTS", n)
        accepted: list[str] = []
        peers: list[Peer] = []
        for _ in range(n):
            p = Peer()
            peers.append(p)
            task = p.serve(listener)
            await p.initialize()
            count = transport.MAX_REQUESTS_PER_SESSION if scenario == "session-full" else 1
            for _ in range(count):
                value = "work-" + str(len(accepted))
                accepted.append(value)
                p.incoming.put_nowait(value)
                assert await started.get() == value
            if scenario == "session-full":
                p.incoming.put_nowait("work-refused")
            elif scenario != "overflow":
                p.disconnect()
            await task
            if scenario == "session-full":
                assert p.closed == 1013
        if scenario == "listener-full":
            refused = Peer()
            refused.incoming.put_nowait("work-refused")
            await refused.serve(listener)
            assert refused.closed == 1013
        else:
            independent = Peer()
            task = independent.serve(listener)
            await independent.initialize()
            independent.disconnect()
            await task
        assert started.empty() and not completed
        drain = asyncio.create_task(listener.drain())
        await asyncio.sleep(0)
        assert not drain.done()
        release.set()
        await drain
        assert sorted(completed) == sorted(accepted)
        assert all(
            "late" not in [p.replies.get_nowait() for _ in range(p.replies.qsize())] for p in peers
        )
        if scenario == "listener-full":
            recovered = Peer()
            task = recovered.serve(listener)
            await recovered.initialize()
            recovered.disconnect()
            await task
            await listener.drain()

    asyncio.run(asyncio.wait_for(run(), 5))
