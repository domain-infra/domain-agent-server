"""Live loopback transport with simulated stock and Domain user endpoints."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, closing
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from domain_agent_server import executors
from domain_agent_server.assignments import Assignments, identifier
from domain_agent_server.audit import Ledger
from domain_agent_server.binding import BindingRefused, CommandService, DomainUser
from domain_agent_server.environment import command_policy
from domain_agent_server.executors import Executors
from domain_agent_server.native import Client, Session, decode, encode
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Channel, Refused
from domain_agent_server.stock import Message, mapping
from domain_agent_server.turns import Intent
from domain_agent_server.uploads import UploadStore
from domain_agent_server_ingress.distribution import VERSION
from tests.source import test_stock as stock
from tests.source.test_threads import models, uid, user
from tools.synthetic import seed


async def denied(url: str, header: str) -> None:
    with pytest.raises(InvalidStatus) as denied:
        async with connect(url, proxy=None, additional_headers={"Authorization": header}):
            pytest.fail("unexpected admission")
    assert denied.value.response.status_code == 403


async def request(link: ClientConnection, method: str, params: Message | None = None) -> Message:
    await link.send(encode({"id": 7, "method": method, "params": params}))
    return decode(await link.recv())


class Stock(Channel):
    def __init__(self, case: str):
        self.case = case
        self.calls: list[str] = []
        self.links: dict[str, ClientConnection] = {}
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def call(self, method: str, params: Message) -> Message:
        identity = identifier(params["environmentId"])
        self.calls.append(method)
        if method == "environment/add":
            if self.case == "lost":
                raise Refused(-32603, False)
            url = str(params["execServerUrl"])
            header = "Bearer " + str(params["authBearerToken"])
            assert url.startswith("ws://127.0.0.1:")
            assert identity not in url and len(header) > 40
            await denied(url, "Bearer invalid")
            await denied(url + "other", header)
            if identity == uid(1) and self.case == "stall":
                self.entered.set()
                await self.release.wait()
            client = await connect(url, proxy=None, additional_headers={"Authorization": header})
            self.links[identity] = client
            init = await request(
                client, "initialize", {"clientName": "test", "resumeSessionId": None}
            )
            assert "result" in init
            await client.send(encode({"method": "initialized", "params": {}}))
            await denied(url, header)
            return {}
        link = self.links[identity]
        assert params == {"environmentId": identity}
        if method == "environment/status" and (
            self.case == "pending" or (self.case == "slow" and self.calls.count(method) < 3)
        ):
            return {"status": "pending"}
        reply = mapping((await request(link, method))["result"])
        if method == "environment/status":
            assert reply == {"status": "ready"}
            return {"status": "disconnected"} if self.case == "bad-status" else reply
        assert method == "environment/info"
        assert reply["cwd"] == f"file:///home/{identity}"
        return {
            "cwd": user(2).home.as_uri() if self.case == "bad-home" else reply["cwd"],
            "shell": "/bin/sh",
        }


def exercise(
    path: Path,
    patch: pytest.MonkeyPatch,
    case: str,
    run: Callable[[Executors, Stock, Assignments, Ledger], Awaitable[None]],
) -> None:
    @asynccontextmanager
    async def connect_user(
        who: DomainUser,
        *,
        operation: CommandService | str = "executor",
    ) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
        assert who in (user(1), user(2))
        assert operation == "executor" or isinstance(operation, CommandService)
        yield (
            stock.responses(stock.TERMINAL, VERSION, who.home),
            cast(asyncio.StreamWriter, stock.Sink()),
        )

    patch.setattr(DomainUser, "connect", connect_user)
    path.chmod(0o700)

    async def main():
        with closing(Assignments(path)) as db, closing(Ledger(path)) as audit:
            for i in (1, 2):
                db.submit(uid(i + 30), uid(i), None)
                seed(db, uid(i + 30), uid(i), uid(i + 50), models.default)
            pool = Executors(db, Redactor([b"ab"]), audit)
            peer = Stock(case)
            with pytest.raises(BindingRefused):
                await pool.ensure(peer, uid(51), user(1))
            async with asyncio.timeout(6), pool.listen():
                await run(pool, peer, db, audit)
            for socket in peer.links.values():
                await socket.wait_closed()
            with pytest.raises(BindingRefused):
                await pool.ensure(peer, uid(51), user(1))

    asyncio.run(main())


def test_assignment_is_checked_before_registration_and_each_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def run(pool: Executors, peer: Stock, db: Assignments, audit: Ledger):
        thread = uid(51)
        owner = user(1)
        for wrong in (user(2), replace(owner, contact_binding=uid(97))):
            with pytest.raises(BindingRefused):
                await pool.ensure(peer, thread, wrong)
        assert not peer.calls
        await pool.ensure(peer, thread, owner)
        for wrong in (replace(owner, name="other"), replace(owner, network_access=True)):
            with pytest.raises(BindingRefused):
                await pool.ensure(peer, thread, wrong)
        with pytest.raises(BindingRefused):
            await pool.ensure(Stock("other"), thread, owner)
        client = peer.links[owner.identity]
        params = command_policy(owner.home, "a", ["/bin/sh", "-c", "true"], tty=False)
        params["enforceManagedNetwork"] = False
        assert "error" in await request(client, "process/start", params)
        intent = Intent(thread, owner.identity, models.default, "interactive")
        assert db.reserve_turn(intent)
        assert "error" in await request(client, "process/start", params)
        db.accept_turn(intent, uid(71))
        assert "result" in await request(client, "process/start", params)
        data = decode(await client.recv())
        assert data["method"] == "process/output" and mapping(data["params"])["chunk"] == "Kio="
        assert decode(await client.recv())["method"] == "process/exited"
        assert decode(await client.recv())["method"] == "process/closed"
        assert len(audit.recent(owner.identity)) == 1
        assert "error" in await request(client, "process/start", params)
        db.stop_turn(thread, uid(71))
        assert "error" in await request(client, "process/start", params | {"processId": "b"})
        db.withdraw(uid(31), owner.identity)
        with pytest.raises(ConnectionClosed):
            await request(client, "environment/info")
        with pytest.raises(BindingRefused):
            await pool.ensure(peer, thread, owner)
        assert peer.calls == ["environment/add", "environment/status", "environment/info"]
        assert len(audit.recent(owner.identity)) == 1

    exercise(tmp_path, monkeypatch, "regular", run)


def test_stalled_registration_does_not_block_another_user(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def run(pool: Executors, peer: Stock, db: Assignments, audit: Ledger):
        async with asyncio.TaskGroup() as group:
            waiting = group.create_task(pool.ensure(peer, uid(51), user(1)))
            await peer.entered.wait()
            duplicate = group.create_task(pool.ensure(peer, uid(51), user(1)))
            await pool.ensure(peer, uid(52), user(2))
            assert not waiting.done() and not duplicate.done()
            peer.release.set()
        assert set(peer.links) == {uid(1), uid(2)}
        assert peer.calls.count("environment/add") == 2
        await peer.links[uid(1)].close()
        await pool.ensure(peer, uid(52), user(2))
        with pytest.raises(BindingRefused):
            await pool.ensure(peer, uid(51), user(1))
        assert peer.calls.count("environment/add") == 2

    exercise(tmp_path, monkeypatch, "stall", run)


def test_pending_registration_only_rechecks_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def run(pool: Executors, peer: Stock, db: Assignments, audit: Ledger):
        await pool.ensure(peer, uid(51), user(1))
        await pool.ensure(peer, uid(51), user(1))
        assert peer.calls == ["environment/add", *(["environment/status"] * 3), "environment/info"]

    exercise(tmp_path, monkeypatch, "slow", run)


@pytest.mark.parametrize("case", ["bad-status", "bad-home", "lost", "pending"])
def test_registration_failure_never_replaces_the_link(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
):
    async def run(pool: Executors, peer: Stock, db: Assignments, audit: Ledger):
        with pytest.raises((Refused, BindingRefused)):
            await pool.ensure(peer, uid(51), user(1))
        with pytest.raises(BindingRefused):
            await pool.ensure(peer, uid(51), user(1))
        assert peer.calls.count("environment/add") == 1
        for client in peer.links.values():
            await client.wait_closed()

    if case == "pending":
        monkeypatch.setattr(executors, "_CONNECT_SECONDS", 0)
    exercise(tmp_path, monkeypatch, case, run)


def test_client_cannot_select_or_enroll_an_executor(tmp_path: Path):
    tmp_path.chmod(0o700)

    async def run(store: UploadStore):
        client = Session(Client({}, models, store))
        replies: list[str] = []
        await client.dispatch(
            encode(
                {
                    "id": 1,
                    "method": "initialize",
                    "params": {"clientInfo": {"name": "client", "version": "1"}},
                }
            ),
            replies.append,
        )
        for method in (
            "environment/add",
            "environment/status",
            "environment/info",
            "thread/environment/attach",
        ):
            await client.dispatch(
                encode({"id": 2, "method": method, "params": {"environmentId": uid(1)}}),
                replies.append,
            )
            assert mapping(decode(replies[-1])["error"])["message"] == "REQUEST_REFUSED"

    with closing(UploadStore(tmp_path, Redactor([]))) as store:
        asyncio.run(run(store))
