"""Reconcile the same hosted assignment after independent System replacement."""

import asyncio
import hashlib
import json
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import pytest

from domain_agent_server import contact, hosting
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import BindingRefused, DomainUser
from domain_agent_server.provisioning import Provisioner
from domain_agent_server.repairs import Approval
from domain_agent_server.stock import Message
from domain_agent_server.threads import Threads
from tests.source.test_provisioning import PROFILE, System
from tests.source.test_provisioning import system as system
from tests.source.test_publication import synthetic_key
from tests.source.test_threads import Writer, channel, models, reply, uid

CURRENT = replace(PROFILE, host_key=synthetic_key(3))
OLD = uid(201)


def prepare(root: Path, owner: System) -> Approval:
    async def initial() -> None:
        with closing(Assignments(root)) as db:
            app = Threads(
                channel([reply(1, 51), reply(2, 52)], Writer()),
                models,
                db,
                [],
                provisioner=Provisioner(PROFILE, owner),
            )
            assert await app.create(request=uid(21)) == uid(51)
            assert await app.create(request=uid(22), parent=uid(51)) == uid(52)

    asyncio.run(initial())
    (root / "controller.json").write_bytes(b"fixture")
    return Approval(uid(21), uid(51), uid(1), uid(101), OLD, hashlib.sha256(b"fixture").digest())


def replacement(db: Assignments, owner: System, writer: Writer) -> Threads:
    responses: list[Message] = [reply(1, 51), {"id": 2, "result": {"data": []}}]
    return Threads(
        channel(responses, writer), models, db, [], provisioner=Provisioner(CURRENT, owner)
    )


@pytest.fixture
def pending(monkeypatch: pytest.MonkeyPatch) -> None:
    async def receipt(who: DomainUser, packet: Message) -> Message:
        assert packet == dict(contact.scope(who), thread=uid(51), action="status")
        return dict(packet, action="pending")

    monkeypatch.setattr(contact, "request", receipt)


def test_approval_is_exact(tmp_path: Path, system: System):
    approval = prepare(tmp_path, system)
    doc = {
        "request": approval.request,
        "identity": approval.identity,
        "binding": approval.binding,
        "thread": approval.thread,
        "challenge": OLD,
        "settingsSha256": approval.settings.hex(),
    }
    record = json.dumps(doc).encode() + b"\n"
    assert Approval.read(tmp_path, record) == approval
    for bad in (
        record + record,
        json.dumps(dict(doc, extra=0)).encode() + b"\n",
        record.replace(approval.settings.hex().encode(), b"a" * 64),
    ):
        with pytest.raises(BindingRefused):
            Approval.read(tmp_path, bad)
    with closing(Assignments(tmp_path)) as db:
        for invalid in [
            replace(approval, request=uid(22)),
            replace(approval, binding=uid(102)),
            replace(approval, thread=uid(52)),
            replace(approval, identity=uid(2)),
            replace(approval, challenge=uid(202)),
        ]:
            with pytest.raises(BindingRefused):
                db.repair(invalid)


@pytest.mark.parametrize("interruption", ["", "ack", "turn"])
def test_recover_same_user_once(tmp_path: Path, system: System, pending: None, interruption: str):
    ticket = prepare(tmp_path, system)
    writer = Writer()
    system.interrupt = interruption

    async def run() -> None:
        with closing(Assignments(tmp_path)) as db:
            app = replacement(db, system, writer)
            if interruption:
                with pytest.raises(BindingRefused):
                    await app.recover_hosted(ticket)
                assert not db.bound(uid(51), uid(101))
                assert db.repair(ticket).status() == (
                    "witnessed" if interruption == "ack" else "unconfirmed"
                )
                assert db.bound(uid(52), uid(102))
                assert len(db.creations.recoverable()) == 1
                with pytest.raises(BindingRefused):
                    db.repair(replace(ticket, settings=b"z" * 32))
            else:
                await app.recover_hosted(ticket)
        system.interrupt = ""
        with closing(Assignments(tmp_path)) as db:
            app = replacement(db, system, writer)
            if interruption == "ack":
                await app.recover_hosted(ticket)
            with pytest.raises(BindingRefused):
                await app.recover_hosted(ticket)
            assert system.verifications == 3
            assert len(writer.calls) == 2
            if interruption == "turn":
                assert not db.bound(uid(51), uid(101))
                return
            assert db.lookup(uid(51)) == uid(1) and db.lookup(uid(52)) == uid(2)
            assert db.bound(uid(51), uid(101), uid(203))
            assert set(db.verifications(uid(52))) == {
                (uid(301), OLD),
                (uid(302), uid(202)),
                (uid(303), uid(203)),
            }
            assert not list(app.users())
            await app.reconcile()
            assert [user.identity for user in app.users()] == [uid(1)]
            assert system.calls == 2

    asyncio.run(run())


@pytest.mark.parametrize(
    "fault", ["identity", "setup", "pin", "key", "command", "delivery", "contact", "missing"]
)
def test_no_implicit_trust(
    tmp_path: Path, system: System, monkeypatch: pytest.MonkeyPatch, fault: str
):
    ticket = prepare(tmp_path, system)
    folder = tmp_path / "hosted" / ticket.request
    writer = Writer()

    async def unavailable(_: str) -> hosting.Reservation:
        raise hosting.Rejected

    async def stale(who: DomainUser, packet: Message) -> Message:
        return dict(packet, action="verified", challenge=OLD)

    async def run() -> None:
        with closing(Assignments(tmp_path)) as db:
            if fault == "missing":
                monkeypatch.setattr(system, "reopen", unavailable)
            elif fault == "identity":
                system.users[ticket.thread] = replace(system.users[ticket.thread], identity=uid(5))
            elif fault == "setup":
                system.users[ticket.thread] = replace(system.users[ticket.thread], setup_until=100)
            elif fault == "pin":
                (folder / "known_hosts").write_bytes(CURRENT.pin())
            elif fault == "key":
                (folder / "identity").write_bytes(
                    (folder.parent / uid(22) / "identity").read_bytes()
                )
            elif fault == "delivery":
                db.begin_delivery(ticket.thread, ticket.binding, uid(35), 1234, 10)
            elif fault == "contact":
                monkeypatch.setattr(contact, "request", stale)
            else:
                db.reserve_ssh(ticket.thread, ticket.identity, uid(71), uid(72))
            with pytest.raises(BindingRefused):
                await replacement(db, system, writer).recover_hosted(ticket)
            if fault not in ("pin", "contact"):
                assert (folder / "known_hosts").read_bytes() == PROFILE.pin()
            assert not writer.calls and system.verifications == 2

    asyncio.run(run())


def test_healthy_route_preserved(tmp_path: Path, system: System, monkeypatch: pytest.MonkeyPatch):
    ticket = prepare(tmp_path, system)

    async def verified(who: DomainUser, packet: Message) -> Message:
        return dict(packet, action="verified", challenge=OLD)

    monkeypatch.setattr(contact, "request", verified)

    async def run() -> None:
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([], Writer()), models, db, [], provisioner=Provisioner(PROFILE, system)
            )
            with pytest.raises(BindingRefused):
                await app.recover_hosted(ticket)
            assert db.bound(ticket.thread, ticket.binding, OLD)
            assert db.repair(ticket).status() == "eligible"

    asyncio.run(run())


def test_repair_restart_before_proof(tmp_path: Path, system: System, pending: None):
    ticket = prepare(tmp_path, system)

    async def run() -> None:
        with closing(Assignments(tmp_path)) as db:
            service = Provisioner(CURRENT, system)
            repair = db.repair(ticket)
            user = await service.confirm(tmp_path, repair.previous)
            assert user is not None
            await service.repin(tmp_path, repair, user)
        with closing(Assignments(tmp_path)) as db:
            assert db.repair(ticket).status() == "fenced"
            assert not db.bound(ticket.thread, ticket.binding)
            await replacement(db, system, Writer()).recover_hosted(ticket)
            assert db.bound(ticket.thread, ticket.binding, uid(203))
            assert system.verifications == 3

    asyncio.run(run())
