"""Exclusive owner handoff on a previously verified, on-demand stock thread."""

import asyncio
import io
import json
import sys
import time
from contextlib import asynccontextmanager, closing
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest

from domain_agent_server import contact, controller, hosting
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import BindingRefused, DomainUser
from domain_agent_server.provisioning import KeyStore, Provisioner
from domain_agent_server.redactor import Redactor
from domain_agent_server.replacements import Receipt, Replacement
from domain_agent_server.settings import Settings
from domain_agent_server.stock import Message, ProtocolError
from domain_agent_server.threads import Threads
from tests.source.test_hosted_recovery import prepare
from tests.source.test_provisioning import PROFILE, System
from tests.source.test_provisioning import system as system
from tests.source.test_threads import Writer, channel, models, reply, uid
from tools.synthetic import SITE


def record(data: Message) -> bytes:
    return json.dumps(data).encode("ascii") + b"\n"


@pytest.fixture
def order(tmp_path: Path, system: System, monkeypatch: pytest.MonkeyPatch) -> Replacement:
    old = prepare(tmp_path, system)

    async def confirm(user: DomainUser, packet: Message) -> Message:
        assert user.identity == uid(3)
        assert packet == dict(
            contact.scope(user), thread=old.thread, action="replacement", previous=old.binding
        )
        return packet

    monkeypatch.setattr(contact, "request", confirm)
    return Replacement(old, uid(501), uid(502), uid(503), uid(504))


def approval(order: Replacement) -> Message:
    old = order.prior
    return {
        "request": old.request,
        "thread": old.thread,
        "identity": old.identity,
        "binding": old.binding,
        "challenge": old.challenge,
        "settingsSha256": old.settings.hex(),
        "app": order.app,
        "generation": order.generation,
        "retirement": order.retirement,
        "recovery": order.issuance,
    }


def test_owner_input(tmp_path: Path, order: Replacement):
    packet = approval(order)
    old = order.prior
    result: Message = {
        "version": 1,
        "request": order.issuance,
        "thread": old.thread,
        "identity": uid(3),
        "binding": uid(103),
        "setup_until": 999,
    }
    assert Replacement.read(tmp_path, record(packet), complete=False) == (order, None)
    assert Replacement.read(tmp_path, record(dict(packet, result=result)), complete=True) == (
        order,
        Receipt(uid(3), uid(103), 999),
    )
    for bad in (
        dict(packet, result=result),
        dict(packet, settingsSha256="a" * 64),
        dict(packet, recovery=old.request),
        dict(packet, app=""),
        dict(packet, extra=0),
    ):
        with pytest.raises(BindingRefused):
            Replacement.read(tmp_path, record(bad), complete=False)
    for bad in (
        dict(result, version=True),
        dict(result, setup_until=True),
        dict(result, thread=uid(52)),
        dict(result, request=old.request),
        dict(result, binding=old.binding),
        dict(result, identity=old.identity),
    ):
        with pytest.raises(BindingRefused):
            Replacement.read(tmp_path, record(dict(packet, result=bad)), complete=True)
    with pytest.raises((BindingRefused, ProtocolError)):
        Replacement.read(tmp_path, record(packet), complete=True)


def handoff(root: Path, owner: System, order: Replacement) -> Receipt:
    store = KeyStore(PROFILE)
    old = order.prior
    with closing(Assignments(root)) as db:
        packet = db.prepare_replacement(order, store)
        assert not db.bound(old.thread, old.binding)
        assert db.bound(uid(52), uid(102))
        assert not db.creations.recoverable(old.request) and not db.creations.outstanding()
    with closing(Assignments(root)) as db:
        assert db.prepare_replacement(order, store) == packet
        with pytest.raises(BindingRefused):
            db.creations.begin(order.issuance, None, db.replacement(order)[0])
        for bad in (
            replace(order, retirement=uid(900)),
            replace(order, generation=uid(900)),
            replace(order, issuance=uid(900)),
            replace(order, prior=replace(old, settings=b"x" * 32)),
        ):
            with pytest.raises(BindingRefused):
                db.prepare_replacement(bad, store)
    keys = store.keys(root, order.issuance)
    assert packet == order.system_order(keys.setup, keys.login)
    assert (keys.setup, keys.login) != owner.orders[old.request][2:]
    owner.orders[order.issuance] = (old.thread, None, keys.setup, keys.login)
    until = int(time.time()) + 300
    owner.users[old.thread] = hosting.Reservation(old.thread, uid(3), "leased3", uid(103), until)
    return Receipt(uid(3), uid(103), until)


def service(db: Assignments, owner: System, writer: Writer) -> Threads:
    return Threads(
        channel([reply(1, 51), {"id": 2, "result": {"data": []}}], writer),
        models,
        db,
        [],
        provisioner=Provisioner(PROFILE, owner),
    )


@pytest.mark.parametrize("failure", ["", "turn", "ack"])
def test_resume_only_witnessed_successor(
    tmp_path: Path, system: System, order: Replacement, failure: str
):
    receipt = handoff(tmp_path, system, order)
    old = order.prior
    writer = Writer()

    async def run() -> None:
        system.interrupt = failure
        with closing(Assignments(tmp_path)) as db:
            app = service(db, system, writer)
            if failure:
                with pytest.raises(BindingRefused):
                    await app.replace_hosted(order, receipt)
            else:
                await app.replace_hosted(order, receipt)
            assert not list(app.users())
            assert not db.bound(old.thread, old.binding)
        system.interrupt = ""
        with closing(Assignments(tmp_path)) as db:
            app = service(db, system, writer)
            with pytest.raises(BindingRefused):
                await app.replace_hosted(order, receipt)
            await app.reconcile()
            assert db.lookup(uid(52)) == uid(2)
            assert system.calls == 2 and system.verifications == 3
            assert len(writer.calls) == 2
            if failure == "turn":
                assert not db.bound(old.thread, receipt.binding)
                assert [u.identity for u in app.users()] == [uid(2)]
                system.retirement = True
                await app.maintain_setups(asyncio.Event())
                assert system.queries == [order.issuance]
                assert not (tmp_path / "hosted" / order.issuance).exists()
                assert (tmp_path / "hosted" / old.request).is_dir()
                return
            assert db.lookup(old.thread) == receipt.identity
            assert db.bound(old.thread, receipt.binding, uid(203))
            assert {u.identity for u in app.users()} == {uid(2), uid(3)}
            assert system.verified.count(uid(3)) == 1
            assert await app.create(request=old.request) == old.thread
            current = replace(
                old, identity=receipt.identity, binding=receipt.binding, challenge=uid(203)
            )
            repair = db.repair(current)
            assert repair.previous.credential == order.issuance
            assert repair.previous.request == old.request
            assert (
                repair.previous.fingerprint
                == KeyStore(PROFILE).keys(tmp_path, order.issuance).fingerprint
            )

    asyncio.run(run())


@pytest.mark.parametrize("failure", ["issuer", "previous", "key", "deadline", "receipt"])
def test_before_stock(
    tmp_path: Path,
    system: System,
    order: Replacement,
    failure: str,
    monkeypatch: pytest.MonkeyPatch,
):
    receipt = handoff(tmp_path, system, order)
    old = order.prior
    writer = Writer()

    async def refuse(user: DomainUser, packet: Message) -> Message:
        return dict(packet, previous=uid(901))

    if failure == "issuer":
        system.users[old.thread] = replace(system.users[old.thread], binding=uid(901))
    if failure == "previous":
        monkeypatch.setattr(contact, "request", refuse)
    if failure == "key":
        (tmp_path / "hosted" / order.issuance / "identity").unlink()
    if failure == "deadline":
        receipt = replace(receipt, deadline=1)
    if failure == "receipt":
        receipt = replace(receipt, identity=uid(2))

    async def run() -> None:
        with closing(Assignments(tmp_path)) as db:
            with pytest.raises(BindingRefused):
                await service(db, system, writer).replace_hosted(order, receipt)
            assert not writer.calls and system.verifications == 2
            assert db.bound(uid(52), uid(102)) and not db.bound(old.thread, old.binding)

    asyncio.run(run())


@pytest.mark.parametrize(
    "fault", ["request", "challenge", "identity", "binding", "issuance", "ssh", "delivery"]
)
def test_no_preparation(tmp_path: Path, order: Replacement, fault: str):
    old = order.prior
    with closing(Assignments(tmp_path)) as db:
        if fault == "issuance":
            order = replace(order, issuance=uid(22))
        elif fault == "ssh":
            db.reserve_ssh(old.thread, old.identity, uid(72), uid(73))
        elif fault == "delivery":
            db.begin_delivery(old.thread, old.binding, uid(35), 1234, 10)
        else:
            order = replace(order, prior=replace(old, **{fault: uid(900)}))
        with pytest.raises(BindingRefused):
            db.prepare_replacement(order, KeyStore(PROFILE))
        assert db.bound(old.thread, old.binding, old.challenge)
        assert not (tmp_path / "hosted" / uid(504)).exists()


def test_owner_commands(tmp_path: Path, system: System, order: Replacement):
    settings = Settings(
        tmp_path,
        PROFILE.package,
        tmp_path / "socket",
        1001,
        (),
        (),
        Redactor([b"fixture-rule"]),
        48,
        bytes(32),
        installation=SITE,
        hosting=PROFILE,
    )
    writer = Writer()

    @asynccontextmanager
    async def private(config: Settings, db: Assignments):
        assert config == settings
        yield service(db, system, writer)

    def invoke(action: str, body: Message) -> str:
        output = io.StringIO()
        with (
            patch.object(Settings, "read", return_value=settings),
            patch.object(Settings, "verify"),
            patch.object(controller, "hosted_maintenance", private),
            patch.object(sys, "stdin", io.TextIOWrapper(io.BytesIO(record(body)))),
            patch.object(sys, "stdout", output),
        ):
            asyncio.run(controller.run(action, tmp_path))
        return output.getvalue()

    body = approval(order)
    with closing(Assignments(tmp_path)), pytest.raises(BindingRefused):
        invoke("prepare-thread-replacement", body)
    private_order = invoke("prepare-thread-replacement", body)
    keys = KeyStore(PROFILE).keys(tmp_path, order.issuance)
    expected = (
        json.dumps(
            order.system_order(keys.setup, keys.login), sort_keys=True, separators=(",", ":")
        )
        + "\n"
    )
    if private_order != expected or len(private_order) > 2049:
        pytest.fail("unexpected System order", pytrace=False)
    assert writer.calls == []
    receipt = handoff(tmp_path, system, order)
    body["result"] = {
        "version": 1,
        "request": order.issuance,
        "thread": order.prior.thread,
        "identity": receipt.identity,
        "binding": receipt.binding,
        "setup_until": receipt.deadline,
    }
    assert invoke("recover-thread", body) == ""
    with pytest.raises(BindingRefused):
        invoke("recover-thread", body)
    assert len(writer.calls) == 2
    with closing(Assignments(tmp_path)) as db:
        assert db.bound(order.prior.thread, receipt.binding, uid(203))


def test_second_loss_keeps_creation_but_spends_both_pairs(
    tmp_path: Path, system: System, order: Replacement, monkeypatch: pytest.MonkeyPatch
):
    receipt = handoff(tmp_path, system, order)
    old = order.prior

    async def confirm(user: DomainUser, packet: Message) -> Message:
        assert packet["previous"] == receipt.binding and user.identity == uid(4)
        return packet

    async def run() -> None:
        with closing(Assignments(tmp_path)) as db:
            await service(db, system, Writer()).replace_hosted(order, receipt)
        prior = replace(
            old, identity=receipt.identity, binding=receipt.binding, challenge=uid(203)
        )
        next_order = replace(order, prior=prior, issuance=uid(601), retirement=uid(602))
        monkeypatch.setattr(contact, "request", confirm)
        with closing(Assignments(tmp_path)) as db:
            with pytest.raises(BindingRefused):
                db.prepare_replacement(
                    replace(next_order, issuance=order.issuance), KeyStore(PROFILE)
                )
            db.prepare_replacement(next_order, KeyStore(PROFILE))
        replacement = Receipt(uid(4), uid(104), int(time.time()) + 300)
        system.users[old.thread] = hosting.Reservation(
            old.thread, uid(4), "leased4", uid(104), replacement.deadline
        )
        with closing(Assignments(tmp_path)) as db:
            await service(db, system, Writer()).replace_hosted(next_order, replacement)
        with closing(Assignments(tmp_path)) as db:
            app = service(db, system, Writer())
            await app.reconcile()
            assert {user.identity for user in app.users()} == {uid(2), uid(4)}
            assert await app.create(request=old.request) == old.thread
            assert db.bound(old.thread, uid(104), uid(204))
            for spent in (order, next_order):
                with pytest.raises(BindingRefused):
                    db.prepare_replacement(spent, KeyStore(PROFILE))

    asyncio.run(run())
