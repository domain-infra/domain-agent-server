"""An authenticated individual can check only their own currently witnessed binding."""

import asyncio
import json
import os
import socket
import subprocess
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import pytest
from domain_delegation import Caller, Indeterminate, encode, validate
from domain_delegation.schema import Message, Refused, mapping, sequence
from domain_devtools.administration import Revision, Target

from domain_agent_server import delegation as service
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import BindingRefused, DomainUser
from domain_agent_server.installation import Installation
from domain_agent_server.models import Choice
from tools.administration import Deployment
from tools.synthetic import SITE, installation

USER = DomainUser(
    str(SITE.responsible),
    "fixture",
    "host",
    22,
    Path("/keys"),
    Path("/stock"),
    contact_binding=str(UUID(int=7)),
)
ACTOR = Caller(SITE.route, UUID(USER.identity))
TICKET = UUID(int=8)
ASSIGNMENT, THREAD, CHALLENGE, TURN = (str(UUID(int=i)) for i in range(11, 15))


def seed(db: Assignments) -> Message:
    db.submit(ASSIGNMENT, USER.identity, None)
    db.stage(ASSIGNMENT, USER.identity, THREAD, Choice("fixture", "normal"), USER.contact_binding)
    db.witnessed(THREAD, USER.contact_binding, CHALLENGE, TURN)
    db.activate(USER.identity, THREAD, USER.contact_binding, CHALLENGE)
    (offer,) = service.Checks(SITE, db, USER).describe(ACTOR)
    return ACTOR.request(TICKET, offer, ACTOR.identity, {})


def call(db: Assignments, packet: Message, site: Installation = SITE) -> Message:
    raw = asyncio.run(service.answer(site, db, (USER,), encode(packet)))
    assert all(
        x.encode() not in raw for x in (THREAD, CHALLENGE, USER.contact_binding, TURN, ASSIGNMENT)
    )
    return validate(packet, raw)


def test_confirm_then_read_after_disconnect(tmp_path: Path):
    status = ACTOR.query("status", TICKET)
    with patch.object(service.contact, "verified", return_value=CHALLENGE) as fresh:
        with closing(Assignments(tmp_path)) as db:
            request = seed(db)
            with pytest.raises(BindingRefused):
                call(db, status)
            first = mapping(call(db, request)["result"])
            assert first["use"] == "binding" and first["state"] == "active"
        with closing(Assignments(tmp_path)) as db:
            assert call(db, status)["result"] == call(db, request)["result"] == first
            fresh.assert_awaited_with(USER, THREAD)
            db.withdraw(ASSIGNMENT, USER.identity)
            with pytest.raises(Refused):
                call(db, status)
            (offer,) = sequence(call(db, ACTOR.query())["result"], 1)
            assert mapping(offer)["eligibility"] == "ineligible"


@pytest.mark.parametrize(
    "change",
    [
        {"target": "other"},
        {"owner": str(TICKET)},
        {"generation": str(TICKET)},
        {"revision": str(TICKET)},
        {"consumer": str(TICKET)},
        {"identity": str(TICKET)},
        {"terms": {"thread": THREAD}},
        {"operation": "run"},
        {"action": "approve"},
        {"resource": "lease"},
        {"command": "exec"},
    ],
)
def test_no_other_scope(tmp_path: Path, change: Message):
    with closing(Assignments(tmp_path)) as db, patch.object(service.contact, "verified") as fresh:
        packet = seed(db) | change
        with pytest.raises((ValueError, Indeterminate)):
            call(db, packet)
        fresh.assert_not_awaited()


@pytest.mark.parametrize("failure", ["withdraw", "changed", "down"])
def test_contact_failure_cannot_issue_receipt(tmp_path: Path, failure: str):
    with closing(Assignments(tmp_path)) as db:
        packet = seed(db)

        async def changed(user: DomainUser, thread: str) -> str:
            if failure == "withdraw":
                db.withdraw(ASSIGNMENT, user.identity)
                return CHALLENGE
            if failure == "down":
                raise BindingRefused
            return TURN

        with (
            patch.object(service.contact, "verified", changed),
            pytest.raises((BindingRefused, Refused, Indeterminate)),
        ):
            call(db, packet)
        with pytest.raises(BindingRefused):
            db.binding_check(
                str(TICKET),
                USER.identity,
                THREAD,
                USER.contact_binding,
                CHALLENGE,
                str(SITE.revision),
                create=False,
            )


@pytest.mark.parametrize("allowed", [True, False])
def test_authenticate_publisher_before_dispatch(tmp_path: Path, allowed: bool):
    with closing(Assignments(tmp_path)) as db:
        seed(db)
        sender, peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        with sender, peer:
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
            peer.setblocking(False)
            sender.settimeout(1)
            sender.send(encode(ACTOR.query()))
            local = replace(SITE, publisher=os.geteuid() + int(not allowed))
            operation = service.handle(local, peer, db, (USER,))
            if allowed:
                asyncio.run(operation)
                assert validate(ACTOR.query(), sender.recv(4096)) == call(db, ACTOR.query(), local)
            else:
                with pytest.raises(Refused):
                    asyncio.run(operation)


def test_both_required_unless_selected(tmp_path: Path):
    target, system = Target("controller"), Target("deployer")
    with pytest.raises(ValueError):
        Deployment(SITE, target, tmp_path, None)
    with pytest.raises(ValueError):
        Deployment(SITE, None, None, system)
    with (
        patch.object(Revision, "current", return_value=Revision(tmp_path, "a" * 40)),
        patch.object(Deployment, "controller", side_effect=["ready", "activated"]) as controller,
        patch.object(
            Deployment, "publisher", side_effect=["ready", OSError("hidden"), "ready", "activated"]
        ) as publisher,
    ):
        report = Deployment(SITE, target, tmp_path, system).run("deploy")
        assert not report.success and report.binding == "excluded"
        assert (
            report.components.operational == "activated"
            and report.components.administrative == "unverified"
        )
        assert "hidden" not in report.summary()
        repair = Deployment(SITE, None, None, system, "administrative").run("deploy")
        assert repair.success and repair.components.operational == "excluded"
        assert controller.call_count == 2 and publisher.call_count == 4
        assert all(
            item.args[0].commit == report.components.revision
            for item in controller.call_args_list + publisher.call_args_list
        )


def test_deployer_can_verify_route_without_a_thread(tmp_path: Path):
    system = Target("deployer", tmp_path / "system-config")
    deployment = Deployment(SITE, Target("controller"), tmp_path, system)
    with closing(Assignments(tmp_path)) as db:
        (offer,) = service.Checks(SITE, db, None).describe(ACTOR)
    assert offer.describe()["eligibility"] == "ineligible"
    reply = json.dumps(ACTOR.query() | {"result": [offer.describe()]}).encode()
    with (
        patch.object(Revision, "current", return_value=Revision(tmp_path, "a" * 40)),
        patch.object(Deployment, "controller", side_effect=["ready", "unchanged", "healthy"]),
        patch.object(Deployment, "publisher", side_effect=["ready", "activated", "healthy"]),
        patch(
            "tools.binding_health.subprocess.run",
            return_value=subprocess.CompletedProcess([], 0, reply, b""),
        ) as ssh,
    ):
        installed = deployment.run("deploy")
        live = deployment.run("live")
        assert installed.success and live.success
        assert installed.binding == live.binding == "verified"
        assert ssh.call_count == 2
        for call in ssh.call_args_list:
            assert call.args[0] == [
                *system.ssh(),
                "/usr/local/bin/domain --require-version 1 access show --target threads --operation check-thread-binding",
            ]
            assert call.kwargs["input"] == b"" and call.kwargs["check"]
            assert 0 < call.kwargs["timeout"] <= 20


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "timeout",
        "owner",
        "generation",
        "revision",
        "responsible",
        "operation",
        "duplicate",
        "extra",
        "oversize",
        "stderr",
    ],
)
def test_full_placement_needs_a_verified_path(tmp_path: Path, fault: str):
    deployment = Deployment(SITE, Target("controller"), tmp_path, Target("deployer"))
    with closing(Assignments(tmp_path)) as db:
        (description,) = service.Checks(SITE, db, None).describe(ACTOR)
    offer = description.describe()
    reply = ACTOR.query() | {"result": [offer]}
    if fault in {"owner", "generation"}:
        reply[fault] = str(UUID(int=21))
    if fault == "revision":
        offer["revision"] = str(UUID(int=22))
    if fault == "responsible":
        offer["responsible"] = {"kind": "group", "id": str(SITE.responsible)}
    if fault == "operation":
        offer["operation"] = "other-operation"
    if fault == "extra":
        reply["result"] = [offer, offer]
    raw = json.dumps(reply).encode()
    if fault == "duplicate":
        raw = b'{"action":"show",' + raw[1:]
    if fault == "oversize":
        raw += b" " * 16384
    errors = b"private-diagnostic" if fault == "stderr" else b""
    with (
        patch.object(Revision, "current", return_value=Revision(tmp_path, "a" * 40)),
        patch.object(Deployment, "controller", side_effect=["ready", "activated", "healthy"]),
        patch.object(Deployment, "publisher", side_effect=["ready", "unchanged", "healthy"]),
        patch(
            "tools.binding_health.subprocess.run",
            return_value=subprocess.CompletedProcess([], 0, raw, errors),
        ) as ssh,
    ):
        if fault == "missing":
            ssh.side_effect = subprocess.CalledProcessError(1, "private-diagnostic")
        if fault == "timeout":
            ssh.side_effect = subprocess.TimeoutExpired("private-diagnostic", 20)
        installed = deployment.run("deploy")
        assert installed.components.operational == "activated"
        assert installed.components.administrative == "unchanged"
        live = deployment.run("live")
        for result in (installed, live):
            assert result.components.success and not result.success
            assert result.summary() == result.components.summary() + " binding=unverified"
            assert "private-diagnostic" not in result.summary()
        assert ssh.call_count == 2


def test_preflight_and_single_component_repairs_are_independent(tmp_path: Path):
    target, system = Target("controller"), Target("deployer")
    with (
        patch.object(Revision, "current", return_value=Revision(tmp_path, "a" * 40)),
        patch.object(Deployment, "controller", side_effect=["ready", "healthy"]),
        patch.object(Deployment, "publisher", side_effect=["ready", "healthy"]),
        patch("tools.administration.verify_binding_route") as verify,
    ):
        results = (
            Deployment(SITE, target, tmp_path, system).run("preflight"),
            Deployment(SITE, target, tmp_path, None, "operational").run("live"),
            Deployment(SITE, None, None, system, "administrative").run("live"),
        )
        assert all(result.success and result.binding == "excluded" for result in results)
        verify.assert_not_called()


def test_old_offer_cannot_cross_policy_replacement(tmp_path: Path):
    updated = replace(SITE, responsible=UUID(int=93))
    with closing(Assignments(tmp_path)) as db, patch.object(service.contact, "verified") as fresh:
        request = seed(db)
        with pytest.raises((ValueError, Indeterminate)):
            call(db, request, updated)
        fresh.assert_not_awaited()


def test_installed_but_disabled_operation_is_absent_and_refused(tmp_path: Path):
    disabled = Installation.parse(installation() | {"operations": list[str]()})
    with closing(Assignments(tmp_path)) as db, patch.object(service.contact, "verified") as fresh:
        request = seed(db)
        assert call(db, ACTOR.query(), disabled)["result"] == []
        for packet in (request, ACTOR.query("status", TICKET)):
            with pytest.raises(Refused):
                call(db, packet, disabled)
        fresh.assert_not_awaited()
