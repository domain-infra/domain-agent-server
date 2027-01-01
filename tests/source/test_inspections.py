"""Executable private owner example. All identifiers and parties are synthetic."""

import asyncio
import hashlib
import json
import os
import socket
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest
from domain_approvals import Outcome, Respondent
from domain_delegation import (
    Caller,
    Invocation,
    Operation,
    encode,
)
from domain_delegation.ledger import Effect
from domain_delegation.schema import Message, Refused, key

from domain_agent_server import delegation
from domain_agent_server.assignments import Assignments
from domain_agent_server.installation import Installation
from domain_agent_server_administration.controller import ACTION, Controller
from domain_agent_server_administration.inspection import Inspections
from tools.inspection_example import (
    ADMIN,
    AGENT,
    CALLER,
    DUTIES,
    HUMAN,
    OTHER,
    PORTAL,
    PROFILE,
    REVIEWER,
    ROUTE,
    USER,
    Site,
    exercise,
)
from tools.synthetic import SITE, installation


@pytest.fixture
def site(tmp_path: Path) -> Site:
    return Site(tmp_path)


@pytest.mark.parametrize("respondent", [REVIEWER, Respondent(AGENT)])
def test_controller_lease(site: Site, respondent: Respondent):
    inv = site.request()
    assert set(site.grantor.recipients(inv.ticket)) == {HUMAN, AGENT}
    with patch.object(Controller, "verify", autospec=True) as verify:
        with pytest.raises(ValueError):
            site.run(inv.ticket.identifier)
        with pytest.raises(ValueError):
            site.owner.direct(CALLER)
        verify.assert_not_called()
        site.decide(respondent)
        with pytest.raises(ValueError):
            site.decide(Respondent(AGENT), Outcome.DENIED)
        result = site.grantor.fulfill(inv.ticket)
        assert result["deadline"] == 130 and result["use"] == "lease"
        ref = key(result["reference"])
        assert site.grantor.request(inv) == result == site.grantor.fulfill(inv.ticket)
        assert site.run(ref)["result"] is True
        site.owner.direct(Caller(ROUTE, ADMIN))
        assert verify.call_count == 2
        verify.assert_called_with(PROFILE.controller)
        with pytest.raises(ValueError):
            site.grantor.revoke(site.ticket, USER)
        assert site.grantor.revoke(site.ticket, ADMIN)["state"] == "revoked"
        with pytest.raises(ValueError):
            site.run(ref)
        assert verify.call_count == 2


@pytest.mark.parametrize("change", ["scope", "duration", "offer", "consumer", "terms"])
def test_contract_is_immutable(site: Site, change: str):
    inv = site.request()
    if change == "offer":
        bad = replace(inv, offer=Operation(inv.offer.describe() | {"approval": "standing"}))
    elif change == "consumer":
        bad = replace(inv, consumer=OTHER)
    else:
        terms = dict(inv.terms)
        terms.update(
            {"scope": {"scope": "restart"}, "duration": {"seconds": 61}, "terms": {"extra": "x"}}[
                change
            ]
        )
        bad = replace(inv, terms=tuple(sorted(terms.items())))
    with pytest.raises(ValueError):
        site.grantor.request(bad)
    assert site.grantor.status(site.ticket)["state"] == "pending"


def test_current_duties_and_denial(site: Site):
    site.reachable = frozenset({USER})
    site.request()
    assert site.grantor.status(site.ticket)["state"] == "blocked"
    site.reachable |= {AGENT}
    assert site.grantor.recipients(site.ticket) == (AGENT,)
    for who in (REVIEWER, Respondent(USER), Respondent(AGENT, OTHER)):
        with pytest.raises(ValueError):
            site.decide(who)
    site.decide(Respondent(AGENT), Outcome.DENIED)
    assert site.grantor.fulfill(site.ticket)["state"] == "denied"


def test_agent_cannot_be_represented_by_a_portal(site: Site):
    inv = site.request()
    with pytest.raises(Refused):
        site.decide(Respondent(AGENT, PORTAL))
    assert site.grantor.status(inv.ticket)["state"] == "pending"
    site.decide(Respondent(AGENT))
    assert site.grantor.fulfill(inv.ticket)["state"] == "active"


def test_missing_collector_excludes_humans_without_blocking_agents(site: Site):
    site.profile = replace(PROFILE, collectors=frozenset())
    inv = site.request()
    assert site.grantor.recipients(inv.ticket) == (AGENT,)
    with pytest.raises(Refused):
        site.decide(REVIEWER)
    site.reachable = frozenset({HUMAN, USER})
    assert site.grantor.status(inv.ticket)["state"] == "blocked"


@pytest.mark.parametrize("portal", [True, False])
@pytest.mark.parametrize("agent", [True, False])
def test_current_and_proposed_review_channels_match(site: Site, portal: bool, agent: bool):
    if not portal:
        site.profile = replace(PROFILE, collectors=frozenset())
    if not agent:
        site.reachable = frozenset({HUMAN, USER})
    inv = site.request()
    proposed = replace(site.roster(DUTIES), proposed=True)
    raw = proposed.encode(uuid4().bytes)
    data: Message = {"version": 1, "command": "check-reviewers", "projection": json.loads(raw)}
    covered = portal or agent
    assert bool(site.grantor.recipients(inv.ticket)) is covered
    # Proposed coverage cannot consult a live System while publication is locked.
    isolated = replace(
        site.owner,
        observe_duties=Mock(side_effect=AssertionError),
        active=Mock(side_effect=AssertionError),
    )
    local = isolated.grantor(site.grantor.clock, site.grantor.ttl)
    assert isolated.coverage(local, data) == {
        "version": 1,
        "covered": covered,
        "projection_sha256": hashlib.sha256(raw).hexdigest(),
    }
    with pytest.raises(Refused):
        isolated.coverage(site.grantor, data)
    site.profile = None
    with pytest.raises(Refused):
        site.owner.coverage(site.grantor, data)


def test_stale_decision(site: Site):
    site.request()
    site.decide()
    site.reachable = frozenset({AGENT})
    assert site.grantor.fulfill(site.ticket)["state"] == "revoked"


def test_discovery_and_enrollment(site: Site):
    (offer,) = site.grantor.describe(Caller(ROUTE, OTHER))
    assert offer.describe()["eligibility"] == "ineligible"
    with pytest.raises(ValueError):
        offer.bind({"scope": ACTION, "seconds": 1})
    assert not site.grantor.describe(Caller(ROUTE, PORTAL))
    assert not site.grantor.describe(Caller(replace(ROUTE, generation=uuid4()), USER))
    site.profile = None
    assert not site.grantor.describe(CALLER)
    with pytest.raises(ValueError):
        site.owner.direct(Caller(ROUTE, ADMIN))
    with pytest.raises(FileExistsError):
        site.owner.enroll()


@pytest.mark.parametrize(
    "change", ["expired", "disabled", "generation", "controller", "subject", "terms", "collector"]
)
def test_fence_at_use(site: Site, change: str):
    ref = site.lease()
    match change:
        case "expired":
            site.now = 130
        case "disabled":
            site.profile = None
        case "generation":
            site.profile = replace(
                PROFILE, duties=replace(DUTIES, route=replace(ROUTE, generation=uuid4()))
            )
        case "controller":
            site.profile = replace(
                PROFILE, controller=replace(PROFILE.controller, installation="b" * 64)
            )
        case "subject":
            site.active.remove(USER)
        case "terms":
            site.profile = replace(PROFILE, maximum=29)
        case "collector":
            site.profile = replace(PROFILE, collectors=frozenset())
        case _:
            pytest.fail("Unknown change")
    with patch.object(Controller, "verify") as verify:
        with pytest.raises(ValueError):
            site.run(ref)
        verify.assert_not_called()
    assert site.grantor.status(site.ticket)["state"] == (
        "expired" if change == "expired" else "revoked"
    )


def test_refuse_other_operations_and_users(site: Site):
    ref = site.lease()
    with patch.object(Controller, "verify") as verify:
        for caller in (Caller(ROUTE, OTHER), Caller(replace(ROUTE, target="different"), USER)):
            with pytest.raises(ValueError):
                site.run(ref, caller)
        for extra in (
            {"operation": "restart"},
            {"identity": str(ADMIN)},
            {"version": True},
            {"command": "exec"},
            {"shell": "id"},
        ):
            with pytest.raises(ValueError):
                site.run(ref, **extra)
        verify.assert_not_called()


def test_lost_acknowledgment_recovers_exact_effect(site: Site):
    inv = site.request()
    site.decide()

    def interrupted(self: Inspections, invocation: Invocation, effect: Effect) -> None:
        provision(self, invocation, effect)
        raise TimeoutError

    provision = Inspections.provision
    with patch.object(Inspections, "provision", interrupted), pytest.raises(TimeoutError):
        site.grantor.fulfill(inv.ticket)
    restarted = site.owner.grantor(lambda: site.now, 120)
    assert restarted.fulfill(inv.ticket)["state"] == "reconcile"
    reply = restarted.reconcile(inv.ticket)
    assert reply["state"] == "active" and restarted.request(inv) == reply
    site.owner.records.rename(site.owner.directory / "offline")
    with pytest.raises(FileNotFoundError):
        site.run(key(reply["reference"]))
    assert not site.owner.records.exists()


@pytest.mark.parametrize("inspector", [0, True, 65534, SITE.publisher, None, -1, 2**32])
def test_distinct_inspector(inspector: object):
    with pytest.raises(ValueError):
        Installation.parse(installation() | {"inspectorUid": inspector})


@pytest.mark.parametrize(
    "change",
    [
        "stale",
        "command",
        "version",
        "publisher",
        "disabled",
        "missing",
        "other",
        "unhealthy",
        "valid",
    ],
)
def test_controller_wire(tmp_path: Path, change: str):
    local = Installation.parse(installation() | {"inspectorUid": os.geteuid()})
    assert local.digest != SITE.digest and local.revision != SITE.revision
    probe = Controller(tmp_path / "binding.sock", os.geteuid(), local.digest)
    verify = Mock()
    if change == "unhealthy":
        verify.side_effect = OSError
    if change == "disabled":
        local = SITE
    if change == "other":
        local = replace(local, inspector=os.geteuid() + 1)
    with (
        closing(Assignments(tmp_path)) as db,
        socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener,
        ThreadPoolExecutor(1) as pool,
    ):
        listener.settimeout(3)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        listener.bind(str(probe.endpoint))
        listener.listen()

        def serve() -> None:
            peer, _ = listener.accept()
            with peer:
                peer.setblocking(False)
                asyncio.run(
                    delegation.handle(local, peer, db, (), None if change == "missing" else verify)
                )

        done = pool.submit(serve)
        if change == "valid":
            exercise(tmp_path, probe)
            done.result(timeout=4)
            verify.assert_called_once_with()
            return
        if change in ("version", "command", "publisher"):
            packet: Message = {
                "version": True if change == "version" else 1,
                "action": ACTION,
                "installation": local.digest,
                "challenge": str(uuid4()),
            }
            if change == "command":
                packet["exec"] = "id"
            if change == "publisher":
                packet = Caller(local.route, USER).query()
            with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as peer:
                peer.connect(str(probe.endpoint))
                peer.send(encode(packet))
        else:
            with pytest.raises((ValueError, OSError)):
                replace(
                    probe, installation="f" * 64 if change == "stale" else local.digest
                ).verify()
        with pytest.raises((Refused, KeyError, OSError)):
            done.result(timeout=4)
        assert verify.call_count == int(change == "unhealthy")


def test_coverage_unavailable_at_use_preserves_independent_admin(site: Site):
    ref = site.lease()
    site.reachable = frozenset({USER})
    with patch.object(Controller, "verify") as verify:
        with pytest.raises(ValueError):
            site.run(ref)
        verify.assert_not_called()
        site.owner.direct(Caller(ROUTE, ADMIN))
        verify.assert_called_once_with()


def test_administrative_package_is_not_controller_code():
    from domain_devtools.administration import Revision
    from domain_devtools.components import scope

    from tools.administration import PLACEMENTS

    before = Revision(Path.cwd(), "a" * 40)
    after = Revision(Path.cwd(), "b" * 40)
    with patch.object(
        Revision,
        "changes_since",
        return_value=("packages/domain-agent-server-administration/pyproject.toml",),
    ):
        assert scope(PLACEMENTS, "review", before, after).required == {"administrative"}
