"""Installation-specific authorization and mounting without an embedded site."""

import asyncio
import json
import os
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import pytest
from domain_delegation import Caller, encode, validate
from domain_delegation.enrollment import Enrollment, assignments
from domain_delegation.publisher import Service
from domain_delegation.schema import Message, Refused, mapping, sequence
from domain_delegation.transport import Publisher

from administrative import __main__ as publisher
from domain_agent_server import delegation
from domain_agent_server.assignments import Assignments
from domain_agent_server.installation import Installation
from tools.synthetic import SITE, installation


def other_site() -> Installation:
    return Installation.parse(
        {
            "owner": str(UUID(int=17)),
            "generation": str(UUID(int=18)),
            "target": "development",
            "operations": ["check-thread-binding"],
            "responsible": {"kind": "group", "id": str(UUID(int=19))},
            "directory": "/run/apps/development",
            "publisherUid": 50712,
            "receiver": {"account": "development-notify", "port": 4100},
        }
    )


@pytest.mark.parametrize(
    "change",
    [
        {"owner": None},
        {"operations": ["exec"]},
        {"operations": ["check-thread-binding"] * 2},
        {"owner": str(UUID(int=0))},
        {"generation": "invalid"},
        {"target": "other app"},
        {"target": "x;echo"},
        {"publisherUid": False},
        {"publisherUid": 65534},
        {"publisherUid": 0},
        {"directory": "run/owner"},
        {"directory": "/run/../alias"},
        {"directory": "/run//duplicate"},
        {"directory": "/run/" + "a" * 100},
        {"responsible": {"kind": "project", "id": str(UUID(int=3))}},
        {"responsible": {}},
        {"receiver": {"account": "test", "port": True}},
        {"receiver": {"account": "Test", "port": 10}},
        {"receiver": {"account": "test", "port": 65536}},
        {"unreviewed": True},
    ],
)
def test_reject_invalid_installation(change: Message):
    with pytest.raises(ValueError):
        Installation.parse(installation() | change)


def test_missing_or_ambiguous_installation(tmp_path: Path):
    path = tmp_path / "installation.json"
    with pytest.raises(ValueError):
        Installation.read(path)
    for key in installation():
        data = installation()
        del data[key]
        with pytest.raises(ValueError):
            Installation.parse(data)
    body = json.dumps(installation())
    for raw in ('{"target":"threads",' + body[1:], body + " " * 8192):
        path.write_text(raw)
        with pytest.raises(ValueError):
            Installation.read(path)
    path.write_text(body)
    assert Installation.read(path) == SITE


def test_replacement_policy_cannot_reuse_a_verified_profile():
    for change in [
        {"responsible": {"kind": "group", "id": str(SITE.responsible)}},
        {"directory": "/run/app/updated"},
        {"target": "replacement"},
        {"generation": str(UUID(int=15))},
        {"publisherUid": SITE.publisher + 1},
        {"receiver": {"account": "renamed", "port": SITE.port}},
    ]:
        updated = Installation.parse(installation() | change)
        assert updated.revision != SITE.revision
        assert updated.notification_endpoint != SITE.notification_endpoint
        with pytest.raises(Refused):
            updated.verify(SITE.digest)
        updated.verify(updated.digest)


def test_two_independent_installations(tmp_path: Path):
    second = other_site()
    assert second.endpoint != SITE.endpoint
    with closing(Assignments(tmp_path)) as db:
        for local, foreign in [(SITE, second), (second, SITE)]:
            caller = Caller(local.route, UUID(int=22))
            packet = caller.query()
            response = asyncio.run(delegation.answer(local, db, (), encode(packet)))
            (offer,) = sequence(validate(packet, response)["result"], 1)
            assert mapping(offer)["responsible"] == local.principal
            assert mapping(offer)["revision"] == str(local.revision)
            assert mapping(offer)["eligibility"] == "ineligible"
            with pytest.raises(Refused):
                asyncio.run(delegation.answer(foreign, db, (), encode(packet)))


def test_publisher_follows_exactly_one_live_app_route():
    route = other_site().route
    service = Service(route.owner, route.generation)
    active = Publisher(route, os.geteuid())
    with patch.object(Enrollment, "current", return_value={route.target: active}):
        assert publisher.current(service) == active
        assert publisher.mount(service) == publisher.ROOT / str(route.owner)
    alias = replace(active, route=replace(route, target="alias"))
    for entries in [
        {},
        {route.target: active, "alias": alias},
        {route.target: replace(active, uid=active.uid + 1)},
        {route.target: replace(active, route=replace(route, resource="host"))},
        {route.target: replace(active, route=SITE.route)},
        {route.target: replace(active, route=replace(route, generation=UUID(int=21)))},
    ]:
        with patch.object(Enrollment, "current", return_value=entries), pytest.raises(Refused):
            publisher.current(service)


def test_route_drift_refused_before_connecting():
    service = Service(SITE.route.owner, SITE.route.generation)
    local = Publisher(SITE.route, os.geteuid())
    with (
        patch.object(publisher, "current", return_value=local),
        patch.object(publisher, "controller") as connect,
    ):
        with pytest.raises(Refused):
            publisher.forward(service, Caller(other_site().route, UUID(int=22)).query())
        connect.assert_not_called()


def test_simultaneous_enrollments_and_independent_withdrawal(tmp_path: Path):
    root = tmp_path / "authorities"
    tmp_path.chmod(0o700)
    root.mkdir(mode=0o700)
    registry = Enrollment(root, os.geteuid())
    first = Publisher(SITE.route, os.geteuid() + 1)
    second = Publisher(other_site().route, os.geteuid())
    registry.record.touch(mode=0o600, exist_ok=False)
    registry.record.write_bytes(assignments((first, second)))
    service = Service(second.route.owner, second.route.generation, registry)
    assert publisher.current(service) == second
    registry.record.chmod(0o660)
    with pytest.raises(Refused):
        publisher.current(service)
    registry.record.chmod(0o600)
    assert registry.lookup(first.route.target) == first
    with pytest.raises(Refused):
        assignments(
            (first, replace(second, route=replace(second.route, target=first.route.target)))
        )
    registry.record.write_bytes(assignments((second,)))
    with pytest.raises(KeyError):
        registry.lookup(first.route.target)
    assert publisher.current(service) == second
    registry.record.write_bytes(assignments(()))
    with pytest.raises(Refused):
        publisher.current(service)
