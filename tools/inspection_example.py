"""A synthetic, offline owner. Never point these sample actors at a deployment."""

from dataclasses import replace
from pathlib import Path
from uuid import UUID, uuid4

from domain_approvals import Group, Outcome, Respondent
from domain_delegation import (
    Caller,
    Invocation,
    Operation,
    Route,
    Ticket,
    dispatch,
    encode,
    validate,
)
from domain_delegation.roster import Duties, Roster
from domain_delegation.schema import Message, key, mapping, sequence

from domain_agent_server_administration.controller import ACTION, Controller
from domain_agent_server_administration.inspection import Inspections, Policy

OWNER, GENERATION, HUMAN, AGENT, TEAM, ADMIN, PORTAL, USER, OTHER = (
    UUID(int=n) for n in range(501, 510)
)
ROUTE = Route(OWNER, GENERATION, "inspection-" + OWNER.hex, "controller")
CALLER = Caller(ROUTE, USER)
DUTIES = Duties(ROUTE, frozenset({HUMAN}), frozenset({TEAM}))
REVIEWER = Respondent(HUMAN, PORTAL)
PROFILE = Policy(
    DUTIES,
    TEAM,
    frozenset({ADMIN}),
    frozenset({USER}),
    frozenset({PORTAL}),
    60,
    Controller(Path("/run/instance/binding.sock"), 12345, "a" * 64),
)


class Site:
    def __init__(self, root: Path):
        root.chmod(0o700)
        self.profile: Policy | None = PROFILE
        self.now = 100
        self.reachable = frozenset({USER, HUMAN, AGENT})
        self.active = {USER, HUMAN, AGENT, OTHER, ADMIN}
        self.owner = Inspections(
            OWNER, root, lambda: self.profile, self.active.__contains__, self.roster
        )
        self.owner.enroll()
        self.grantor = self.owner.grantor(lambda: self.now, 120)
        self.ticket = Ticket(CALLER, uuid4())

    def roster(self, duties: Duties) -> Roster:
        members = frozenset({USER, HUMAN, AGENT})
        return Roster(
            duties,
            frozenset((person, 1000 + person.int) for person in members),
            frozenset({Group(TEAM, members)}),
            self.reachable,
            agents=frozenset({AGENT, USER}),
        )

    def request(self) -> Invocation:
        query = CALLER.query()
        reply = validate(query, dispatch(CALLER, self.grantor, encode(query)))
        (item,) = sequence(reply["result"])
        offer = Operation(mapping(item))
        assert offer.describe()["approval"] == "required"
        terms: Message = {"scope": ACTION, "seconds": 30}
        packet = CALLER.request(self.ticket.identifier, offer, USER, terms)
        response = validate(packet, dispatch(CALLER, self.grantor, encode(packet)))
        result = mapping(response["result"])
        assert result["state"] in {"pending", "blocked"} and result["reference"] is None
        return Invocation(self.ticket, USER, offer, offer.bind(terms))

    def decide(
        self, respondent: Respondent = REVIEWER, result: Outcome = Outcome.APPROVED
    ) -> None:
        request = self.grantor.inspect(self.ticket.identifier, respondent)
        self.grantor.decide(self.ticket.identifier, respondent, request.fingerprint, result, 115)

    def lease(self) -> UUID:
        self.request()
        self.decide()
        return key(self.grantor.fulfill(self.ticket)["reference"])

    def run(self, reference: UUID, caller: Caller = CALLER, /, **extra: object) -> Message:
        packet: Message = {
            "version": 1,
            "command": "admin",
            "action": "run",
            "id": str(reference),
            "resource": caller.route.resource,
            "identity": str(caller.identity),
            "operation": ACTION,
        }
        return self.owner.run(self.grantor, caller, packet | extra)


def exercise(directory: Path, controller: Controller) -> None:
    site = Site(directory)
    site.profile = replace(PROFILE, controller=controller)
    reference = site.lease()
    assert site.run(reference)["result"] is True
    assert site.grantor.revoke(site.ticket, ADMIN)["state"] == "revoked"
    try:
        site.run(reference)
    except ValueError:
        return
    raise AssertionError("Revoked inspection accepted")
