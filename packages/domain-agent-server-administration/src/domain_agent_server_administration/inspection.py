"""A bounded app lease. Its reference has no authority outside the live owner."""

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid5

from domain_approvals import canonical, identity
from domain_delegation import Caller, Invocation, Operation, Route
from domain_delegation.coverage import check_coverage
from domain_delegation.fulfillment import Grantor, Reviewers, individuals
from domain_delegation.ledger import Effect, initialize
from domain_delegation.roster import Duties, Roster
from domain_delegation.schema import Message, Refused, check, key, natural
from domain_records.state import transaction

from domain_agent_server_administration.controller import ACTION, Controller

ROLE = 0x43535631


@dataclass(frozen=True, slots=True)
class Policy:
    """The private owner supplies these choices. None for consumers explicitly admits all active users."""

    duties: Duties
    responsible: UUID
    administrators: frozenset[UUID]
    consumers: frozenset[UUID] | None
    collectors: frozenset[UUID]
    maximum: int
    controller: Controller

    def __post_init__(self) -> None:
        check(self.responsible in self.duties.individuals | self.duties.groups)
        check(0 < natural(self.maximum) <= 86400)
        check(bool(self.administrators))
        for people in (self.administrators, self.collectors):
            check(type(people) is frozenset)
        check(self.consumers is None or type(self.consumers) is frozenset)
        for subject in self.administrators | self.collectors | (self.consumers or frozenset()):
            identity(subject)
            check(subject not in self.duties.groups and subject != self.duties.route.owner)
        check(
            self.collectors.isdisjoint(
                self.duties.individuals | self.administrators | (self.consumers or frozenset())
            )
        )

    @property
    def revision(self) -> UUID:
        """Any change to effective terms requires fresh approval. Never publish the roster."""
        return uuid5(
            self.duties.route.generation,
            canonical(
                {
                    "version": 2,
                    "action": ACTION,
                    "route": self.duties.route.envelope(),
                    "individuals": sorted(map(str, self.duties.individuals)),
                    "groups": sorted(map(str, self.duties.groups)),
                    "responsible": str(self.responsible),
                    "administrators": sorted(map(str, self.administrators)),
                    "consumers": None
                    if self.consumers is None
                    else sorted(map(str, self.consumers)),
                    "collectors": sorted(map(str, self.collectors)),
                    "maximum": self.maximum,
                    "controller": self.controller.installation,
                    "uid": self.controller.uid,
                    "endpoint": str(self.controller.endpoint),
                }
            ),
        )

    def offer(self, actor: UUID) -> Operation:
        eligible = self.consumers is None or actor in self.consumers
        return Operation(
            {
                "operation": "lease",
                "revision": str(self.revision),
                "description": "Temporarily verify this controller's runtime and published login. Returns readiness only. No commands or thread access.",
                "responsible": {
                    "kind": "user" if self.responsible in self.duties.individuals else "group",
                    "id": str(self.responsible),
                },
                "eligibility": "requestable" if eligible else "ineligible",
                "approval": "required",
                "lifetime": "lease",
                "renewable": False,
                "inputs": {
                    "scope": {"type": "fixed", "value": ACTION},
                    "seconds": {"type": "integer", "min": 1, "max": self.maximum},
                },
                "requires": [],
            }
        )


@dataclass(frozen=True, slots=True)
class Inspections:
    """All identity arguments come from authenticated adapters. Re-read private enrollment on every path."""

    owner: UUID
    directory: Path
    current: Callable[[], Policy | None]
    active: Callable[[UUID], bool]
    observe_duties: Callable[[Duties], Roster]

    @property
    def records(self) -> Path:
        return self.directory / "inspections.sqlite"

    def enroll(self) -> None:
        """Only at initial enrollment. A missing database is never replaced on a live path."""
        initialize(self.directory / "requests.sqlite", self.owner)
        with transaction(self.records, ROLE, create=True) as db:
            db.execute(
                "CREATE TABLE enrollment(slot INTEGER PRIMARY KEY CHECK(slot=1),owner TEXT NOT NULL) STRICT"
            )
            db.execute("INSERT INTO enrollment VALUES (1,?)", (str(self.owner),))
            db.execute("""CREATE TABLE inspections(
             reference TEXT PRIMARY KEY, fingerprint TEXT UNIQUE NOT NULL,
             consumer TEXT NOT NULL, deadline INTEGER NOT NULL
             ) STRICT""")

    def grantor(self, clock: Callable[[], int], ttl: int) -> Grantor:
        return Grantor(self.owner, self.directory / "requests.sqlite", self, clock, ttl)

    def policy(self, route: Route, actor: UUID) -> Policy | None:
        policy = self.current()
        if (
            policy is None
            or route.owner != self.owner
            or policy.duties.route != route
            or actor in policy.collectors
            or self.active(actor) is not True
        ):
            return None
        return policy

    def describe(self, caller: Caller) -> tuple[Operation, ...]:
        policy = self.policy(caller.route, caller.identity)
        return () if policy is None else (policy.offer(caller.identity),)

    def require(self, inv: Invocation) -> Policy:
        caller = inv.ticket.caller
        policy = self.policy(caller.route, caller.identity)
        if policy is None:
            raise ValueError("Inspections unavailable")
        check(caller.identity == inv.consumer and inv.offer == policy.offer(inv.consumer))
        check(inv.offer.bind(dict(inv.terms)) == inv.terms)
        return policy

    def authorize(self, invocation: Invocation) -> bool:
        try:
            self.require(invocation)
        except ValueError:
            return False
        return True

    def reviewers(self, invocation: Invocation) -> Reviewers:
        policy = self.require(invocation)
        roster = self.observe_duties(policy.duties)
        check(roster.duties == policy.duties)
        if not policy.collectors:
            roster = roster.agents_only()
        return roster.reviewers(
            invocation,
            policy.duties,
            delegations=frozenset(
                (collector, person)
                for collector in policy.collectors
                for person in roster.reachable - roster.agents
            ),
        )

    def coverage(self, grantor: Grantor, packet: Message) -> Message:
        """A verified human needs a trusted portal. An agent reviews directly."""
        check(grantor.authority is self and packet.get("command") == "check-reviewers")
        policy = self.current()
        if policy is None:
            raise Refused
        reply = check_coverage(
            grantor,
            policy.duties,
            packet,
            lambda who, _uid: who not in policy.collectors,
            agents_only=not policy.collectors,
        )
        check(self.current() == policy)
        return reply

    def purpose(self, invocation: Invocation) -> str:
        self.require(invocation)
        return "lease"

    def provision(self, invocation: Invocation, effect: Effect) -> None:
        """Commit independent evidence, never command authority. The grantor must also admit every use."""
        check(effect.purpose == "lease" and effect.consumer == invocation.consumer)
        with transaction(self.records, ROLE) as db:
            check(
                db.execute(
                    "SELECT 1 FROM enrollment WHERE slot=1 AND owner=?", (str(self.owner),)
                ).fetchone()
                is not None
            )
            self.require(invocation)
            db.execute(
                "INSERT INTO inspections VALUES (?,?,?,?)",
                (str(effect.reference), effect.fingerprint, str(effect.consumer), effect.deadline),
            )

    def observe(self, reference: UUID) -> Effect | None:
        with transaction(self.records, ROLE) as db:
            check(
                db.execute(
                    "SELECT 1 FROM enrollment WHERE slot=1 AND owner=?", (str(self.owner),)
                ).fetchone()
                is not None
            )
            row = db.execute(
                "SELECT * FROM inspections WHERE reference=?", (str(reference),)
            ).fetchone()
            if row is None:
                return None
            return Effect(
                reference,
                row["fingerprint"],
                key(row["consumer"]),
                natural(row["deadline"]),
                "lease",
            )

    def administrator(self, actor: UUID, invocation: Invocation) -> bool:
        policy = self.policy(invocation.ticket.caller.route, actor)
        return policy is not None and actor in policy.administrators

    def direct(self, caller: Caller) -> None:
        policy = self.policy(caller.route, caller.identity)
        if policy is None or caller.identity not in policy.administrators:
            raise Refused
        policy.controller.verify()

    def run(self, grantor: Grantor, caller: Caller, request: Message) -> Message:
        """The fixed System admin run protocol. Never use a caller-selected function or account."""
        check(grantor.authority is self)
        reference = key(request["id"])
        expected: Message = {
            "version": 1,
            "command": "admin",
            "action": "run",
            "identity": str(caller.identity),
            "resource": caller.route.resource,
            "id": str(reference),
            "operation": ACTION,
        }
        check(type(request["version"]) is int and request == expected)

        def verify(inv: Invocation, effect: Effect) -> None:
            check(inv.ticket.caller == caller and effect.reference == reference)
            check(bool(individuals(self.reviewers(inv).resolve(inv))))
            policy = self.require(inv)
            check(effect.deadline is not None and natural(grantor.clock()) < effect.deadline)
            policy.controller.verify()

        grantor.use(caller.identity, reference, verify)
        return expected | {"result": True}
