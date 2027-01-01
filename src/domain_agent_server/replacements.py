"""Owner approval to keep a verified stock thread after irreversible account loss."""

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

from domain_agent_server.binding import BindingRefused, reference
from domain_agent_server.repairs import Approval
from domain_agent_server.stock import Message, frame, mapping


@dataclass(frozen=True, slots=True)
class Replacement:
    prior: Approval
    app: str
    generation: str
    retirement: str
    issuance: str

    @classmethod
    def read(
        cls, home: Path, record: bytes, *, complete: bool
    ) -> tuple["Replacement", "Receipt | None"]:
        if len(record) > 1536 or record.count(b"\n") != 1:
            raise BindingRefused
        data = frame(record)
        result = mapping(data.pop("result", None)) if complete else None
        app, generation, retirement, issuance = (
            reference(data.pop(name, None))
            for name in ("app", "generation", "retirement", "recovery")
        )
        order = cls(Approval.parse(home, data), app, generation, retirement, issuance)
        return order, Receipt.read(order, result) if result is not None else None

    def identifiers(self) -> tuple[str, ...]:
        old = self.prior
        return (
            old.request,
            old.thread,
            old.identity,
            old.binding,
            old.challenge,
            self.app,
            self.generation,
            self.retirement,
            self.issuance,
        )

    def __post_init__(self) -> None:
        ids = self.identifiers()
        if len(set(ids)) != len(ids):
            raise BindingRefused

    def digest(self) -> bytes:
        fields = (*self.identifiers(), self.prior.settings.hex())
        return hashlib.sha256(json.dumps(fields, separators=(",", ":")).encode("ascii")).digest()

    def system_order(self, setup: str, login: str) -> Message:
        return {
            "version": 1,
            "app": self.app,
            "generation": self.generation,
            "retirement": self.retirement,
            "lost": self.prior.identity,
            "previous": self.prior.binding,
            "thread": self.prior.thread,
            "request": self.issuance,
            "setup_key": setup,
            "login_key": login,
        }


@dataclass(frozen=True, slots=True)
class Receipt:
    identity: str
    binding: str
    deadline: int

    @classmethod
    def read(cls, order: Replacement, data: Message) -> "Receipt":
        if (
            data.keys() != {"version", "request", "thread", "identity", "binding", "setup_until"}
            or type(data["version"]) is not int
            or data["version"] != 1
            or data["request"] != order.issuance
            or data["thread"] != order.prior.thread
        ):
            raise BindingRefused
        identity, binding = reference(data["identity"]), reference(data["binding"])
        until = data["setup_until"]
        if (
            type(until) is not int
            or until <= 0
            or len(
                {order.prior.thread, order.prior.identity, order.prior.binding, identity, binding}
            )
            != 5
        ):
            raise BindingRefused
        return cls(identity, binding, until)
