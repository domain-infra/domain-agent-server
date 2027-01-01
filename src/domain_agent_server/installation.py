"""Owner-supplied routing and authority for a single app installation."""

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid5

from domain_delegation import Route, encode
from domain_delegation.schema import Message, check, key, mapping, name

from domain_agent_server.stock import fields

BINDING = "check-thread-binding"


@dataclass(frozen=True, slots=True)
class Installation:
    route: Route
    kind: str
    responsible: UUID
    publisher: int
    directory: Path
    account: str
    port: int
    binding_enabled: bool
    inspector: int | None = None

    @classmethod
    def read(cls, path: Path) -> "Installation":
        try:
            with path.open("rb") as stream:
                raw = stream.read(8193)
            check(len(raw) <= 8192)
            return cls.parse(json.loads(raw, object_pairs_hook=fields))
        except (OSError, ValueError, RecursionError):
            raise ValueError("Invalid installation profile") from None

    @classmethod
    def parse(cls, value: object) -> "Installation":
        data = mapping(value)
        check(
            data.keys() - {"inspectorUid"}
            == {
                "owner",
                "generation",
                "target",
                "responsible",
                "publisherUid",
                "directory",
                "receiver",
                "operations",
            }
        )
        owner = key(data["owner"])
        route = Route(owner, key(data["generation"]), f"app-{owner.hex}", name(data["target"]))
        operations = data["operations"]
        check(operations in ([], [BINDING]))
        principal = mapping(data["responsible"])
        check(principal.keys() == {"kind", "id"})
        kind = name(principal["kind"])
        check(kind in ("user", "group"))
        uid = data["publisherUid"]
        directory = data["directory"]
        if type(uid) is not int or type(directory) is not str:
            raise ValueError("Invalid app installation")
        check(0 < uid < 2**32 - 1 and uid != 65534)
        inspector = data.get("inspectorUid")
        if "inspectorUid" in data:
            if type(inspector) is not int:
                raise ValueError("Invalid controller inspector")
            check(0 < inspector < 2**32 - 1 and inspector not in (65534, uid))
        else:
            inspector = None
        check(re.fullmatch(r"/run(?:/[a-zA-Z0-9_-]+)+", directory) is not None)
        receiver = mapping(data["receiver"])
        check(receiver.keys() == {"account", "port"})
        account, port = receiver["account"], receiver["port"]
        if type(account) is not str or type(port) is not int:
            raise ValueError("Invalid notification receiver")
        check(re.fullmatch("[a-z][a-z0-9_-]{0,30}", account) is not None and 0 < port < 65536)
        site = cls(
            route,
            kind,
            key(principal["id"]),
            uid,
            Path(directory),
            account,
            port,
            bool(operations),
            inspector,
        )
        check(len(bytes(site.notification_endpoint)) < 108)
        return site

    @property
    def principal(self) -> Message:
        return {"kind": self.kind, "id": str(self.responsible)}

    @property
    def digest(self) -> str:
        return hashlib.sha256(
            encode(
                {
                    **self.route.envelope(),
                    "responsible": self.principal,
                    "publisherUid": self.publisher,
                    **({"inspectorUid": self.inspector} if self.inspector is not None else {}),
                    "directory": str(self.directory),
                    "receiver": {"account": self.account, "port": self.port},
                    "operations": [BINDING] if self.binding_enabled else [],
                }
            )
        ).hexdigest()

    @property
    def revision(self) -> UUID:
        return uuid5(self.route.generation, f"{BINDING}/1/{self.digest}")

    @property
    def endpoint(self) -> Path:
        return self.directory / "binding.sock"

    @property
    def notification_endpoint(self) -> Path:
        """An out-of-date receiver cannot submit to the current profile."""
        return self.directory / f"notify-{self.digest[:32]}.sock"

    def verify(self, expected: str | None) -> None:
        if expected is not None:
            check(self.digest == expected)
