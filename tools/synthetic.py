"""Create synthetic assignment receipts for isolated tests unrelated to enrollment."""

from uuid import UUID, uuid4

from domain_agent_server.assignments import Assignments
from domain_agent_server.installation import Installation
from domain_agent_server.models import Choice


def seed(db: Assignments, request: str, identity: str, thread: str, choice: Choice) -> None:
    binding = "10000000" + identity[8:]
    version = str(uuid4())
    db.stage(request, identity, thread, choice, binding)
    db.witnessed(thread, binding, version, str(uuid4()))
    db.activate(identity, thread, binding, version)


def installation() -> dict[str, object]:
    return {
        "owner": str(UUID(int=301)),
        "generation": str(UUID(int=302)),
        "target": "threads",
        "operations": ["check-thread-binding"],
        "publisherUid": 225537,
        "directory": "/run/domain-owners/codex",
        "responsible": {"kind": "user", "id": "00000000-0000-4000-8000-000000000010"},
        "receiver": {"account": "domain-agent-notifications", "port": 19446},
    }


SITE = Installation.parse(installation())
