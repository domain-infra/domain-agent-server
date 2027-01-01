"""Observe only confirmed incomplete sampling attempts from the managed stock hook."""

import json
from contextlib import closing
from pathlib import Path

from domain_agent_server.state import database
from domain_agent_server.stock import Message, fields, mapping

# 0.177.4 erases ResponseIncomplete to "other" in the app-server protocol.
# Only the failed PostModelRequest for ResponseIncomplete also supplies a response ID.
INCOMPLETE = "Incomplete response returned, reason: reasoning_deadline_exceeded"
LIMIT = 65536


def observe(home: Path, payload: bytes) -> None:
    """A hook can corroborate an accepted turn. It cannot submit or finish one."""
    if len(payload) > LIMIT:
        return
    event = mapping(json.loads(payload.decode(), object_pairs_hook=fields))
    attempt = event.get("attempt_number")
    if (
        event.get("hook_event_name") != "PostModelRequest"
        or event.get("kind") != "sampling"
        or event.get("status") != "failed"
        or event.get("error") != INCOMPLETE
        or type(attempt) is not int
        or attempt < 1
    ):
        return
    for field in ("session_id", "turn_id", "model", "response_id", "request_id"):
        value = event.get(field)
        if not isinstance(value, str) or not value.isprintable() or not value.strip():
            return
    with closing(database(home, "assignments.sqlite3", mode="rw")) as db:
        db.execute(
            """UPDATE turn_intents SET deadline_seen=1
               WHERE thread=? AND stock=? AND model=? AND state='accepted'
               AND deadline_seen=0 AND effects=0 AND length(inputs)=0""",
            (event["session_id"], event["turn_id"], event["model"]),
        )


def matches(turn: Message) -> bool:
    """A second check on the private full turn, before error redaction."""
    if turn.get("status") != "failed":
        return False
    error = mapping(turn.get("error"))
    return (
        error.get("codexErrorInfo") == "other"
        and error.get("message") == INCOMPLETE
        and error.get("additionalDetails") is None
        and error.get("misalignment") is None
    )
