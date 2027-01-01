"""Owner-only observation of one assignment. Never infer authority from this report."""

from collections.abc import Mapping
from contextlib import closing
from pathlib import Path

from domain_agent_server.assignments import identifier
from domain_agent_server.binding import BindingRefused
from domain_agent_server.outcomes import public_reason
from domain_agent_server.state import database
from domain_agent_server.stock import Message, frame
from domain_agent_server.turns import Receipt, Turns

# Both sides are fixed vocabulary. Never render database or provider text.
_CHECKS = {
    "receipt": ("blocked", "reconcile-stock"),
    "identity": ("blocked", "verify-identity"),
    "selection": ("blocked", "review-model-choice"),
    "access": ("blocked", "verify-login-and-contact"),
    "environment": ("blocked", "verify-environment"),
    "meter": ("blocked", "verify-usage-evidence"),
    "scope": ("blocked", "verify-account-and-bucket"),
    "allowance": ("pending", "await-ordinary-allowance"),
    "obligation": ("blocked", "verify-owner-obligation"),
    "history": ("blocked", "reconcile-stock"),
    "reservation": ("blocked", "check-history-and-reservation"),
    "suspended": ("blocked", "review-wake-budget"),
}


def _continuation(r: Receipt | None, observation: str | None) -> tuple[str, str]:
    if r is None or r.state == "completed":
        return "none", "none"
    if r.ended is None:
        if observation == "receipt":
            return _CHECKS["receipt"]
        return "pending", "await-result"
    if r.stopped or (r.state == "interrupted" and not r.replacement):
        return "stopped", "none"
    if r.state == "interrupted" and r.replacement != "confirmed":
        return _CHECKS["receipt"]
    if r.state == "refused":
        return "blocked", "review-refusal"
    if r.effects or r.has_inputs:
        return "blocked", "reconcile-effects-and-inputs"
    if r.eligible_at() is None:
        if r.scope is None:
            return "blocked", "review-unmonitored-turn"
        return "blocked", "review-terminal-failure"
    if observation is not None:
        return _CHECKS.get(observation, ("blocked", "verify-controller-state"))
    return "pending", "await-recheck"


def supervision_status(home: Path, bindings: Mapping[str, str] | None, record: bytes) -> Message:
    """Read a single committed snapshot, including obligations displaced by newer input."""
    if len(record) > 512 or record.count(b"\n") != 1:
        raise BindingRefused
    data = frame(record)
    if set(data) != {"thread", "identity"}:
        raise BindingRefused
    thread, identity = identifier(data["thread"]), identifier(data["identity"])
    with closing(database(home, "assignments.sqlite3", mode="ro")) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if bindings is None:
            active = db.execute(
                """SELECT 1 FROM assignments JOIN creations USING(request,thread)
                   WHERE thread=? AND identity=? AND state='active'""",
                (thread, identity),
            ).fetchone()
        else:
            active = db.execute(
                """SELECT 1 FROM assignments WHERE thread=? AND identity=?
                    AND binding=? AND state='active'""",
                (thread, identity, bindings.get(identity)),
            ).fetchone()
        if not active:
            raise BindingRefused
        r = Turns.read(db, thread)
        if r and (
            r.intent.identity != identity
            or r.state
            not in ("submitting", "accepted", "failed", "completed", "interrupted", "refused")
        ):
            raise BindingRefused
        observation = db.execute(
            """SELECT observation FROM turn_observations
               WHERE thread=? AND operation=? AND state=?""",
            (thread, r.intent.operation if r else None, r.state if r else None),
        ).fetchone()
        command = (
            db.execute(
                "SELECT 1 FROM ssh_commands WHERE thread=? AND state='unconfirmed' LIMIT 1",
                (thread,),
            ).fetchone()
            is not None
        )
        deliveries = db.execute(
            """SELECT e.terminal, e.effects, e.operation FROM open_deliveries d
               LEFT JOIN delivery_evidence e USING(binding,request)
               WHERE d.thread=? LIMIT 2""",
            (thread,),
        ).fetchall()
    continuation, action = _continuation(r, observation[0] if observation else None)
    delivery = "none"
    if deliveries:
        terminal, effects, operation = deliveries[0]
        if len(deliveries) != 1 or not operation:
            delivery = "unconfirmed"
        elif terminal:
            delivery = "effects" if effects or command else "terminal"
        else:
            delivery = "unconfirmed"
        if (
            delivery == "effects"
            or not r
            or r.intent.operation != operation
            or len(deliveries) != 1
        ):
            continuation, action = "blocked", "reconcile-delivery"
    if command:
        continuation, action = "blocked", "reconcile-command"
    return {
        "turn": r.state if r else "none",
        "failure": public_reason(r.reason) if r and r.reason else None,
        "continuation": continuation,
        "action": action,
        "delivery": delivery,
        "unconfirmedCommand": command,
    }
