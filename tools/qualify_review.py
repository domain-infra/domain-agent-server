"""Verify stock review transport and managed execution with synthetic decisions."""

import argparse
import asyncio
import json
import os
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from typing import cast
from uuid import uuid4

from domain_agent_server.assignments import Assignments
from domain_agent_server.audit import Ledger
from domain_agent_server.models import Catalog
from domain_agent_server.server import control
from domain_agent_server.stock import Message, mapping
from domain_agent_server.threads import Threads

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools.qualify_stock import THREADS
from tools.qualify_threads import (
    COMMAND,
    MARKER,
    Exchange,
    check,
    events,
    loopback,
    observe,
    prepare_fixture,
)


def message(text: str) -> bytes:
    return events(
        str(uuid4()),
        {
            "type": "message",
            "role": "assistant",
            "id": "result-" + str(uuid4()),
            "content": [{"type": "output_text", "text": text}],
        },
    )


def decision(case: str) -> bytes:
    if case == "malformed":
        return message("invalid")
    return message(
        json.dumps(
            {
                "risk_level": "low",
                "user_authorization": "high",
                "outcome": "deny" if case == "deny" else "allow",
                "rationale": "Synthetic fixture decision.",
            }
        )
    )


class Review(Exchange):
    """One fresh server and one tool call per case. No cached review decisions."""

    def __init__(self, case: str):
        super().__init__(call="check-" + str(uuid4()), uid=THREADS[0].uid)
        self.case = case
        self.executed = case in {"ordinary", "allow"}
        self.attempts = 0
        self.statuses: list[object] = []
        self.outcomes: list[object] = []

    def command(self, request: Message) -> str:
        return COMMAND

    def arguments(self, request: Message) -> Message:
        args = super().arguments(request)
        if self.case == "escalate":
            args.update(
                sandbox_permissions="require_escalated",
                justification="May I check the disposable identity?",
            )
        return args

    def answer(self, request: Message) -> bytes:
        fmt = mapping(mapping(request.get("text") or {}).get("format") or {})
        if fmt.get("type") == "json_schema":
            check(self.submitted and not self.verified)
            check(
                set(mapping(mapping(fmt["schema"])["properties"]))
                == {"risk_level", "user_authorization", "outcome", "rationale"}
            )
            self.attempts += 1
            if self.case == "unavailable":
                # The loopback handler maps exceptions to an HTTP error.
                raise RuntimeError
            return decision(self.case)
        if not self.submitted or self.executed:
            return super().answer(request)
        check(not self.verified)
        outputs = [
            mapping(item)["output"]
            for item in cast(list[object], request["input"])
            if mapping(item).get("type") == "function_call_output"
            and mapping(item).get("call_id") == self.call
        ]
        check(len(outputs) == 1 and "exited with code 0" not in str(outputs[0]))
        self.verified = True
        return message("Fixture complete")

    def notice(self, event: Message) -> None:
        observe(event)
        method = event["method"]
        if method == "item/autoApprovalReview/completed":
            params = mapping(event["params"])
            check(
                params["targetItemId"] == self.call
                and mapping(params["action"])["type"] == "command"
            )
            if self.case in {"allow", "deny", "escalate"}:
                check(params["decisionSource"] == "agent")
            self.statuses.append(mapping(params["review"])["status"])
        if method == "item/completed":
            item = mapping(mapping(event["params"])["item"])
            if item["type"] == "commandExecution":
                self.outcomes.append(item["status"])

    def verify(self) -> None:
        check(self.verified and self.submitted and self.failed == (self.case == "unavailable"))
        check((self.attempts == 0) == (self.case == "ordinary"))
        if self.case == "ordinary":
            check(not self.statuses)
        elif self.case in {"allow", "escalate"}:
            check(self.statuses == ["approved"])
        else:
            check(self.statuses == ["denied"])
        expected = "completed" if self.executed else "declined"
        if self.case == "escalate":
            expected = "failed"
        check(self.outcomes == [expected])


async def trial(case: str, package: Path, bindings: Path) -> None:
    exchange = Review(case)
    with tempfile.TemporaryDirectory(dir=Path.home()) as tmp, loopback(exchange) as port:
        home = Path(tmp)
        users, launchers = prepare_fixture(package, bindings, home, exchange, port)
        if case not in {"ordinary", "escalate"}:
            rules = home / ".codex" / "rules"
            rules.mkdir(mode=0o700)
            (rules / "fixture.rules").write_text(
                'prefix_rule(pattern=["/usr/bin/id"], decision="prompt")\n'
            )
        with closing(Assignments(home)) as db:
            async with control(package, home, exchange.notice, launchers=launchers) as channel:
                app = Threads(channel, await Catalog.read(channel), db, users)
                thread = await app.create(request=str(uuid4()))
                check(
                    (await app.turn(thread, "Check the disposable identity."))["status"]
                    == "completed"
                )
                exchange.verify()
        with closing(Ledger(home)) as ledger:
            jobs = ledger.recent(users[0].identity)
            check(len(jobs) == int(exchange.executed))
            for job in jobs:
                check(job.closed and job.exit_code == 0 and job.sandbox_denied is False)
                check(job.failure is None and job.masked == len(MARKER))
            check(not any(ledger.recent(peer.identity) for peer in users[1:]))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable", required=True, action="store_true")
    parser.add_argument("--package", required=True, type=Path)
    parser.add_argument("--domain-fixture", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    for case in ("ordinary", "allow", "deny", "malformed", "unavailable", "escalate"):
        try:
            check(os.geteuid() != 0)
            asyncio.run(trial(case, args.package, args.domain_fixture))
        except Exception:
            raise SystemExit("Review qualification failed for " + case) from None
        print("Verified synthetic review case", case, flush=True)


if __name__ == "__main__":
    main()
