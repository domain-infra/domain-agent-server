"""Scripted stock reviews shared by disposable operation and SSH exercises."""

import json
from abc import ABC, abstractmethod
from uuid import uuid4

from domain_agent_server import grant_operations
from domain_agent_server.binding import GrantOperation
from domain_agent_server.stock import Message, mapping
from domain_agent_server.threads import Threads
from tools.qualify_leases import QueueFixture
from tools.qualify_review import decision
from tools.qualify_threads import check


class ReviewedFixture(QueueFixture, ABC):
    def __init__(self):
        super().__init__()
        self.verdict = ""
        self.prompt = ""
        self.reviews = 0

    @abstractmethod
    def review_terms(self) -> tuple[str, ...]: ...

    def answer(self, request: Message) -> bytes:
        if (
            mapping(mapping(request.get("text") or {}).get("format") or {}).get("type")
            == "json_schema"
        ):
            check(self.submitted and self.verified and self.verdict != "")
            payload = json.dumps(request["input"])
            check(self.prompt in payload and all(term in payload for term in self.review_terms()))
            self.reviews += 1
            return decision(self.verdict)
        return super().answer(request)


class GrantFixture(ReviewedFixture):
    def review_terms(self) -> tuple[str, ...]:
        grant = GrantOperation.parse(self.params)
        return (
            grant.command(),
            grant.target,
            grant.owner,
            grant.generation,
            grant.revision,
            grant.request,
        )

    async def exercise(
        self,
        app: Threads,
        thread: str,
        receipt: Message,
        operation: str | None,
        *,
        verdict: str = "allow",
        outcome: str = "completed",
        stale: bool = False,
    ) -> None:
        """Submit and inspect on separate stock turns. Never execute the action directly."""
        result = mapping(receipt["result"])
        check(result["state"] == "active" and result["use"] == "lease")
        key = str(uuid4())
        args: Message = {
            "action": "submit" if operation else "release",
            "id": key,
            "target": receipt["target"],
            "owner": receipt["owner"],
            "generation": receipt["generation"],
            "resource": receipt["resource"],
            "request": receipt["id"],
            "lease": result["reference"],
            "revision": str(uuid4()) if stale else result["revision"],
        }
        if operation:
            args["operation"] = operation
        before = self.reviews
        self.verdict = verdict
        self.prompt = (
            f"Check the disposable {receipt['resource']} {operation or 'release'} operation {key}"
        )
        pending = await self._turn(app, thread, grant_operations.TOOL, args, self.prompt)
        self.verdict = ""
        check(pending == {"state": "pending"} and self.reviews == before + 1)
        status = await self._turn(
            app,
            thread,
            grant_operations.TOOL,
            {"action": "status", "id": key},
            "Check the operation receipt.",
        )
        expected: Message = {"state": outcome}
        if outcome == "completed":
            expected["result"] = True
        check(status == expected)
