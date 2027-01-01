"""Check FIFO resource requests on actual stock turns against the disposable owner."""

import argparse
import asyncio
import json
import os
import shlex
import sys
import tempfile
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import cast
from uuid import uuid4

from domain_agent_server import access, wakes
from domain_agent_server.assignments import Assignments
from domain_agent_server.audit import Ledger
from domain_agent_server.binding import cursor, sequence
from domain_agent_server.lease_command import TOOL
from domain_agent_server.models import Catalog
from domain_agent_server.redactor import Redactor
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
    WakeExchange,
    check,
    events,
    loopback,
    observe,
    prepare_fixture,
    user_prompts,
    watch_once,
)


class QueueFixture(WakeExchange):
    """Each step supplies a single call to the loopback provider."""

    def __init__(self):
        super().__init__(uid=THREADS[0].uid, ticket=str(uuid4()))
        self.params: Message = {}
        self.result: Message = {}
        self.on_wake = False
        self.timer = False
        self.tool = TOOL
        self.resource = "repository"

    def command(self, request: Message) -> str:
        if not self.timer:
            return COMMAND
        script = f"""
import json,subprocess
args=['/usr/local/bin/domain','--require-version','1','wake','request','--id','{self.ticket}','--after','3','--ttl','120']
assert json.loads(subprocess.check_output(args))['wake']['state']=='queued'
"""
        return "/usr/bin/python3 -IB -c " + shlex.quote(script) + " && { " + COMMAND + "; }"

    def answer(self, request: Message) -> bytes:
        check(not self.failed and not self.verified and bool(self.call))
        if not self.params:
            return Exchange.answer(self, request)
        if not self.submitted:
            prompts = user_prompts(request)
            check(bool(prompts) and (wakes.INSTRUCTION in prompts[-1]) == self.on_wake)
            check(self.tool in str(request.get("tools")) or self.tool in str(request["input"]))
            self.submitted = True
            return events(
                self.call,
                {
                    "type": "function_call",
                    "call_id": self.call,
                    "name": self.tool,
                    "arguments": json.dumps(self.params),
                },
            )
        outputs = [
            mapping(item).get("output")
            for item in cast(list[object], request["input"])
            if mapping(item).get("type") == "function_call_output"
            and mapping(item).get("call_id") == self.call
        ]
        check(len(outputs) == 1)
        text = outputs[0]
        if isinstance(text, list):
            (item,) = cast(list[object], text)
            text = mapping(item)["text"]
        if not isinstance(text, str):
            raise RuntimeError
        if text in (
            "LEASE_UNAVAILABLE",
            "SSH_UNAVAILABLE",
            "ACCESS_REFUSED",
            "OPERATION_UNAVAILABLE",
        ):
            self.result = {"refused": True}
        elif text == "ACCESS_UNAVAILABLE":
            self.result = {"unavailable": True}
        else:
            self.result = mapping(json.loads(text))
        self.verified = True
        return events(
            str(uuid4()),
            {
                "type": "message",
                "role": "assistant",
                "id": str(uuid4()),
                "content": [{"type": "output_text", "text": "Fixture complete"}],
            },
        )

    async def access_turn(
        self, app: Threads, thread: str, action: str, **options: object
    ) -> Message:
        return await self._turn(
            app,
            thread,
            access.TOOL,
            {"action": action, **options},
            "Disposable owner check " + action,
        )

    async def cancel_access(self, app: Threads, thread: str, tickets: tuple[Message, ...]) -> None:
        """Use the original publisher generations even after reconnecting."""
        for ticket in tickets:
            pending = mapping((await self.access_turn(app, thread, "status", **ticket))["result"])
            check(pending["state"] == "pending" and pending["reference"] is None)
            ended = await self.access_turn(app, thread, "cancel", **ticket)
            check(mapping(ended["result"])["state"] == "cancelled")
            check(await self.access_turn(app, thread, "status", **ticket) == ended)

    async def first_access(
        self, app: Threads, thread: str, keys: tuple[str, str], *, seconds: int = 60
    ) -> tuple[Message, ...]:
        """Request both leases in stock turns and retain the exact route of each ticket."""
        await self.step(app, thread, "ordinary")
        routes: list[Message] = []
        options: Message = {}
        previous = ""
        while True:
            page = await self.access_turn(app, thread, "list", **options)
            for entry in sequence(page["targets"], access.PAGE_TARGETS):
                route = mapping(entry)
                if route["resource"] in ("repository", "workspace"):
                    routes.append(route)
            if "next" not in page:
                break
            token = cursor(page["next"])
            check(token > previous)
            previous = token
            options = {"cursor": token}
        tickets: list[Message] = []
        for resource, key in zip(("repository", "workspace"), keys, strict=True):
            (route,) = [r for r in routes if r["resource"] == resource]
            check(route["availability"] == "available")
            target = route["target"]
            shown = await self.access_turn(app, thread, "show", target=target)
            check(all(shown[k] == route[k] for k in ("target", "owner", "generation", "resource")))
            ticket: Message = {k: route[k] for k in ("target", "owner", "generation")}
            ticket["id"] = key
            (offer,) = [
                mapping(o)
                for o in sequence(shown["result"], 32)
                if mapping(o)["operation"] == "lease"
            ]
            check(offer["eligibility"] == "requestable" and offer["approval"] == "required")
            check(
                mapping(offer["responsible"])["kind"] == "group" and offer["lifetime"] == "lease"
            )
            limits = mapping(mapping(offer["inputs"])["seconds"])
            high = limits["max"]
            if type(high) is not int or not 0 < seconds <= high:
                raise RuntimeError
            submit: Message = {
                **ticket,
                "operation": offer["operation"],
                "revision": offer["revision"],
            }
            for field in ("owner", "generation"):
                stale = ticket | {field: str(uuid4())}
                check(await self.access_turn(app, thread, "status", **stale) == {"refused": True})
            check(
                await self.access_turn(
                    app, thread, "request", **submit, terms={"seconds": high + 1}
                )
                == {"refused": True}
            )
            terms = {"seconds": seconds}
            request = await self.access_turn(app, thread, "request", **submit, terms=terms)
            check(await self.access_turn(app, thread, "request", **submit, terms=terms) == request)
            result = mapping(request["result"])
            check(result["state"] == "pending" and result["reference"] is None)
            tickets.append(ticket)
        return tuple(tickets)

    async def step(
        self,
        app: Threads,
        thread: str,
        action: str,
        *,
        key: str | None = None,
        wake: bool = False,
        tool: str = TOOL,
        intent: str | None = None,
        **options: object,
    ) -> Message:
        params: Message = {}
        if action not in ("timer", "ordinary"):
            params = {"action": action, **options}
            if action != "list" and not (tool != TOOL and action == "status"):
                params["resource"] = self.resource
            if key:
                params["id"] = key
        return await self._turn(
            app,
            thread,
            tool,
            params,
            intent or ("Disposable queue check " + action),
            wake=wake,
            timer=action == "timer",
        )

    async def _turn(
        self,
        app: Threads,
        thread: str,
        tool: str,
        params: Message,
        prompt: str,
        *,
        wake: bool = False,
        timer: bool = False,
    ) -> Message:
        self.on_wake = wake
        self.tool = tool
        self.timer = timer
        self.call = str(uuid4())
        self.params = params
        self.result = {}
        self.submitted = self.verified = False
        if wake:
            await watch_once(app, thread)
        else:
            check((await app.turn(thread, prompt))["status"] == "completed")
        check(not self.failed and self.verified)
        return self.result


async def trial(package: Path, bindings: Path) -> None:
    fixture = QueueFixture()
    step = fixture.step
    key, other = str(uuid4()), str(uuid4())
    with tempfile.TemporaryDirectory(dir=Path.home()) as tmp, loopback(fixture) as port:
        home = Path(tmp)
        users, launchers = prepare_fixture(package, bindings, home, fixture, port)
        users[:2] = [replace(u, lease_resources=("repository",)) for u in users[:2]]
        rules = Redactor([MARKER])
        with closing(Assignments(home)) as db:
            async with control(package, home, observe, launchers=launchers) as ch:
                app = Threads(ch, await Catalog.read(ch), db, users, rules=rules)
                first = await app.create(request=str(uuid4()))
                check(await step(app, first, "list") == {"resources": ["repository"]})
                status = await step(app, first, "binding")
                check(status["approval"] is False and "grant" not in status)
                second = await app.create(request=str(uuid4()), parent=first)
                check((await step(app, second, "binding"))["approval"] is True)
                third = await app.create(request=str(uuid4()), parent=first)
                check(await step(app, third, "list") == {"refused": True})
                print("Verified binding discovery and fork isolation", flush=True)
                pending = await step(app, second, "request", key=other, seconds=90)
                check(pending["state"] == "pending" and pending["position"] == 1)
                check(await step(app, first, "claim", key=other) == {"refused": True})
                wait = await step(app, first, "request", key=key, seconds=90)
                check(wait["state"] == "queued" and wait["position"] == 2)
                print("Verified pending owner decision and FIFO position", flush=True)
                await step(app, first, "timer")
                check((await step(app, second, "cancel", key=other))["state"] == "cancelled")
        with closing(Assignments(home)) as db:
            async with control(package, home, observe, launchers=launchers) as ch:
                app = Threads(ch, await Catalog.read(ch), db, users, rules=rules)
                ready = await step(app, first, "status", key=key, wake=True)
                check(ready["state"] == "offered" and not await app.wake(first))
                print("Verified scheduled wake and offer after restart", flush=True)
                check((await step(app, first, "claim", key=key))["state"] == "provisioning")
                active = await step(app, first, "status", key=key)
                check(active["state"] == "active")
                deadline = int(str(active["deadline"])) + 30
                check(
                    (await step(app, first, "renew", key=key, until=deadline))["deadline"]
                    == deadline
                )
                check((await step(app, first, "release", key=key))["state"] == "reclaiming")
                check((await step(app, first, "status", key=key))["state"] == "released")
                await step(app, first, "ordinary")
        with closing(Ledger(home)) as ledger:
            jobs = ledger.recent(users[0].identity)
            check(
                len(jobs) == 2
                and all(
                    job.closed and job.exit_code == 0 and job.masked == len(MARKER) for job in jobs
                )
            )
            check(not any(ledger.recent(peer.identity) for peer in users[1:]))
        print("Verified claim, renewal, release and subsequent guarded execution", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable", action="store_true", required=True)
    parser.add_argument("--package", type=Path, required=True)
    parser.add_argument("--domain-fixture", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        check(os.geteuid() != 0)
        asyncio.run(trial(args.package, args.domain_fixture))
    except Exception:
        raise SystemExit("Queue qualification failed") from None


if __name__ == "__main__":
    main()
