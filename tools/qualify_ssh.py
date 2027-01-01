"""Exercise the installed one-operation SSH client through a real stock thread."""

import argparse
import asyncio
import os
import sys
import tempfile
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

from domain_agent_server.assignments import Assignments
from domain_agent_server.leased_ssh import TOOL
from domain_agent_server.login import Login
from domain_agent_server.models import Catalog
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import control
from domain_agent_server.stock import Message
from domain_agent_server.threads import Threads

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools.qualify_operations import ReviewedFixture
from tools.qualify_stock import THREADS
from tools.qualify_threads import MARKER, check, loopback, observe, prepare_fixture

LOGIN = Login(
    "repository",
    "/opt/domain-login/client.py",
    (
        ("inspect", "Read the disposable repository deletion policy."),
        ("protect", "Prevent Git ref deletions in the disposable repository."),
        ("unprotect", "Allow Git ref deletions in the disposable repository."),
    ),
)


FORGEJO = Login(
    "forgejo-labdev",
    "/opt/domain-owners/forgejo.py",
    (
        (
            "create-issue",
            "Create a synthetic test issue as labdev in the allowed private repository.",
        ),
        (
            "push-main",
            "Push one empty commit to the allowed private repository main branch as labdev.",
        ),
    ),
)


class SSHFixture(ReviewedFixture):
    def __init__(self, login: Login = LOGIN):
        super().__init__()
        self.login = login
        self.resource = login.resource
        self.lease = str(uuid4())

    def command(self, request: Message) -> str:
        return (
            "test ! -e /opt/domain-owners/forgejo-labdev.sock && test ! -e /opt/domain-owners/forgejo.py && test ! -e /opt/domain-owners/login && test ! -e /opt/domain-login/client.py && test ! -e /opt/domain-owners/repository.sock && { "
            + super().command(request)
            + "; }"
        )

    def review_terms(self) -> tuple[str, ...]:
        return self.lease, self.login.client, str(self.params["operation"])

    async def submit(self, app: Threads, thread: str, operation: str, verdict: str) -> str:
        self.verdict = verdict
        before = self.reviews
        self.prompt = "Disposable leased SSH check " + operation + " " + str(uuid4())
        key = str(uuid4())
        result = await self.step(
            app,
            thread,
            "submit",
            key=key,
            tool=TOOL,
            lease=self.lease,
            operation=operation,
            intent=self.prompt,
        )
        check(result == {"state": "pending"} and self.reviews == before + 1)
        self.verdict = ""
        return key

    async def status(self, app: Threads, thread: str, key: str, *, wake: bool = False) -> Message:
        return await self.step(app, thread, "status", tool=TOOL, key=key, wake=wake)

    async def expect(
        self,
        app: Threads,
        thread: str,
        operation: str,
        verdict: str,
        outcome: str,
        *,
        result: bool | None = None,
    ) -> None:
        key = await self.submit(app, thread, operation, verdict)
        answer = await self.status(app, thread, key)
        expected: Message = {"state": outcome}
        if result is not None:
            expected["result"] = result
        check(answer == expected)


async def trial(package: Path, bindings: Path) -> None:
    ex = SSHFixture()
    # Exercise the grant that permits sockets. The host fixture has no external routes.
    ex.network = True
    rules = Redactor([MARKER])
    with tempfile.TemporaryDirectory(dir=Path.home()) as tmp, loopback(ex) as port:
        home = Path(tmp)
        users, launchers = prepare_fixture(package, bindings, home, ex, port)
        users[0] = replace(users[0], lease_resources=(LOGIN.resource,), ssh_lease=LOGIN)
        with closing(Assignments(home)) as db:
            async with control(package, home, observe, launchers=launchers) as ch:
                app = Threads(ch, await Catalog.read(ch), db, users, rules=rules)
                thread = await app.create(request=str(uuid4()))
                check(
                    (await ex.step(app, thread, "request", key=ex.lease, seconds=300))["state"]
                    == "offered"
                )
                check(
                    (await ex.step(app, thread, "claim", key=ex.lease))["state"] == "provisioning"
                )
                check((await ex.step(app, thread, "status", key=ex.lease))["state"] == "active")
                await ex.expect(app, thread, "inspect", "allow", "completed", result=True)
                print("Verified reviewed SSH inspection", flush=True)
                peer = await app.create(request=str(uuid4()), parent=thread)
                refused = await ex.step(
                    app,
                    peer,
                    "submit",
                    tool=TOOL,
                    key=str(uuid4()),
                    lease=ex.lease,
                    operation="unprotect",
                )
                check(refused == {"refused": True} and ex.reviews == 1)
                await ex.expect(app, thread, "unprotect", "deny", "denied")
                await ex.expect(app, thread, "unprotect", "malformed", "review_failed")
                await ex.expect(app, thread, "inspect", "allow", "completed", result=True)
                print(
                    "Verified peer isolation and no effect on denial or failed review", flush=True
                )
                await ex.step(app, thread, "timer")
                key = await ex.submit(app, thread, "unprotect", "allow")
        with closing(Assignments(home)) as db:
            async with control(package, home, observe, launchers=launchers) as ch:
                app = Threads(ch, await Catalog.read(ch), db, users, rules=rules)
                check(
                    await ex.status(app, thread, key, wake=True)
                    == {"state": "completed", "result": False}
                )
                denied = await ex.step(
                    app,
                    thread,
                    "submit",
                    tool=TOOL,
                    key=key,
                    lease=ex.lease,
                    operation="unprotect",
                )
                check(denied == {"refused": True} and ex.reviews == 5)
                await ex.expect(app, thread, "inspect", "allow", "completed", result=False)
                await ex.expect(app, thread, "protect", "allow", "completed", result=True)
                print(
                    "Verified approved change, resumed receipt, replay refusal and restoration",
                    flush=True,
                )
                check(
                    (await ex.step(app, thread, "release", key=ex.lease))["state"] == "reclaiming"
                )
                check((await ex.step(app, thread, "status", key=ex.lease))["state"] == "released")
                await ex.expect(app, thread, "inspect", "allow", "unavailable")
                check(ex.reviews == 8)
                await ex.step(app, thread, "ordinary")
                print("Verified release overrides approval and the thread continues", flush=True)


async def development(package: Path, bindings: Path) -> None:
    """Reproduce, repair and independently verify a Git policy regression after a queue wait."""
    ex = SSHFixture()
    other = str(uuid4())
    rules = Redactor([MARKER])
    with tempfile.TemporaryDirectory(dir=Path.home()) as tmp, loopback(ex) as port:
        home = Path(tmp)
        users, launchers = prepare_fixture(package, bindings, home, ex, port)
        users[0] = replace(users[0], lease_resources=(LOGIN.resource,), ssh_lease=LOGIN)
        users[1] = replace(users[1], lease_resources=(LOGIN.resource,))
        with closing(Assignments(home)) as db:
            async with control(package, home, observe, launchers=launchers) as ch:
                app = Threads(ch, await Catalog.read(ch), db, users, rules=rules)
                thread = await app.create(request=str(uuid4()))
                # Stock forks require a materialized parent. Discover the binding first.
                binding = await ex.step(app, thread, "binding")
                check(
                    binding["approval"] is False
                    and binding["operations"] == [op for op, _ in LOGIN.operations]
                )
                peer = await app.create(request=str(uuid4()), parent=thread)
                pending = await ex.step(app, peer, "request", key=other, seconds=120)
                check(pending["state"] == "pending" and pending["position"] == 1)
                queued = await ex.step(app, thread, "request", key=ex.lease, seconds=180)
                check(queued["state"] == "queued" and queued["position"] == 2)
                await ex.expect(app, thread, "inspect", "allow", "unavailable")
                await ex.step(app, thread, "timer")
                check((await ex.step(app, peer, "cancel", key=other))["state"] == "cancelled")
        with closing(Assignments(home)) as db:
            async with control(package, home, observe, launchers=launchers) as ch:
                app = Threads(ch, await Catalog.read(ch), db, users, rules=rules)
                offer = await ex.step(app, thread, "status", key=ex.lease, wake=True)
                check(offer["state"] == "offered" and not await app.wake(thread))
                check(
                    (await ex.step(app, thread, "claim", key=ex.lease))["state"] == "provisioning"
                )
                check((await ex.step(app, thread, "status", key=ex.lease))["state"] == "active")
                print("Verified queued wake and claim after restart", flush=True)
                await ex.expect(app, thread, "inspect", "allow", "completed", result=True)
                await ex.expect(app, thread, "unprotect", "allow", "completed", result=False)
                print("Awaiting deletion control", flush=True)
                check(sys.stdin.readline() == "deleted\n")
                await ex.expect(app, thread, "inspect", "allow", "completed", result=False)
                await ex.expect(app, thread, "protect", "allow", "completed", result=True)
                print("Awaiting independent refusal", flush=True)
                check(sys.stdin.readline() == "protected\n")
                check(
                    (await ex.step(app, thread, "release", key=ex.lease))["state"] == "reclaiming"
                )
                check((await ex.step(app, thread, "status", key=ex.lease))["state"] == "released")
                await ex.expect(app, thread, "inspect", "allow", "unavailable")
                check(ex.reviews == 6)
                await ex.step(app, thread, "ordinary")
                print("Verified release and continued thread execution", flush=True)


async def independent_owner(package: Path, bindings: Path, login: Login = LOGIN) -> None:
    """Pause for the fixture owner on a separate administration connection."""
    ex = SSHFixture(login)
    ex.uid = THREADS[1].uid
    with tempfile.TemporaryDirectory(dir=Path.home()) as tmp, loopback(ex) as port:
        home = Path(tmp)
        users, launchers = prepare_fixture(package, bindings, home, ex, port)
        peer = replace(users[1], lease_resources=(login.resource,), ssh_lease=login)
        with closing(Assignments(home)) as db:
            async with control(package, home, observe, launchers=launchers) as ch:
                app = Threads(ch, await Catalog.read(ch), db, [peer], rules=Redactor([MARKER]))
                thread = await app.create(request=str(uuid4()))
                binding = await ex.step(app, thread, "binding")
                check(binding["approval"] is True)
                if login == FORGEJO:
                    check(binding["operations"] == [op for op, _ in login.operations])
                    check(await ex.step(app, thread, "list") == {"resources": [login.resource]})
                first = login.operations[0][0]
                request = await ex.step(app, thread, "request", key=ex.lease, seconds=180)
                check(request["state"] == "pending" and request["position"] == 1)
                await ex.expect(app, thread, first, "allow", "unavailable")
                print("Awaiting separate owner decision", flush=True)
                check(sys.stdin.readline() == "decided\n")
                check((await ex.step(app, thread, "status", key=ex.lease))["state"] == "offered")
                check(
                    (await ex.step(app, thread, "claim", key=ex.lease))["state"] == "provisioning"
                )
                if login == FORGEJO:
                    check(
                        (await ex.step(app, thread, "status", key=ex.lease))["state"] == "active"
                    )
                    await ex.expect(app, thread, first, "deny", "denied")
                    await ex.expect(app, thread, first, "malformed", "review_failed")
                    await ex.expect(app, thread, first, "allow", "completed", result=True)
                    await ex.expect(app, thread, "push-main", "allow", "completed", result=True)
                else:
                    await ex.expect(app, thread, "inspect", "allow", "completed", result=True)
                    await ex.expect(app, thread, "unprotect", "deny", "denied")
                    await ex.expect(app, thread, "inspect", "allow", "completed", result=True)
                print("Awaiting owner revocation", flush=True)
                check(sys.stdin.readline() == "revoked\n")
                check((await ex.step(app, thread, "status", key=ex.lease))["state"] == "revoked")
                await ex.expect(app, thread, first, "allow", "unavailable")
                check(ex.reviews == (6 if login == FORGEJO else 5))
                await ex.step(app, thread, "ordinary")
                print(
                    "Verified separate grant, command denial, revocation and continued execution",
                    flush=True,
                )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable", action="store_true", required=True)
    parser.add_argument("--package", type=Path, required=True)
    parser.add_argument("--domain-fixture", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--development",
        action="store_true",
        help="Qualify a queued Git policy repair with an independent observer",
    )
    mode.add_argument(
        "--forgejo",
        action="store_true",
        help="Exercise a disposable named account through its independent owner",
    )
    mode.add_argument(
        "--independent-owner",
        action="store_true",
        help="Wait for a separate owner approval and revocation",
    )
    args = parser.parse_args()
    os.umask(0o077)
    try:
        check(os.geteuid() != 0)
        if args.development:
            asyncio.run(development(args.package, args.domain_fixture))
            return
        if args.forgejo:
            asyncio.run(independent_owner(args.package, args.domain_fixture, FORGEJO))
            return
        exercise = independent_owner if args.independent_owner else trial
        asyncio.run(exercise(args.package, args.domain_fixture))
    except Exception:
        raise SystemExit("SSH qualification failed") from None


if __name__ == "__main__":
    main()
