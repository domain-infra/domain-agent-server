"""Run one private Codex controller or one stock-selected external environment."""

import argparse
import asyncio
import json
import os
import re
import signal
import socket
import sqlite3
import stat
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, closing, nullcontext, suppress
from pathlib import Path

from domain_agent_server import deadline, delegation, hosting, notifications
from domain_agent_server.allowance import Usage
from domain_agent_server.assignments import Assignments, identifier
from domain_agent_server.audit import AuditUnavailable, Ledger
from domain_agent_server.audit import maintain as maintain_audit
from domain_agent_server.binding import BindingRefused
from domain_agent_server.executors import Executors
from domain_agent_server.models import Catalog
from domain_agent_server.native import Client
from domain_agent_server.provisioning import KeyStore, Provisioner
from domain_agent_server.repairs import Approval
from domain_agent_server.replacements import Replacement
from domain_agent_server.server import Channel, control
from domain_agent_server.settings import Settings
from domain_agent_server.stock import Message, frame
from domain_agent_server.supervision import supervision_status
from domain_agent_server.threads import Threads
from domain_agent_server.transport import listen
from domain_agent_server.uploads import UploadStore
from domain_agent_server.uploads import maintain as maintain_uploads
from domain_agent_server_ingress.distribution import executable
from domain_agent_server_ingress.ingress import peer_identity, verify_path

USER_RUN = Path("/run/user")


def replacement_requested() -> bool:
    """Only the app owner's explicit deployment for this invocation can shorten a drain."""
    generation = os.environ.get("INVOCATION_ID", "")
    if not re.fullmatch("[a-f0-9]{32}", generation):
        return False
    uid = os.geteuid()
    path = USER_RUN / str(uid) / f"domain-agent-server-replace-{generation}"
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    return info.st_uid == uid and info.st_mode == stat.S_IFDIR | 0o700


async def replace_after_grace(
    channel: Channel,
    threads: Threads,
    stop: asyncio.Event,
    drained: asyncio.Event,
    *,
    grace: float = 15,
    settle: float = 30,
) -> None:
    await stop.wait()
    if not replacement_requested():
        return
    try:
        await asyncio.wait_for(drained.wait(), timeout=grace)
        return
    except TimeoutError:
        pass

    # Include a request admitted before shutdown that only now acquired a turn ID.
    # Never resubmit a lost interrupt. Missing terminal evidence stays held.
    try:
        async with asyncio.timeout(settle):
            while not drained.is_set():
                await threads.interrupt_for_replacement()
                with suppress(TimeoutError):
                    await asyncio.wait_for(drained.wait(), timeout=1)
    except TimeoutError:
        await channel.close()
    except sqlite3.Error:
        # Losing the durable witness must not leave shutdown waiting for the turn.
        await channel.close()
        raise


async def supervise(
    settings: Settings, client: Client, channel: Channel, threads: Threads, stop: asyncio.Event
) -> None:
    """Stop admission if stock or the wake watcher fails. Do not cancel submitted work."""

    def wake_result(_thread: str, status: str) -> None:
        if status == "refused":
            print("Wake refused", file=sys.stderr)
        elif status == "approval-refused":
            print("Approval wake refused", file=sys.stderr)
        elif status == "continuation-refused":
            print("Continuation held", file=sys.stderr)

    recovery = asyncio.create_task(threads.reconcile(stop)) if settings.hosting else None
    watcher = asyncio.create_task(threads.watch_wakes(stop, wake_result))
    drained = asyncio.Event()
    replacement = asyncio.create_task(replace_after_grace(channel, threads, stop, drained))
    try:
        if recovery:
            # Give a healthy publisher a head start, never a deadline on recovery.
            await asyncio.wait([recovery], timeout=2)
            if recovery.done():
                recovery.result()
            if stop.is_set():
                return
        async with listen(settings.endpoint, settings.login, client):
            while not stop.is_set():
                if recovery and recovery.done():
                    recovery.result()
                if not channel.available() or watcher.done():
                    raise BindingRefused
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=1)
    finally:
        stop.set()
        jobs = [watcher, recovery] if recovery else [watcher]
        await asyncio.gather(*jobs, return_exceptions=True)
        drained.set()
        await replacement
        for job in jobs:
            job.result()


async def watch_storage(home: Path, stop: asyncio.Event, threads: Threads | None = None) -> None:
    """Reclaim storage without client traffic. Report only transitions per store."""
    previous: dict[str, str] = {}
    while not stop.is_set():
        for label, maintain in (("Audit", maintain_audit), ("Upload", maintain_uploads)):
            try:
                pressure = await asyncio.to_thread(maintain, home)
                current = "pressure" if pressure else "ready"
            except (OSError, sqlite3.Error, ValueError, BindingRefused, AuditUnavailable):
                current = "unavailable"
            if current != previous.get(label, "ready"):
                print(label, "storage", current, file=sys.stderr)
            previous[label] = current
        if threads:
            try:
                await threads.maintain_setups(stop)
            except sqlite3.Error:
                print("Setup storage unavailable", file=sys.stderr)
        with suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=60)


async def serve(settings: Settings, db: Assignments, stop: asyncio.Event) -> None:
    with (
        hosting.listen(settings.installation) if settings.hosting else nullcontext() as issuer,
        closing(Ledger(settings.home)) as ledger,
        closing(UploadStore(settings.home, settings.rules)) as uploads,
    ):
        executors = Executors(db, settings.rules, ledger)
        async with (
            executors.listen(),
            control(settings.package, settings.home, lambda _: None) as channel,
        ):
            models = await Catalog.read(channel)
            threads = Threads(
                channel,
                models,
                db,
                settings.users,
                uploads=uploads,
                rules=settings.rules,
                daily_wake_limit=settings.daily_limit,
                usage=Usage(channel, dict(settings.usage_buckets)),
                executors=executors,
                provisioner=Provisioner(settings.hosting, issuer)
                if settings.hosting and issuer
                else None,
            )
            if not settings.hosting:
                await threads.reconcile()
            client = Client(channel.client_info(), models, uploads, threads)
            if not stop.is_set():
                admin = asyncio.create_task(
                    delegation.maintain(
                        settings.installation,
                        db,
                        threads.users(),
                        lambda: check_publication(settings, os.getpid()),
                    )
                )
                notices = asyncio.create_task(
                    notifications.maintain(settings.installation, threads.accept_notification)
                )
                storage = asyncio.create_task(watch_storage(settings.home, stop, threads))
                try:
                    await supervise(settings, client, channel, threads, stop)
                finally:
                    stop.set()
                    admin.cancel()
                    notices.cancel()
                    await asyncio.gather(admin, notices, return_exceptions=True)
                    for task in (admin, notices):
                        if not task.cancelled():
                            task.result()
                    await storage


@asynccontextmanager
async def hosted_maintenance(settings: Settings, db: Assignments) -> AsyncGenerator[Threads]:
    """Publisher and private stock only. Keep ordinary admission and watchers stopped."""
    if settings.hosting is None:
        raise BindingRefused
    with hosting.listen(settings.installation) as issuer:
        async with control(settings.package, settings.home, lambda _: None) as channel:
            yield Threads(
                channel,
                await Catalog.read(channel),
                db,
                [],
                rules=settings.rules,
                provisioner=Provisioner(settings.hosting, issuer),
            )


async def recover_thread(settings: Settings, db: Assignments, record: bytes) -> None:
    """Owner-only, offline controller mode. No listener, client publication or wake watcher."""
    if len(record) > 512 or record.count(b"\n") != 1:
        raise BindingRefused
    data = frame(record)
    if set(data) != {"request", "thread", "lost", "successor"}:
        raise BindingRefused
    request, thread, lost, successor = (
        identifier(data[key]) for key in ("request", "thread", "lost", "successor")
    )
    async with control(settings.package, settings.home, lambda _: None) as channel:
        service = Threads(
            channel, await Catalog.read(channel), db, settings.users, rules=settings.rules
        )
        await service.replace_lost(request=request, thread=thread, lost=lost, successor=successor)


def delivery_review(db: Assignments, record: bytes, *, cancel: bool) -> Message:
    """The private controller owner can cancel one terminal, effect-free obligation."""
    if len(record) > 512 or record.count(b"\n") != 1:
        raise BindingRefused
    data = frame(record)
    fields = {"thread", "identity", "binding", "request"}
    if set(data) != (fields | {"operation", "decision"} if cancel else fields):
        raise BindingRefused
    thread, identity, binding, key = (
        identifier(data[k]) for k in ("thread", "identity", "binding", "request")
    )
    claim = db.deliveries.find(thread, binding, key)
    if not claim or db.lookup(thread) != identity or claim.identity != identity:
        raise BindingRefused
    if cancel:
        if claim.operation != identifier(data["operation"]):
            raise BindingRefused
        db.deliveries.cancel(claim, identifier(data["decision"]))
        claim = db.deliveries.find(thread, binding, key)
        if not claim:
            raise BindingRefused
    return {"status": db.deliveries.status(claim), "operation": claim.operation}


def check_target(settings: Settings, pid: int | None) -> None:
    executable(settings.package)
    delegation.allocation(settings.installation.endpoint)
    if pid is not None:
        delegation.health(settings.installation, pid)
    check_publication(settings, pid)


def check_publication(settings: Settings, pid: int | None) -> None:
    """Share the runtime check without hashing the distribution or connecting back to the caller."""
    endpoint = settings.endpoint
    owner = os.geteuid()
    program = settings.publication()
    if pid is not None:
        settings.verify()
        program.verify()
        verify_path(endpoint, owner)
        info = endpoint.stat()
        if info.st_gid != program.group or info.st_mode & 0o777 != 0o660:
            raise BindingRefused
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            peer.settimeout(3)
            peer.connect(str(endpoint))
            actual, uid = peer_identity(peer)
            if actual != pid or uid != owner:
                raise BindingRefused


async def run(
    action: str, home: Path, pid: int | None = None, expected: str | None = None
) -> None:
    if os.geteuid() == 0 or os.getuid() != os.geteuid():
        raise BindingRefused
    if (action == "health") != (pid is not None):
        raise BindingRefused
    if action in ("health", "check", "prepared"):
        settings = Settings.read(home)
        settings.installation.verify(expected)
        if action == "prepared":
            settings.verify()
        check_target(settings, pid)
        return
    if action == "supervision-status":
        settings = Settings.read(home)
        settings.verify()
        bindings = (
            None
            if settings.hosting
            else {user.identity: user.contact_binding for user in settings.users}
        )
        print(json.dumps(supervision_status(home, bindings, sys.stdin.buffer.read(513))))
        return
    if action in ("delivery-status", "cancel-delivery"):
        with closing(Assignments(home)) as db:
            settings = Settings.read(home)
            settings.verify()
            print(
                json.dumps(
                    delivery_review(
                        db, sys.stdin.buffer.read(513), cancel=action == "cancel-delivery"
                    )
                )
            )
        return
    if action in ("recover-hosted", "hosted-recovery-status"):
        with closing(Assignments(home)) as db:
            settings = Settings.read(home)
            settings.verify()
            if settings.hosting is None:
                raise BindingRefused
            approval = Approval.read(home, sys.stdin.buffer.read(513))
            state = db.repair(approval).status()
            if action == "hosted-recovery-status":
                print(state)
                return
            if state == "unconfirmed":
                raise BindingRefused
            async with hosted_maintenance(settings, db) as service:
                await service.recover_hosted(approval)
        print("Hosted contact verified")
        return
    if action in ("prepare-thread-replacement", "recover-thread"):
        with closing(Assignments(home)) as db:
            settings = Settings.read(home)
            settings.verify()
            if settings.hosting is None:
                if action != "recover-thread":
                    raise BindingRefused
                await recover_thread(settings, db, sys.stdin.buffer.read(513))
                return
            if sys.stdin.isatty() or (
                action == "prepare-thread-replacement" and sys.stdout.isatty()
            ):
                raise BindingRefused
            order, result = Replacement.read(
                home, sys.stdin.buffer.read(1537), complete=action == "recover-thread"
            )
            if result is None:
                packet = db.prepare_replacement(order, KeyStore(settings.hosting))
                print(json.dumps(packet, ensure_ascii=True, sort_keys=True, separators=(",", ":")))
                return
            async with hosted_maintenance(settings, db) as service:
                await service.replace_hosted(order, result)
        return
    if action not in ("serve", "prepare"):
        raise BindingRefused
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    with closing(Assignments(home)) as db:
        settings = Settings.read(home)
        settings.installation.verify(expected)
        if action == "prepare":
            executable(settings.package)
            settings.prepare()
            settings.verify()
            return
        settings.verify()
        with settings.publication().active():
            await serve(settings, db, stop)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "action",
        choices=(
            "observe-deadline",
            "prepare",
            "serve",
            "check",
            "health",
            "prepared",
            "prepare-thread-replacement",
            "recover-thread",
            "recover-hosted",
            "hosted-recovery-status",
            "supervision-status",
            "delivery-status",
            "cancel-delivery",
        ),
    )
    parser.add_argument("--home", required=True, type=Path)
    parser.add_argument("--pid", type=int)
    parser.add_argument("--installation-sha256")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        if args.action == "observe-deadline" and args.pid is None:
            deadline.observe(args.home, sys.stdin.buffer.read(deadline.LIMIT + 1))
            print("{}")
            return
        asyncio.run(run(args.action, args.home, args.pid, args.installation_sha256))
    except Exception:
        raise SystemExit("Controller unavailable") from None


if __name__ == "__main__":
    main()
