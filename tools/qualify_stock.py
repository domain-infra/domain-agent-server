"""Synthetic stock execution measurements. Run only in a disposable instance."""

import argparse
import asyncio
import base64
import fcntl
import os
import signal
import subprocess
import sys
import tempfile
from dataclasses import dataclass, replace
from pathlib import Path
from uuid import uuid4

from domain_agent_server.binding import BindingRefused, CommandService, DomainUser
from domain_agent_server.environment import command_policy
from domain_agent_server.execution import Audit, Closed, Event, Exited, Guard, Incomplete, Output
from domain_agent_server.files import FileRefused, Files
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import FRAME_LIMIT, Message, StockProcess
from domain_agent_server_ingress.distribution import VERSION, executable

RULES = Redactor((b"abc", b"cde", b"probe-marker"))


def check(condition: bool) -> None:
    if not condition:
        raise ValueError("Fixture expectation failed")


@dataclass(frozen=True)
class Target:
    binary: Path
    binding: DomainUser | None

    @property
    def home(self) -> Path:
        return self.binding.home if self.binding else Path.home()

    def command(self, service: CommandService) -> tuple[str, ...]:
        if self.binding:
            return self.binding.command(operation=service)
        return service.launch(self.binary)

    def environment(self) -> dict[str, str]:
        env = {"HOME": str(Path.home()), "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}
        if not self.binding:
            env["XDG_RUNTIME_DIR"] = f"/run/user/{os.getuid()}"
        return env

    async def finish_children(self, service: CommandService) -> None:
        if self.binding:
            await self.binding.finish_children(service)
            return
        helper = await asyncio.create_subprocess_exec(
            *service.cleanup(),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
            env=self.environment(),
        )
        await helper.communicate(service.program())
        check(helper.returncode == 0)


def start(program: str, tty: bool, directory: Path) -> Message:
    return command_policy(
        directory, "probe", ["/usr/bin/python3", "-I", "-B", "-c", program], tty=tty
    )


async def example(
    target: Target,
    name: str,
    program: str,
    *,
    tty: bool = False,
    control: tuple[str, Message, Message] | None = None,
    ready: asyncio.Event | None = None,
    failure: str | None = None,
) -> tuple[list[Event], list[Audit]]:
    events: list[Event] = []
    receipts: list[Audit] = []

    def record(receipt: Audit) -> None:
        if failure == "audit":
            raise OSError("fixture")
        receipts.append(receipt)

    guard = Guard(RULES, record, tty=tty)
    service = CommandService()
    proc = await asyncio.create_subprocess_exec(
        *target.command(service),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env=target.environment(),
        limit=FRAME_LIMIT,
        start_new_session=True,
    )
    if proc.stdout is None or proc.stdin is None:
        raise RuntimeError
    process = StockProcess(proc.stdout, proc.stdin, guard)

    async def teardown() -> None:
        check(
            proc.stdout is not None and await proc.stdout.read(1) == b"" and await proc.wait() == 0
        )

    replies: list[Message] = []

    def emit(event: Event) -> None:
        if failure == "transport" and not events:
            if target.binding:
                os.killpg(proc.pid, signal.SIGKILL)
            else:
                # The systemd-run client does not own the service pipes.
                subprocess.run(
                    [
                        "/usr/bin/systemctl",
                        "--user",
                        "kill",
                        "--kill-whom=main",
                        "--signal=SIGKILL",
                        service.name,
                    ],
                    check=True,
                    capture_output=True,
                    timeout=3,
                    env=target.environment(),
                )
        events.append(event)
        if ready is not None and isinstance(event, Output) and event.data == b"ready!":
            ready.set()
        if control is not None and len(events) == 1:
            check(isinstance(event, Output) and event.data == b"ready!")
            method, fields, _ = control
            check(process.control(method, {"processId": "probe", **fields}, replies.append))

    try:
        if target.binding:
            await target.binding.confirm(proc.stdout)
        try:
            params = start(program, tty, target.home)
            if control is not None and control[0] == "process/write" and not tty:
                params["pipeStdin"] = True
            async with asyncio.timeout(10):
                await process.run(
                    VERSION,
                    params,
                    emit,
                    timeout=0.35 if failure == "deadline" else None,
                    finish_children=lambda: target.finish_children(service),
                    teardown=teardown,
                )
            if control is not None:
                check(replies == [control[2]])
        except Incomplete as exc:
            print(name, "incomplete", exc.reason)
            check(exc.reason == failure and not guard.complete)
            check(
                not events
                if failure != "transport"
                else events == [Output(1, "stdout", b"stable!")]
            )
            try:
                guard.read()
            except Incomplete:
                return events, receipts
            raise RuntimeError from None
        check(failure is None and guard.complete and len(events) == len(receipts))
        check(isinstance(events[-1], Closed))
        outputs = tuple(e for e in events if isinstance(e, Output))
        check(guard.read().chunks == outputs and guard.read(max_bytes=0).chunks == outputs[:1])
        for index, chunk in enumerate(outputs):
            check(guard.read(after=chunk.seq).chunks == outputs[index + 1 :])
        check(len(events) == len(receipts))
        print(name, "verified closure", len(outputs), "chunks")
        return events, receipts
    finally:
        proc.stdin.close()
        if proc.returncode is None:
            try:
                await asyncio.wait_for(proc.wait(), 2)
            except TimeoutError:
                os.killpg(proc.pid, signal.SIGKILL)
                await proc.wait()


async def cancellation(target: Target) -> None:
    # Check the supervised exit and the actual work independently. The stock
    # process may have exited while a descendant still holds the output open.
    stops: tuple[tuple[str, bool, tuple[str, Message, Message]], ...] = (
        ("interrupt", True, ("process/signal", {"signal": "interrupt"}, {})),
        ("pipe-interrupt", False, ("process/signal", {"signal": "interrupt"}, {})),
        (
            "ctrl-c",
            True,
            ("process/write", {"writeId": "ctrl-c", "chunk": "Aw=="}, {"status": "accepted"}),
        ),
        ("terminate", False, ("process/terminate", {}, {"running": True})),
        ("terminal-terminate", True, ("process/terminate", {}, {"running": True})),
    )
    ready = asyncio.Event()
    async with asyncio.TaskGroup() as group:
        peer = group.create_task(
            example(
                target,
                "peer",
                'import os,time; os.write(1,b"ready!"); time.sleep(2); os.write(1,b"done!")',
                ready=ready,
            )
        )
        await asyncio.wait_for(ready.wait(), 5)
        for name, tty, control in stops:
            with tempfile.NamedTemporaryFile(dir=Path.home()) as witness:
                setup = (
                    ""
                    if target.binding
                    else f'import fcntl; f=open({witness.name!r},"rb");fcntl.flock(f,fcntl.LOCK_SH);'
                )
                events, _ = await example(
                    target,
                    name,
                    "import os,time;" + setup + 'os.write(1,b"ready!"); time.sleep(15)',
                    tty=tty,
                    control=control,
                )
                [exit_event] = [e for e in events if isinstance(e, Exited)]
                check(exit_event.code != 0 and not exit_event.sandbox_denied)
                if target.binding is None:
                    fcntl.flock(witness, fcntl.LOCK_EX | fcntl.LOCK_NB)
    output, _ = peer.result()
    check([e.code for e in output if isinstance(e, Exited)] == [0])
    check(b"".join(e.data for e in output if isinstance(e, Output)) == b"ready!done!")


async def qualify(package: Path, binding: DomainUser | None = None) -> None:
    target = Target(executable(package), binding)
    events, audit = await example(
        target,
        "pipes",
        r"""import os,time
os.write(1,b"\xffordinary * ab")
time.sleep(.12)
os.write(2,b"different channel: cde.")
time.sleep(.12)
os.write(1,b"cde! ab")
raise SystemExit(7)""",
    )
    stdout = [e.data for e in events if isinstance(e, Output) and e.stream == "stdout"]
    check(len(stdout) >= 2 and b"".join(stdout) == b"\xffordinary * *****! ab")
    check(
        b"".join(e.data for e in events if isinstance(e, Output) and e.stream == "stderr")
        == b"different channel: ***."
    )
    check([e.code for e in events if isinstance(e, Exited)] == [7])
    check(sum(sum(item.decisions) for item in audit) == 8)
    masked = b"*" * len(b"probe-marker")
    for tty in (False, True):
        events, audit = await example(
            target,
            "terminal" if tty else "stdin",
            'import os; os.write(1,b"ready!"); data=os.read(0,128); os.write(1,b"response "+data)',
            tty=tty,
            control=(
                "process/write",
                {
                    "writeId": "probe-input",
                    "chunk": base64.b64encode(b"probe-marker\n").decode("ascii"),
                },
                {"status": "accepted"},
            ),
        )
        check(
            b"".join(e.data for e in events if isinstance(e, Output))
            == b"ready!"
            + (masked + b"\r\n" if tty else b"")
            + b"response "
            + masked
            + (b"\r\n" if tty else b"\n")
        )
        check(sum(sum(item.decisions) for item in audit) == (2 if tty else 1) * len(masked))
        check([e.code for e in events if isinstance(e, Exited)] == [0])
    await cancellation(target)
    await example(target, "audit", 'print("probe-marker")', failure="audit")
    await example(
        target,
        "disconnected",
        'import os,time;os.write(1,b"stable!");time.sleep(.6)',
        failure="transport",
    )
    await example(
        target, "timeout", 'import os,time;os.write(1,b"ab");time.sleep(.7)', failure="deadline"
    )
    print("stock qualification passed", VERSION)


async def qualify_files(user: DomainUser, peer: DomainUser) -> None:
    """Use shell setup only to create and retire this invocation's synthetic fixtures."""
    token = "fixture-" + uuid4().hex
    root = user.home / token
    outside = Path("/tmp") / token

    async def setup(command: str) -> None:
        proc = await asyncio.create_subprocess_exec(
            *user.command()[:-1],
            command,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            check(await asyncio.wait_for(proc.wait(), 10) == 0)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()

    await setup(
        f"set -eu; umask 077; mkdir {root}; mkdir {outside}; printf outside > {outside}/source; ln -s {outside}/source {root}/link; test -r {root}/link"
    )
    try:
        files = Files(user, RULES)
        data = b"\x00unchanged\xffab"
        await files.write(root / "allowed", data)
        check(await files.read(root / "allowed") == data)
        await files.write(root / "blocked", b"before probe-marker after")
        for path in (root / "blocked", root / "link", outside / "source", peer.home / "other"):
            try:
                await files.read(path)
            except FileRefused:
                continue
            raise RuntimeError("File refusal failed")
        print("original binary and four file refusals verified")
    finally:
        await setup(
            f"set -eu; test -L {root}/link; rm -f -- {root}/allowed {root}/blocked {root}/link {outside}/source; rmdir {root} {outside}"
        )


@dataclass(frozen=True)
class ThreadAccount:
    identity: str
    name: str
    uid: int


# The owner grants three separate login identities. Slot order affects assignment only.
THREADS = (
    ThreadAccount("00000000-0000-4000-8000-000000000010", "labalpha", 1410),
    ThreadAccount("00000000-0000-4000-8000-000000000011", "labbeta", 1411),
    ThreadAccount("00000000-0000-4000-8000-000000000012", "labfork", 1412),
)


def fixture_users(package: Path, root: Path) -> list[DomainUser]:
    return [
        DomainUser(
            account.identity,
            account.name,
            "127.0.0.1",
            22022,
            root / account.identity,
            package,
            contact_binding="10000000" + account.identity[8:],
        )
        for account in THREADS
    ]


async def qualify_bindings(package: Path, root: Path) -> None:
    users = fixture_users(package, root)
    for wrong in (
        replace(users[0], identity=users[1].identity),
        replace(users[0], credentials=users[1].credentials),
    ):
        try:
            await example(Target(executable(package), wrong), "unexpected", "raise SystemExit(1)")
        except BindingRefused:
            print("wrong binding refused")
        else:
            raise RuntimeError("Unverified binding")
    for account, user in zip(THREADS, users, strict=True):
        remote = Target(executable(package), user)
        peers = [str(other.home) for other in users if other != user]
        code = f"""import os
from pathlib import Path
import sys
ok=os.getuid()==os.getgid()=={account.uid} and set(os.getgroups())<={{{account.uid}}} and str(Path.home())=={str(user.home)!r}
ok=ok and not any(os.access(p,os.R_OK) for p in {peers!r})
ok=ok and not os.access({str(root)!r},os.R_OK)
sys.exit(0 if ok else 9)"""
        events, _ = await example(remote, "identity", code)
        check([e.code for e in events if isinstance(e, Exited)] == [0])
    await qualify_files(users[0], users[1])
    await qualify(package, users[0])
    print("three independent domain users verified")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", type=Path, required=True)
    parser.add_argument("--disposable", action="store_true", required=True)
    parser.add_argument(
        "--domain-fixture",
        type=Path,
        help="Private directory holding the three synthetic bindings",
    )
    args = parser.parse_args()
    if not args.disposable or os.geteuid() == 0:
        raise SystemExit("Disposable unprivileged environment required")
    try:
        package = args.package.resolve(strict=True)
        if args.domain_fixture is None:
            asyncio.run(qualify(package))
        else:
            asyncio.run(qualify_bindings(package, args.domain_fixture))
    except Exception:
        sys.exit("Stock qualification failed")


if __name__ == "__main__":
    main()
