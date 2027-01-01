"""Offline KVM only. Produce a synthetic selection for a separate recovery reader."""

import argparse
import asyncio
import os
import subprocess
import sys
import time
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from domain_archive import Description, Limits, Record, Tools

from domain_agent_server import review
from domain_agent_server.assignments import Assignments, identifier
from domain_agent_server.models import Choice
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Launcher, control, policy_for
from domain_agent_server.stock import mapping
from domain_agent_server.uploads import UploadStore

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.qualify_retirement import exercise as retire_fixture
from tools.qualify_threads import ModelExchange, check, configuration, fixture_upload, loopback
from tools.synthetic import seed
from tools.thread_archive import ExportRefused, Selection, archive, directory
from tools.thread_retirement import Recovery

MARKER = "export-fixture"
RULES = Redactor([MARKER.encode()])


async def exercise(
    package: Path,
    age: Path,
    recipient: Path,
    output: Path,
    *,
    reader: Callable[[Record], Recovery] | None = None,
) -> None:
    directory(output.parent)
    check(not os.path.lexists(output))
    tools = Tools(age, Path("/usr/bin/zstd"), Limits(16, 1024**2, 1024**2))
    exchange = ModelExchange()
    selected: list[Selection] = []
    with TemporaryDirectory(dir="/dev/shm") as name:
        home = Path(name)
        launchers = tuple(
            Launcher(str(uuid4()), package / "bin/codex", ("exec-server", "--listen", "stdio"))
            for _ in range(2)
        )
        with loopback(exchange) as port:
            state = home / ".codex"
            state.mkdir(mode=0o700)
            (state / "environments.toml").write_bytes(policy_for(launchers))
            (state / "config.toml").write_text(configuration(port))
            with closing(Assignments(home)) as store, closing(UploadStore(home, RULES)) as uploads:
                async with control(package, home, lambda _: None, launchers=launchers) as stock:
                    for index, launcher in enumerate(launchers):
                        user = launcher.identity
                        env = [
                            {"environmentId": user, "cwd": name, "runtimeWorkspaceRoots": [name]}
                        ]
                        request = str(uuid4())
                        store.submit(request, user, None)
                        reply = await stock.call(
                            "thread/start",
                            {"sandbox": "read-only", "environments": env, **review.settings()},
                        )
                        review.verify(reply)
                        thread = identifier(mapping(reply["thread"])["id"])
                        seed(store, request, user, thread, Choice("fixture", "low"))
                        selected.append(Selection(request, thread, user))
                        uploads.claim(thread, fixture_upload(uploads, "test", index, write=True))
                        for n in range(1 if index else 17):
                            exchange.begin()
                            text = "unselected" if index else f"turn {n} {MARKER}"
                            turn = await stock.call(
                                "turn/start",
                                {
                                    "threadId": thread,
                                    "environments": env,
                                    "input": [{"type": "text", "text": text}],
                                    **review.settings(),
                                },
                            )
                            check(
                                (
                                    await stock.completed(
                                        thread, identifier(mapping(turn["turn"])["id"]), timeout=15
                                    )
                                )["status"]
                                == "completed"
                            )
                    fixture_upload(uploads, "draft", 2, write=True)
                    check(not exchange.failed)
                    print("stock-ready", flush=True)
        # No provider or running controller is available for export.
        (state / "environments.toml").write_bytes(policy_for())
        authorized = frozenset(item.identity for item in launchers)
        own, other = selected
        info = Description(uuid4(), "agent-thread", own.thread, int(time.time()))

        async def seal(row: Selection, rules: Redactor = RULES) -> Record:
            return await archive(
                package=package,
                home=home,
                authorized=authorized,
                selection=row,
                rules=rules,
                tools=tools,
                description=info,
                recipients=recipient,
                destination=output,
            )

        async def refused(row: Selection, rules: Redactor = RULES) -> None:
            try:
                await seal(row, rules)
            except ExportRefused:
                check(not os.path.lexists(output))
                return
            raise RuntimeError

        with closing(Assignments(home)):
            await refused(own)
        await refused(Selection(other.request, own.thread, own.identity))
        await refused(own, Redactor([bytes([255, 0])]))
        print("refusals-verified", flush=True)
        record = await seal(own)
        check(Record.read(output / "record") == record)
        check({p.name for p in output.iterdir()} == {"archive.age", "record"})
        with closing(Assignments(home)) as store:
            own.check(store)
            other.check(store)
        if reader is not None:
            await retire_fixture(
                package, home, output.parent, authorized, own, other, RULES, tools, record, reader
            )
    check(not home.exists())
    print("sealed-and-drained", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    for option in ("--package", "--age", "--recipient", "--output"):
        parser.add_argument(option, type=Path, required=True)
    parser.add_argument("--disposable", action="store_true", required=True)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        check(os.geteuid() != 0)
        check(subprocess.check_output(["systemd-detect-virt", "--vm"]) == b"kvm\n")
        for family in ("-4", "-6"):
            check(
                not subprocess.check_output(
                    ["ip", family, "route", "show", "table", "all", "default"]
                )
            )
        check(len(Path("/proc/swaps").read_text().splitlines()) == 1)
        asyncio.run(exercise(args.package, args.age, args.recipient, args.output))
    except Exception:
        raise SystemExit("Synthetic archive exercise failed") from None


if __name__ == "__main__":
    main()
