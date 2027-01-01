"""Owner-only retirement using fresh evidence of independent recovery and withdrawal."""

import hashlib
import time
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile
from typing import BinaryIO, cast

from domain_archive import Limits, Record, Tools
from domain_archive.format import inventory

from domain_agent_server.assignments import Assignments
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Refused, control
from domain_agent_server.uploads import retire_claimed
from tools.thread_archive import Selection, collect, directory
from tools.transcript import History


class RetirementRefused(Exception):
    """No exception details cross the administrative boundary."""


def fingerprint(source: Path, record: Record, limits: Limits, work: Path) -> bytes:
    with TemporaryFile(dir=work) as catalog:
        inventory(source, record.description, limits, cast(BinaryIO, catalog))
        catalog.seek(0)
        return hashlib.file_digest(catalog, "sha256").digest()


@dataclass(frozen=True, repr=False)
class Recovery:
    """Only the independent reader may issue this result to the trusted operator."""

    record: Record
    inventory: bytes

    def pin(self, selection: Selection) -> bytes:
        info = self.record.description
        if (
            info.kind != "agent-thread"
            or info.identity != selection.thread
            or type(self.inventory) is not bytes
            or len(self.inventory) != 32
            or (info.retain_until is not None and info.retain_until <= time.time())
        ):
            raise RetirementRefused
        return hashlib.sha256(self.record.encode() + self.inventory).digest()


def recover(sealed: Path, record: Record, tools: Tools, identity: Path, work: Path) -> Recovery:
    """Run separately under reader custody with an independently trusted record."""
    directory(work)
    with TemporaryDirectory(dir=work) as path:
        dest = Path(path) / "selection"
        tools.extract(
            sealed, record.receipt, dest, identity=identity, description=record.description
        )
        return Recovery(record, fingerprint(dest, record, tools.limits, work))


async def submit(
    stock: History,
    store: Assignments,
    selection: Selection,
    rules: Redactor,
    evidence: Recovery,
    limits: Limits,
    work: Path,
) -> None:
    with TemporaryDirectory(dir=work) as path:
        source = Path(path)
        await collect(stock, store, selection, rules, source)
        if fingerprint(source, evidence.record, limits, work) != evidence.inventory:
            raise RetirementRefused
    pin = evidence.pin(selection)
    store.submit_retirement(selection.request, selection.thread, selection.identity, pin)
    reply = await stock.call(
        "thread/delete", {"threadId": selection.thread, "savedSideChatIds": []}
    )
    if reply != {}:
        raise RetirementRefused
    store.confirm_deletion(selection.thread, pin)


async def absent(stock: History, thread: str) -> None:
    # This is a postcondition of an acknowledged deletion, never an inferred success.
    try:
        await stock.call("thread/read", {"threadId": thread, "includeTurns": False})
    except Refused as exc:
        if exc.code == -32600:
            return
    raise RetirementRefused


async def retire(
    *,
    home: Path,
    package: Path,
    authorized: frozenset[str],
    rules: Redactor,
    selection: Selection,
    limits: Limits,
    work: Path,
    withdrawn: Callable[[Selection], bool],
    recovery: Callable[[Selection], Recovery],
) -> None:
    """Administrative callbacks run under the controller lock. No client inputs."""
    try:
        directory(home)
        directory(work)
        if (
            work.is_relative_to(home)
            or not (home / "assignments.sqlite3").is_file()
            or type(authorized) is not frozenset
            or selection.identity in authorized
        ):
            raise RetirementRefused
        with closing(Assignments(home)) as store:
            if withdrawn(selection) is not True:
                raise RetirementRefused
            evidence = recovery(selection)
            pin = evidence.pin(selection)
            phase = store.retirement(selection.request, selection.thread, selection.identity, pin)
            if phase == "retired":
                return
            if phase is None:
                async with control(package, home, lambda _: None) as stock:
                    await submit(stock, store, selection, rules, evidence, limits, work)
            elif phase != "deleted":
                # A lost reply must never cause a second delete.
                raise RetirementRefused
            async with control(package, home, lambda _: None) as stock:
                await absent(stock, selection.thread)
            retire_claimed(home, selection.thread)
            store.finish_retirement(selection.thread, pin)
    except Exception:
        raise RetirementRefused("Thread retirement unavailable") from None
