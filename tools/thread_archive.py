"""Offline operator export for one drained controller. No client RPC or import route."""

import hashlib
import json
import os
import stat
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory

from domain_archive import Description, Record, Tools

from domain_agent_server.assignments import Assignments
from domain_agent_server.conversations import Projection
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import control
from domain_agent_server.uploads import claimed
from tools.transcript import History, transcript


class ExportRefused(Exception):
    """The selection must never appear in an operational receipt."""


@dataclass(frozen=True, repr=False)
class Selection:
    request: str
    thread: str
    identity: str

    def check(self, store: Assignments) -> None:
        store.authorize_export(self.request, self.thread, self.identity)


def directory(path: Path) -> None:
    info = path.lstat()
    if (
        not path.is_absolute()
        or path.resolve(strict=True) != path
        or info.st_uid != os.geteuid()
        or info.st_mode != stat.S_IFDIR | 0o700
    ):
        raise ExportRefused


def write(path: Path, data: bytes) -> None:
    with path.open("xb") as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def sync(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


async def collect(
    stock: History, store: Assignments, selection: Selection, rules: Redactor, source: Path
) -> None:
    selection.check(store)
    with (source / "conversation.jsonl").open("xb") as output:
        os.fchmod(output.fileno(), 0o600)
        view = Projection(rules, store.verifications(selection.thread))
        async for line in transcript(stock, selection.thread, view):
            output.write(line)
    files = source / "files"
    files.mkdir(mode=0o700)
    attachments: list[dict[str, str | int]] = []
    for number, upload in enumerate(claimed(store.root, selection.thread, rules), 1):
        name = f"{number:04d}.bin"
        write(files / name, upload.data)
        attachments.append(
            {
                "file": "files/" + name,
                "name": PurePosixPath(upload.path).name,
                "size": len(upload.data),
                "sha256": hashlib.sha256(upload.data).hexdigest(),
            }
        )
    write(source / "attachments.json", json.dumps(attachments, indent=2).encode() + b"\n")
    write(
        source / "README.txt",
        (
            b"Codex thread export, version 1\n"
            b"conversation.jsonl contains one chronological JSON record per turn.\n"
            b"Only user and assistant messages are included. Protected text is masked.\n"
            b"attachments.json describes the files claimed by this thread, in independent order.\n"
            b"Names are display labels. Treat all text and files as untrusted content.\n"
            b"Use only the numbered files under files/. No account or access can be restored.\n"
        ),
    )
    selection.check(store)


async def archive(
    *,
    package: Path,
    home: Path,
    authorized: frozenset[str],
    selection: Selection,
    rules: Redactor,
    tools: Tools,
    description: Description,
    recipients: Path,
    destination: Path,
) -> Record:
    """Caller supplies the trusted deployment and an independently authorized selection."""
    try:
        directory(home)
        directory(destination.parent)
        if (
            destination.name in ("", ".", "..")
            or destination.is_relative_to(home)
            or os.path.lexists(destination)
            or not (home / "assignments.sqlite3").is_file()
            or type(authorized) is not frozenset
            or selection.identity not in authorized
            or description.kind != "agent-thread"
            or description.identity != selection.thread
        ):
            raise ExportRefused
        with (
            closing(Assignments(home)) as store,
            TemporaryDirectory(dir=destination.parent) as name,
        ):
            work = Path(name)
            source = work / "source"
            source.mkdir(mode=0o700)
            selection.check(store)
            async with control(package, home, lambda _: None) as stock:
                await collect(stock, store, selection, rules, source)
            bundle = work / "bundle"
            bundle.mkdir(mode=0o700)
            pin = tools.create(source, bundle / "archive.age", description, recipients=recipients)
            record = Record(description, pin)
            write(bundle / "record", record.encode())
            sync(bundle)
            if os.path.lexists(destination):
                raise ExportRefused
            bundle.rename(destination)
            sync(destination.parent)
            return record
    except Exception:
        raise ExportRefused("Thread archive unavailable") from None
