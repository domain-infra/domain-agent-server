"""Deliver authenticated uploads to one turn without opening paths from the prompt."""

import asyncio
import json
import re
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path

from domain_agent_server.binding import DomainUser
from domain_agent_server.stock import frame

LIMIT = 2**20
COUNT = 16
HEADER = "# Files mentioned by the user:"
REQUEST = "## My request:"
ROOT = "/tmp/codex-remote-attachments/"


class AttachmentRefused(Exception):
    """No delivery was confirmed. Do not include source names in diagnostics."""


class ReleaseUnconfirmed(Exception):
    """A submitted turn may have run. Never retry the turn to release files."""


@dataclass(frozen=True, slots=True)
class Upload:
    """An immutable snapshot from the private app's authorized upload store."""

    thread: str
    path: str = field(repr=False)
    data: bytes = field(repr=False)


@dataclass(frozen=True, slots=True)
class Batch:
    text: str = field(repr=False)
    bodies: tuple[bytes, ...] = field(repr=False)
    spans: tuple[tuple[int, int], ...]

    def render(self, directory: Path) -> str:
        text = self.text
        for index in reversed(range(len(self.spans))):
            start, stop = self.spans[index]
            text = text[:start] + str(directory / str(index)) + text[stop:]
        return text


def references(text: str) -> dict[str, tuple[int, int]]:
    lines = text.splitlines(keepends=True)
    first = next((n for n, line in enumerate(lines) if line.strip()), None)
    if first is None or lines[first].rstrip("\r\n") != HEADER:
        return {}
    offset = sum(map(len, lines[: first + 1]))
    found: dict[str, tuple[int, int]] = {}
    for line in lines[first + 1 :]:
        value = line.rstrip("\r\n")
        if value == REQUEST:
            if not found:
                raise AttachmentRefused
            return found
        if value.strip():
            match = re.fullmatch(r"## (.+): (/tmp/codex-remote-attachments/.+)", value)
            if not match or value.count(ROOT) != 1 or not value.isprintable():
                raise AttachmentRefused
            label, path = match.groups()
            if (
                len(label.encode()) > 512
                or len(path.encode()) > 4096
                or path != str(Path(path))
                or ".." in Path(path).parts
                or path in found
                or len(found) >= COUNT
            ):
                raise AttachmentRefused
            found[path] = (offset + match.start(2), offset + match.end(2))
        offset += len(line)
    raise AttachmentRefused


def prepare(thread: str, text: str, uploads: tuple[Upload, ...]) -> Batch:
    """Only a leading native header can select existing, thread-authorized snapshots."""
    if len(uploads) > COUNT:
        raise AttachmentRefused
    available = {item.path: item for item in uploads}
    if len(available) != len(uploads):
        raise AttachmentRefused
    size = 0
    for item in uploads:
        if item.thread != thread or type(item.data) is not bytes:
            raise AttachmentRefused
        size += len(item.data)
        if size > LIMIT:
            raise AttachmentRefused
    found = references(text)
    if found.keys() != available.keys():
        raise AttachmentRefused
    return Batch(text, tuple(available[path].data for path in found), tuple(found.values()))


def directory(user: DomainUser, line: bytes) -> Path:
    reply = frame(line)
    path = reply.get("directory")
    if (
        set(reply) != {"version", "directory"}
        or type(reply["version"]) is not int
        or reply["version"] != 1
        or not isinstance(path, str)
        or not re.fullmatch(rf"/run/domain-inputs/{user.identity}/[0-9a-f]{{32}}", path)
    ):
        raise AttachmentRefused
    return Path(path)


@asynccontextmanager
async def deliver(user: DomainUser, batch: Batch) -> AsyncGenerator[str, None]:
    """Acknowledge the entire batch before submission, and cleanup after completion."""
    if not batch.bodies:
        yield batch.text
        return
    admitted = False
    completed = False
    try:
        async with user.connect(operation="input") as (reader, writer):
            async with asyncio.timeout(15):
                header = {"version": 1, "sizes": [len(data) for data in batch.bodies]}
                writer.write(json.dumps(header).encode() + b"\n")
                for data in batch.bodies:
                    writer.write(data)
                await writer.drain()
                path = directory(user, await reader.readline())
            admitted = True
            try:
                yield batch.render(path)
                completed = True
            finally:
                try:
                    async with asyncio.timeout(6):
                        writer.close()
                        reply = frame(await reader.readline())
                        if set(reply) != {"closed"} or reply["closed"] is not True:
                            raise ReleaseUnconfirmed
                except Exception:
                    raise ReleaseUnconfirmed from None
    except Exception:
        if completed:
            raise ReleaseUnconfirmed from None
        if admitted:
            raise
        raise AttachmentRefused from None
