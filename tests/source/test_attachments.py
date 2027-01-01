"""Isolated projection of authorized app bytes. No client files or live connections."""

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import cast

import pytest

from domain_agent_server.attachments import (
    COUNT,
    HEADER,
    LIMIT,
    REQUEST,
    ROOT,
    AttachmentRefused,
    ReleaseUnconfirmed,
    Upload,
    deliver,
    prepare,
)
from domain_agent_server.binding import DomainUser

USER = DomainUser(
    "00000000-0000-4000-8000-000000000005",
    "example",
    "system",
    22,
    Path("/grant"),
    Path("/package"),
    contact_binding="10000000-0000-4000-8000-000000000005",
)
TARGET = f"/run/domain-inputs/{USER.identity}/" + ("1" * 32)
PATH = ROOT + "fixture/data/one two.bin"
FILE = Upload("source", PATH, b"\x00\xfe")
LINE = f"## one two.bin: {PATH}"
TEXT = f"{HEADER}\n{LINE}\n{REQUEST}\nread this"


def test_only_the_leading_header_selects_sources_and_order():
    for text in (PATH, f"ordinary text\n{TEXT}", f"~~~\n{TEXT}\n~~~", " "):
        assert prepare("source", text, ()).text == text
        with pytest.raises(AttachmentRefused):
            prepare("source", text, (FILE,))
    two = Upload("source", ROOT + "elsewhere/second", b"")
    text = f"\n{HEADER}\r\n{LINE}\n## 二: {two.path}\n\n{REQUEST}\n{PATH}"
    batch = prepare("source", text, (two, FILE))
    assert batch.bodies == (FILE.data, b"")
    assert batch.render(Path(TARGET)) == text.replace(PATH, TARGET + "/0", 1).replace(
        two.path, TARGET + "/1"
    )
    assert PATH not in repr(batch) and PATH not in repr(FILE)


@pytest.mark.parametrize(
    ("text", "files"),
    [
        (TEXT, ()),
        (TEXT, (replace(FILE, thread="peer"),)),
        (TEXT, (FILE, FILE)),
        (TEXT.replace(LINE, LINE + "\n" + LINE), (FILE,)),
        (TEXT.replace(REQUEST, ""), (FILE,)),
        (TEXT.replace(LINE, ""), (FILE,)),
        (TEXT.replace(LINE, LINE + "\n## unknown"), (FILE,)),
        (TEXT, (replace(FILE, data=b"x" * (LIMIT + 1)),)),
        (TEXT, (FILE,) * (COUNT + 1)),
        (TEXT, (FILE, replace(FILE, path=PATH + "other"))),
    ],
)
def test_incomplete_or_misdirected_batch_never_submitted(text: str, files: tuple[Upload, ...]):
    with pytest.raises(AttachmentRefused):
        prepare("source", text, files)


@pytest.mark.parametrize(
    "bad",
    [
        "/etc/file",
        ROOT + "../x",
        ROOT + "a//b",
        ROOT + "a/./b",
        ROOT + "a\x00x",
        ROOT + "a/" + ROOT + "b",
        ROOT + "b/",
    ],
)
def test_unsafe_references_refused_even_if_provided_by_store(bad: str):
    with pytest.raises(AttachmentRefused):
        prepare("source", TEXT.replace(PATH, bad), (replace(FILE, path=bad),))


class Writer:
    def __init__(self):
        self.data = b""
        self.closed = False

    def write(self, data: bytes):
        self.data += data

    async def drain(self):
        pass

    def close(self):
        self.closed = True


def simulate(
    monkeypatch: pytest.MonkeyPatch,
    *,
    directory: str = TARGET,
    final: bytes = b'{"closed":true}\n',
    bad_exit: bool = False,
) -> Writer:
    writer = Writer()

    @asynccontextmanager
    async def connect(
        self: DomainUser, *, operation: str = "executor"
    ) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter], None]:
        assert self == USER and operation == "input"
        reader = asyncio.StreamReader()
        reader.feed_data(
            json.dumps({"version": 1, "directory": directory}).encode() + b"\n" + final
        )
        reader.feed_eof()
        yield reader, cast(asyncio.StreamWriter, writer)
        if bad_exit:
            raise OSError

    monkeypatch.setattr(DomainUser, "connect", connect)
    return writer


def test_binary_delivery_waits_for_confirmation_and_releases_on_failure(
    monkeypatch: pytest.MonkeyPatch,
):
    writer = simulate(monkeypatch)

    async def check():
        with pytest.raises(InterruptedError):
            async with deliver(USER, prepare("source", TEXT, (FILE,))) as text:
                assert text == TEXT.replace(PATH, TARGET + "/0")
                assert not writer.closed
                raise InterruptedError

    asyncio.run(check())
    assert writer.closed
    line, raw = writer.data.split(b"\n", 1)
    assert json.loads(line) == {"version": 1, "sizes": [2]} and raw == FILE.data


@pytest.mark.parametrize(
    "directory",
    [
        TARGET + "/..",
        TARGET.replace(USER.identity, "other"),
        "/home/user",
        TARGET + "a",
        TARGET + "/0",
    ],
)
def test_wrong_recipient_or_malformed_response_stops_turn(
    monkeypatch: pytest.MonkeyPatch, directory: str
):
    simulate(monkeypatch, directory=directory)

    async def check():
        with pytest.raises(AttachmentRefused):
            async with deliver(USER, prepare("source", TEXT, (FILE,))):
                pytest.fail("Invalid destination accepted")

    asyncio.run(check())


@pytest.mark.parametrize(
    ("final", "bad_exit"), [(b"", False), (b'{"closed":1}\n', False), (b'{"closed":true}\n', True)]
)
def test_no_implicit_retry_after_ambiguous_cleanup(
    monkeypatch: pytest.MonkeyPatch, final: bytes, bad_exit: bool
):
    writer = simulate(monkeypatch, final=final, bad_exit=bad_exit)
    calls: list[str] = []

    async def check():
        with pytest.raises(ReleaseUnconfirmed):
            async with deliver(USER, prepare("source", TEXT, (FILE,))) as text:
                calls.append(text)

    asyncio.run(check())
    assert writer.closed and len(calls) == 1
