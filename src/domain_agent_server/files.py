"""Bounded original-byte access to the assigned home via a stock filesystem RPC."""

import asyncio
import base64
import binascii
from pathlib import Path

from domain_agent_server.binding import DomainUser
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import Executor, Message, result
from domain_agent_server_ingress.distribution import VERSION

MAX_FILE = 1024 * 1024


class FileRefused(Exception):
    """No partial result. Never retry an uncertain write."""


def original(value: object, rules: Redactor) -> bytes:
    if not isinstance(value, str) or len(value) > 4 * ((MAX_FILE + 2) // 3):
        raise FileRefused
    try:
        data = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error):
        raise FileRefused from None
    if len(data) > MAX_FILE or base64.b64encode(data).decode("ascii") != value:
        raise FileRefused
    return admitted(data, rules)


def admitted(data: bytes, rules: Redactor) -> bytes:
    if len(data) > MAX_FILE:
        raise FileRefused
    stream = rules.stream()
    _, flags = stream.feed(data)
    _, suffix = stream.finish()
    if any(flags) or any(suffix):
        raise FileRefused
    return data


def request(home: Path, path: Path, *, write: bool) -> Message:
    if not path.is_relative_to(home) or path == home or ".." in path.parts or "\x00" in str(path):
        raise FileRefused
    root = home.as_uri()
    return {
        "path": path.as_uri(),
        "sandbox": {
            "permissions": {
                "type": "managed",
                "file_system": {
                    "type": "restricted",
                    "entries": [
                        {
                            "path": {"type": "path", "path": root},
                            "access": "write" if write else "read",
                        }
                    ],
                },
                "network": "restricted",
            },
            "cwd": root,
            "workspaceRoots": [root],
            "userHomeDir": root,
            "temporaryDirectories": [],
            "windowsSandboxLevel": "disabled",
            "useLegacyLandlock": False,
        },
    }


class _Exchange(Executor):
    async def once(self, method: str, params: Message) -> Message:
        await self.initialize(VERSION)
        await self._send(method, params, 2)
        return result(await self._receive(), 2)


class Files:
    def __init__(self, binding: DomainUser, rules: Redactor):
        self._user = binding
        self._rules = rules

    async def _call(self, method: str, params: Message) -> Message:
        try:
            async with asyncio.timeout(15), self._user.connect() as (reader, writer):
                return await _Exchange(reader, writer).once(method, params)
        except Exception:
            raise FileRefused from None

    async def read(self, path: Path) -> bytes:
        params = request(self._user.home, path, write=False)
        reply = await self._call("fs/readFile", params)
        if set(reply) != {"dataBase64"}:
            raise FileRefused
        return original(reply["dataBase64"], self._rules)

    async def write(self, path: Path, data: bytes) -> None:
        if len(data) > MAX_FILE:
            raise FileRefused
        params = request(self._user.home, path, write=True)
        params["dataBase64"] = base64.b64encode(data).decode("ascii")
        if await self._call("fs/writeFile", params):
            raise FileRefused
