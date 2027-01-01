"""Controller-side socket fixtures for the private hosting protocol."""

import asyncio
import os
import socket
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID

from domain_delegation import decode, encode
from domain_delegation.schema import Message

from domain_agent_server import delegation, hosting
from tools.synthetic import SITE


@contextmanager
def listener() -> Generator[tuple[hosting.Issuer, Path]]:
    with TemporaryDirectory() as directory:
        endpoint = Path(directory) / "binding.sock"
        path = endpoint.with_name("hosting.sock")
        with (
            patch.object(delegation, "allocation"),
            hosting.listen(
                replace(SITE, publisher=os.geteuid(), directory=Path(directory))
            ) as issuer,
        ):
            assert path.is_socket() and not endpoint.exists()
            yield issuer, path
        assert not path.exists()


async def publisher(path: Path, result: Message | None, *, stale: bool = False) -> Message:
    loop = asyncio.get_running_loop()
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as peer:
        peer.setblocking(False)
        await loop.sock_connect(peer, str(path))
        hello = SITE.route.envelope()
        if stale:
            hello["generation"] = str(UUID(int=13))
        await loop.sock_sendall(peer, encode(hello))
        data = await loop.sock_recv(peer, 4096)
        if stale:
            assert data == b""
            return {}
        if result is not None:
            await loop.sock_sendall(peer, encode(result))
        return decode(data)
