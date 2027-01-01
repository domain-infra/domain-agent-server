"""Exercise local notification isolation and independent controller progress."""

import asyncio
import os
import socket
from contextlib import suppress
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from domain_notifications.handoff import LIMIT

from domain_agent_server import notifications
from tools.synthetic import SITE


@pytest.mark.parametrize("fault", ["none", "uid", "removed", "too-large"])
def test_require_receiver_and_current_packet_identity(fault: str):
    source, peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    uid = os.geteuid()
    seen: list[bytes] = []

    async def accept(body: bytes) -> bytes:
        seen.append(body)
        return b"accepted"

    with (
        source,
        peer,
        patch.object(
            notifications.pwd,
            "getpwnam",
            return_value=SimpleNamespace(pw_uid=uid + int(fault in ("uid", "removed"))),
        ),
    ):
        peer.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        peer.setblocking(False)
        source.settimeout(1)
        source.send(b"x" * (LIMIT + 1) if fault == "too-large" else b"request")
        asyncio.run(notifications.handle(SITE, peer, accept, uid + int(fault == "uid")))
        if fault == "none":
            assert seen == [b"request"] and source.recv(16) == b"accepted"
        else:
            assert not seen
            with suppress(ConnectionResetError):
                assert source.recv(1) == b""


def test_slow_lookup_cannot_block_an_independent_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # The absolute pytest directory may exceed the Unix socket address limit.
    monkeypatch.chdir(tmp_path)

    async def run():
        blocked = asyncio.Event()
        release = asyncio.Event()

        async def accept(body: bytes) -> bytes:
            if body == b"slow":
                blocked.set()
                await release.wait()
            return body

        name = "./notify"
        loop = asyncio.get_running_loop()
        with (
            socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener,
            socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as slow,
            socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as other,
            patch.object(
                notifications.pwd, "getpwnam", return_value=SimpleNamespace(pw_uid=os.geteuid())
            ),
        ):
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
            listener.bind(name)
            listener.listen(4)
            for sock in (listener, slow, other):
                sock.setblocking(False)
            task = asyncio.create_task(notifications.listen(SITE, listener, accept, os.geteuid()))
            try:
                async with asyncio.timeout(2):
                    await loop.sock_connect(slow, name)
                    slow.send(b"slow")
                    await blocked.wait()
                    await loop.sock_connect(other, name)
                    other.send(b"ready")
                    assert await loop.sock_recv(other, 16) == b"ready"
                    release.set()
                    assert await loop.sock_recv(slow, 16) == b"slow"
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task

    asyncio.run(run())


def test_adapter_cannot_pin_itself_or_root():
    for uid in (os.geteuid(), 0):
        with pytest.raises(ValueError):
            notifications.relay(SITE, b"invalid", uid)
