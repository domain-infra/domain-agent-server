"""Simulate role boundaries without opening a network listener."""

import os
import socket
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from domain_agent_server_ingress import ingress
from domain_agent_server_ingress.client_commands import UnsupportedCommand

ENDPOINT = Path("/run/controller/client.sock")


def test_kernel_peer_uid():
    left, right = socket.socketpair()
    with left, right:
        assert ingress.peer_uid(left) == os.getuid()
        assert ingress.peer_identity(left) == (os.getpid(), os.getuid())


def test_refuse_unverified_controller(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(os, "getuid", lambda: 1002)
    monkeypatch.setattr(os, "geteuid", lambda: 1002)
    for uid in (0, -1, 1002):
        with pytest.raises(UnsupportedCommand):
            ingress.ready(ENDPOINT, uid)


def test_socket_ownership(monkeypatch: pytest.MonkeyPatch):
    def resolve(path: Path, *, strict: bool) -> Path:
        assert strict
        return path

    metadata = {
        Path("/"): (0, stat.S_IFDIR | 0o755),
        Path("/run"): (0, stat.S_IFDIR | 0o755),
        ENDPOINT.parent: (1003, stat.S_IFDIR | 0o710),
        ENDPOINT: (1003, stat.S_IFSOCK | 0o660),
    }

    def info(path: Path):
        uid, mode = metadata[path]
        return SimpleNamespace(st_uid=uid, st_mode=mode)

    monkeypatch.setattr(Path, "resolve", resolve)
    monkeypatch.setattr(Path, "lstat", info)
    ingress.verify_path(ENDPOINT, 1003)
    for path, owner, mode in (
        (ENDPOINT, 1002, stat.S_IFSOCK | 0o660),
        (ENDPOINT, 1003, stat.S_IFREG | 0o660),
        (ENDPOINT, 1003, stat.S_IFSOCK | 0o666),
        (ENDPOINT.parent, 1003, stat.S_IFDIR | 0o770),
        (ENDPOINT.parent, 1002, stat.S_IFDIR | 0o700),
        (Path("/run"), 0, stat.S_IFDIR | 0o777),
    ):
        previous = metadata[path]
        metadata[path] = (owner, mode)
        with pytest.raises(UnsupportedCommand):
            ingress.verify_path(ENDPOINT, 1003)
        metadata[path] = previous


def test_bootstrap_responses():
    assert ingress.response("bootstrap-uid", 1200) == b"1200\n"
    assert ingress.response("platform-version", 1200) == b"Linux\n"
    assert ingress.response("restart-proxy", 1200) == b""
    assert ingress.response("proxy", 1200) == b""
