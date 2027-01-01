"""Forced command for an app-owned OpenSSH login with a separate controller UID."""

import json
import os
import pwd
import socket
import stat
import struct
import sys
import zipfile
from pathlib import Path

from domain_agent_server_ingress.client_commands import Operation, UnsupportedCommand, parse
from domain_agent_server_ingress.distribution import executable


def verify_parent(path: Path, owner: int) -> None:
    # The stock proxy opens the pathname again. Only the controller and root
    # may replace a path component between the readiness check and that open.
    if (
        not path.is_absolute()
        or path.parent.resolve(strict=True) != path.parent
        or path.name in ("", "..")
    ):
        raise UnsupportedCommand
    for directory in path.parents:
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, owner) or info.st_mode & 0o022:
            raise UnsupportedCommand


def verify_path(path: Path, owner: int) -> None:
    verify_parent(path, owner)
    endpoint = path.lstat()
    if not stat.S_ISSOCK(endpoint.st_mode) or endpoint.st_uid != owner or endpoint.st_mode & 0o007:
        raise UnsupportedCommand


def peer_identity(peer: socket.socket) -> tuple[int, int]:
    pid, uid, _ = struct.unpack(
        "iII", peer.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII"))
    )
    return int(pid), int(uid)


def peer_uid(peer: socket.socket) -> int:
    return peer_identity(peer)[1]


def ready(path: Path, owner: int) -> None:
    if (
        type(owner) is not int
        or owner <= 0
        or os.getuid() in (0, owner)
        or os.getuid() != os.geteuid()
    ):
        raise UnsupportedCommand
    verify_path(path, owner)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
        peer.settimeout(3)
        peer.connect(str(path))
        if peer_uid(peer) != owner:
            raise UnsupportedCommand


def response(operation: Operation, uid: int) -> bytes:
    if operation == "bootstrap-uid":
        return f"{uid}\n".encode("ascii")
    if operation in ("platform", "platform-version"):
        return b"Linux\n"
    return b""


def run(command: str, package: Path, endpoint: Path, owner: int, home: Path) -> int:
    prefix, operation = parse(command)
    ready(endpoint, owner)
    uid = os.getuid()
    if not home.is_absolute() or home.resolve(strict=True) != home:
        raise UnsupportedCommand
    info = home.lstat()
    if info.st_uid != uid or info.st_mode != stat.S_IFDIR | 0o700:
        raise UnsupportedCommand
    program = (
        executable(package) if operation in ("version", "platform-version", "proxy") else None
    )
    output = prefix + response(operation, uid)
    if output and os.write(1, output) != len(output):
        raise UnsupportedCommand
    if program is None:
        # The desktop accepts a no-match result. Never signal the controller.
        return 1 if operation == "restart-proxy" else 0
    os.chdir(home)
    args = (
        ["app-server", "proxy", "--sock", str(endpoint)] if operation == "proxy" else ["--version"]
    )
    with open(os.devnull, "wb") as discard:
        os.dup2(discard.fileno(), 2)
    os.execve(
        program,
        [str(program), *args],
        {"HOME": str(home), "CODEX_HOME": str(home / ".codex"), "PATH": "/usr/bin:/bin"},
    )


def authenticated(keys: list[str], uid: int) -> None:
    """Require the public key reported for this SSH connection, including reused transports."""
    path = Path(os.environ["SSH_USER_AUTH"])
    with path.open("rb") as record:
        info = os.fstat(record.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid not in (0, uid)
            or info.st_mode & 0o022
            or info.st_nlink != 1
        ):
            raise UnsupportedCommand
        evidence = record.read(1024)
    if evidence not in {b"publickey " + key.encode("ascii") + b"\n" for key in keys}:
        raise UnsupportedCommand


def main() -> None:
    """OpenSSH invokes a fixed argv for key lookup or for the forced command."""
    os.umask(0o077)
    try:
        with zipfile.ZipFile(sys.argv[0]) as program:
            package, endpoint, owner, login, keys = json.loads(program.read("client.json"))
        if login <= 0 or login != os.getuid() or os.geteuid() != login or login == owner:
            raise UnsupportedCommand
        if sys.argv[1:] == ["keys"]:
            verify_path(Path(endpoint), owner)
            for key in keys:
                print("restrict " + key)
            return
        if sys.argv[1:] != ["client"]:
            raise UnsupportedCommand
        authenticated(keys, login)
        result = run(
            os.environ.get("SSH_ORIGINAL_COMMAND", ""),
            Path(package),
            Path(endpoint),
            owner,
            Path(pwd.getpwuid(login).pw_dir),
        )
    except Exception:
        raise SystemExit(126) from None
    raise SystemExit(result)
