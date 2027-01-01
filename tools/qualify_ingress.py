"""Check the disposable loopback OpenSSH fixture from the mock controller UID."""

import argparse
import asyncio
import os
import pwd
import shlex
import socket
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast

from domain_agent_server.publication import Publication, enrollment
from domain_agent_server_ingress.distribution import VERSION
from domain_agent_server_ingress.ingress import peer_uid

ROOT = Path("/run/client-test")
ENDPOINT = ROOT / "peer/client.sock"
PACKET = bytes(range(256)) * 1024
PREFIX = b"\n__CODEX_SYNTHETIC_PROXY__\n"


def client_key() -> str:
    return " ".join((ROOT / "client/authorized.pub").read_text().split()[:2])


def publication(login: int) -> Publication:
    return Publication.for_login(
        Path("/opt/codex-test-0.177.4"), ENDPOINT, login, enrollment([client_key()])
    )


def check(value: bool) -> None:
    if not value:
        raise RuntimeError


type Key = Literal["authorized", "other"]


def ssh_command(command: str, *, key: Key = "authorized", via: Path | None = None) -> list[str]:
    return [
        "/usr/bin/ssh",
        *(["-S", str(via)] if via else []),
        "-F",
        "/dev/null",
        "-T",
        "-oBatchMode=yes",
        "-oIdentitiesOnly=yes",
        "-oIdentityAgent=none",
        "-oStrictHostKeyChecking=yes",
        "-oGlobalKnownHostsFile=/dev/null",
        f"-oUserKnownHostsFile={ROOT}/known_hosts",
        "-oConnectTimeout=3",
        "-i",
        str(ROOT / "client" / key),
        "-p",
        "23691",
        "native-lab@127.0.0.1",
        command,
    ]


async def client(
    command: str, *, key: Key = "authorized", via: Path | None = None
) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        *ssh_command(command, key=key, via=via),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )


async def request(
    command: str,
    status: int = 0,
    reply: bytes = b"",
    *,
    key: Key = "authorized",
    via: Path | None = None,
) -> None:
    process = await client(command, key=key, via=via)
    try:
        async with asyncio.timeout(10):
            data, _ = await process.communicate(b"")
            if process.returncode != status:
                print("request expected", status, "received", process.returncode, flush=True)
            check(data == reply and process.returncode == status)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def proxy(*, disconnect: bool = False) -> None:
    payload = "export PATH=/usr/bin:/bin; printf '\\n%s\\n' __CODEX_SYNTHETIC_PROXY__; exec codex app-server proxy"
    process = await client(shlex.join(["/bin/sh", "-c", payload]))
    try:
        if process.stdin is None or process.stdout is None:
            raise RuntimeError
        async with asyncio.timeout(12):
            check(await process.stdout.readexactly(len(PREFIX)) == PREFIX)
            process.stdin.write(PACKET)
            await process.stdin.drain()
            check(await process.stdout.readexactly(len(PACKET)) == PACKET[::-1])
            if disconnect:
                process.kill()
            else:
                process.stdin.close()
                check(not await process.stdout.read(1))
            code = await process.wait()
            check(code == (-9 if disconnect else 0))
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


@dataclass
class Receipts:
    failures: int = 0
    transfers: int = 0
    open_sessions: int = 0


async def exercise(login: int) -> None:
    check(os.getuid() != 0 and login > 0 and login != os.getuid())
    check(not ENDPOINT.exists() and not ENDPOINT.is_symlink())
    receipts = Receipts()

    async def receive(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        receipts.open_sessions += 1
        try:
            check(peer_uid(cast(socket.socket, writer.get_extra_info("socket"))) == login)
            async with asyncio.timeout(10):
                first = await reader.read(1)
                if first:
                    check(first + await reader.readexactly(len(PACKET) - 1) == PACKET)
                    writer.write(PACKET[::-1])
                    await writer.drain()
                    receipts.transfers += 1
                    check(not await reader.read(1))
        except Exception:
            receipts.failures += 1
        finally:
            writer.close()
            receipts.open_sessions -= 1

    print("verifying unready refusal", flush=True)
    await request("uname -s", 255)
    async with await asyncio.start_unix_server(receive, path=ENDPOINT):
        try:
            ENDPOINT.chmod(0o660)
            await request("uname -s", 255, key="other")
            await request("uname -s", reply=b"Linux\n")
            await request("codex --version", reply=f"codex-cli {VERSION}\n".encode())
            print("verified enrolled, unknown key, platform and stock version", flush=True)
            for command in (
                "id",
                "codex app-server proxy --sock /other",
                "codex --version; id",
                "internal-sftp",
            ):
                await request(command, 126)
            ENDPOINT.chmod(0o666)
            await request("uname -s", 255)
            ENDPOINT.chmod(0o660)
            print(
                "verified refusal of other commands, alternate socket and insecure mode",
                flush=True,
            )
            await asyncio.gather(proxy(), proxy(disconnect=True))
            await request(
                'pkill -9 -U "$(id -u)" -f ' + shlex.quote("codex.* app-server.* --listen"), 1
            )
            await proxy()
            async with asyncio.timeout(5):
                while receipts.open_sessions:
                    await asyncio.sleep(0.05)
            check(not receipts.failures and receipts.transfers == 3)
            print(
                "verified peer UID, binary framing, concurrency, abrupt drop and reconnect",
                flush=True,
            )
        finally:
            ENDPOINT.unlink(missing_ok=True)


async def rotate(login: int) -> None:
    """A previously authenticated master must not open new sessions after revocation."""
    path = ROOT / "client" / "master"
    original = publication(login)
    other = " ".join((ROOT / "client/other.pub").read_text().split()[:2])
    replacement = Publication.for_login(
        Path("/opt/codex-test-0.177.4"), ENDPOINT, login, enrollment([other])
    )
    async with await asyncio.start_unix_server(close_connection, path=ENDPOINT):
        ENDPOINT.chmod(0o660)
        master = None
        try:
            with original.active():
                shared = ssh_command("uname -s", via=path)
                master = await asyncio.create_subprocess_exec(
                    shared[0],
                    "-M",
                    "-N",
                    *shared[1:-1],
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                async with asyncio.timeout(5):
                    while not path.is_socket():
                        check(master.returncode is None)
                        await asyncio.sleep(0.05)
                await request("uname -s", reply=b"Linux\n", via=path)
            check(not original.path.exists())
            with replacement.active():
                await request("uname -s", 126, via=path)
                await request("uname -s", 255)
                await request("uname -s", reply=b"Linux\n", key="other")
                check(master.returncode is None)
            print(
                "verified revocation on existing and fresh connections and replacement access",
                flush=True,
            )
        finally:
            if master is not None and master.returncode is None:
                master.terminate()
                async with asyncio.timeout(5):
                    await master.wait()
            ENDPOINT.unlink(missing_ok=True)


def close_connection(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    writer.close()


def wrong_peer(login: int) -> None:
    """Bind as root, then permanently drop privilege before any client activity."""
    check(os.getuid() == 0 and pwd.getpwnam("native-lab").pw_uid == login)
    controller = pwd.getpwnam("codex-lab")
    check(controller.pw_uid >= 1002 and controller.pw_uid != login and controller.pw_gid > 0)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(ENDPOINT))
        try:
            os.chown(ENDPOINT, controller.pw_uid, pwd.getpwuid(login).pw_gid)
            ENDPOINT.chmod(0o660)
            listener.listen(1)
            listener.settimeout(2)
            os.setgroups([])
            os.setgid(controller.pw_gid)
            os.setuid(controller.pw_uid)
            with publication(login).active():
                asyncio.run(request("uname -s", 126))
            connection, _ = listener.accept()
            with connection:
                connection.settimeout(2)
                check(not connection.recv(1))
            print("verified refusal of wrong process behind correctly owned socket", flush=True)
        finally:
            ENDPOINT.unlink()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable", action="store_true", required=True)
    parser.add_argument("--login-uid", type=int, required=True)
    parser.add_argument("--wrong-peer", action="store_true")
    args = parser.parse_args()
    try:
        if args.wrong_peer:
            wrong_peer(args.login_uid)
        else:
            with publication(args.login_uid).active():
                asyncio.run(exercise(args.login_uid))
            # Separate the deliberate denials from rotation on one loopback address.
            # Allow OpenSSH's accumulated per-source authentication penalties to expire.
            time.sleep(16)
            asyncio.run(rotate(args.login_uid))
    except Exception as error:
        import traceback

        locations = [
            f.lineno
            for f in traceback.extract_tb(error.__traceback__)
            if Path(f.filename).name == "qualify_ingress.py"
        ]
        print("ingress stages", locations, flush=True)
        raise SystemExit("Ingress qualification failed") from None
