"""A credential-free native WebSocket client over the disposable stock SSH proxy."""

import argparse
import asyncio
import base64
import json
import os
import socket
import sys
import tempfile
import threading
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, closing
from pathlib import Path
from typing import cast

from websockets.asyncio.client import ClientConnection, unix_connect
from websockets.exceptions import InvalidStatus

from domain_agent_server.assignments import Assignments, identifier
from domain_agent_server.audit import Ledger
from domain_agent_server.models import Catalog, Choice
from domain_agent_server.native import Client, decode, encode
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import catalog, control, policy_for
from domain_agent_server.stock import FRAME_LIMIT, Message, mapping
from domain_agent_server.transport import listen
from domain_agent_server.uploads import UploadStore

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools.qualify_ingress import ENDPOINT, check, client_key, publication, ssh_command
from tools.qualify_stock import THREADS, fixture_users
from tools.qualify_threads import MARKER, Exchange, configuration, fixture_bytes, loopback
from tools.synthetic import installation

EXPECTED_TEXT = "fixture complete " + "*" * len(MARKER)


@asynccontextmanager
async def connect() -> AsyncGenerator[ClientConnection, None]:
    local, remote = socket.socketpair()
    with local, remote:
        process = await asyncio.create_subprocess_exec(
            *ssh_command("codex app-server proxy"),
            stdin=remote.fileno(),
            stdout=remote.fileno(),
            stderr=asyncio.subprocess.DEVNULL,
        )
        remote.close()
        try:
            async with unix_connect(
                sock=local,
                proxy=None,
                compression=None,
                max_size=FRAME_LIMIT,
                open_timeout=8,
                close_timeout=2,
            ) as ws:
                yield ws
            async with asyncio.timeout(4):
                check(await process.wait() == 0)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()


async def invoke(
    ws: ClientConnection, method: str, params: Message | None, *, refuse: bool = False
) -> Message:
    await ws.send(encode({"method": method, "params": params, "id": "probe"}))
    async with asyncio.timeout(8):
        response = decode(await ws.recv())
    check(response["id"] == "probe")
    if refuse:
        check(response == {"id": "probe", "error": {"code": -32602, "message": "REQUEST_REFUSED"}})
        return {}
    return mapping(response["result"])


async def initialize(ws: ClientConnection) -> None:
    result = await invoke(ws, "initialize", {"clientInfo": {"name": "fixture", "version": "1"}})
    check(result["codexHome"] == "/home/client/.codex" and result["platformOs"] == "linux")
    await ws.send(encode({"method": "initialized", "params": {}}))


async def exercise(package: Path, login: int, home: Path) -> None:
    state = home / ".codex"
    state.mkdir(mode=0o700)
    (state / "environments.toml").write_bytes(policy_for())
    (state / "config.toml").write_text("[analytics]\nenabled=false\n[feedback]\nenabled=false\n")
    directory = "/tmp/codex-remote-attachments/draft/fixture"
    path = directory + "/data.bin"
    payload = base64.b64encode(bytes(range(256)) * 4096).decode("ascii")
    async with control(package, home, lambda _: None) as channel:
        expected = await catalog(channel)
        models = await Catalog.read(channel)
        with closing(UploadStore(home, Redactor([b"fixture-rule"]))) as uploads:
            client = Client(channel.client_info(), models, uploads)
            async with listen(ENDPOINT, login, client):
                try:
                    async with unix_connect(str(ENDPOINT), proxy=None):
                        raise RuntimeError
                except InvalidStatus as failure:
                    check(failure.response.status_code == 403)
                print("verified denial of direct controller UID", flush=True)
                async with connect() as ws:
                    await invoke(ws, "model/list", {}, refuse=True)
                    await initialize(ws)
                    for method in (
                        "command/exec",
                        "account/login/start",
                        "config/value/write",
                        "fs/remove",
                    ):
                        await invoke(ws, method, {}, refuse=True)
                    await invoke(
                        ws, "fs/readFile", {"path": str(state / "config.toml")}, refuse=True
                    )
                    check(
                        await invoke(ws, "model/list", {"modelProvider": "openai"})
                        == {"data": expected, "nextCursor": None}
                    )
                    print(
                        "verified native startup, catalog and private operation refusals",
                        flush=True,
                    )
                    await invoke(ws, "fs/createDirectory", {"path": directory, "recursive": True})
                    await invoke(ws, "fs/writeFile", {"path": path, "dataBase64": payload})
                async with connect() as ws:
                    await initialize(ws)
                    check(
                        await invoke(ws, "fs/readFile", {"path": path}) == {"dataBase64": payload}
                    )
                    check(
                        await invoke(ws, "model/list", {})
                        == {"data": expected, "nextCursor": None}
                    )
                    print("verified new connection and exact draft readback", flush=True)
            check(not ENDPOINT.exists())


def check_private(message: Message, home: Path) -> None:
    wire = encode(message)
    check(
        all(
            value not in wire
            for value in (str(home), "/run/domain-inputs/", MARKER.decode(), "/home/labalpha")
        )
    )


async def verify_stream(
    ws: ClientConnection, thread: str, turn: str, home: Path, release: threading.Event
) -> None:
    await ws.send(encode({"id": "picker", "method": "model/list", "params": {}}))
    started = completed = menu = command = answer = False
    async with asyncio.timeout(35):
        while not (completed and menu):
            event = decode(await ws.recv())
            check_private(event, home)
            if event.get("id") == "picker":
                check(not menu and bool(mapping(event["result"])["data"]))
                check(not completed and not release.is_set())
                release.set()
                menu = True
                continue
            params = mapping(event["params"])
            check(params["threadId"] == thread)
            if event["method"] == "item/completed":
                check(params["turnId"] == turn and started)
                item = mapping(params["item"])
                if item["type"] == "commandExecution":
                    check(
                        item.get("exitCode") == 0
                        and "*" * len(MARKER) in str(item["aggregatedOutput"])
                    )
                    command = True
                if item["type"] == "agentMessage":
                    check(item["text"] == EXPECTED_TEXT)
                    answer = True
            else:
                check(mapping(params["turn"])["id"] == turn)
                if event["method"] == "turn/started":
                    check(not started)
                    started = True
                else:
                    check(event["method"] == "turn/completed" and started)
                    completed = True
    check(command and answer)


async def preferences(ws: ClientConnection, models: Catalog, phase: int) -> Choice:
    records = cast(list[Message], models.page({})["data"])
    second = next(str(m["model"]) for m in records if m["model"] != models.default.model)
    choice = models.choice(model=second, effort="high")
    account = await invoke(ws, "account/read", {"refreshToken": False})
    check(account["account"] is None and type(account["requiresOpenaiAuth"]) is bool)
    await invoke(ws, "account/read", {"refreshToken": True}, refuse=True)
    check((await invoke(ws, "fs/getMetadata", {"path": "/home/client"}))["isDirectory"] is True)
    check((await invoke(ws, "fs/readDirectory", {"path": "/home/client/.codex"}))["entries"] == [])
    await invoke(ws, "fs/readFile", {"path": "/home/client/.codex/config.toml"}, refuse=True)
    requirements = await invoke(ws, "configRequirements/read", None if phase == 0 else {})
    check(mapping(requirements["requirements"])["allowedApprovalPolicies"] == ["on-request"])
    check(mapping(requirements["requirements"])["allowedApprovalsReviewers"] == ["auto_review"])
    if phase == 0:
        result = await invoke(ws, "config/read", {"includeLayers": True, "cwd": "/home/client"})
        settings = cast(list[Message], result["layers"])[1]
        version = settings["version"]
        change: Message = {
            "edits": [
                {"keyPath": "model", "value": choice.model, "mergeStrategy": "replace"},
                {
                    "keyPath": "model_reasoning_effort",
                    "value": choice.effort,
                    "mergeStrategy": "replace",
                },
            ],
            "expectedVersion": version,
            "reloadUserConfig": True,
            "filePath": mapping(settings["name"])["file"],
        }
        saved = await invoke(ws, "config/batchWrite", change)
        check(saved["version"] != version and saved["status"] == "ok")
        await invoke(ws, "config/batchWrite", change, refuse=True)
        await invoke(
            ws,
            "config/batchWrite",
            {
                "edits": [
                    {
                        "keyPath": "model",
                        "value": models.default.model,
                        "mergeStrategy": "replace",
                    },
                    {"keyPath": "model_provider", "value": "foreign", "mergeStrategy": "replace"},
                ]
            },
            refuse=True,
        )
    result = await invoke(ws, "config/read", {})
    config = mapping(result["config"])
    check(config["model"] == choice.model and config["model_reasoning_effort"] == choice.effort)
    check(config["sandbox_mode"] == "read-only")
    print("verified private model preferences", phase, flush=True)
    return choice


async def history(ws: ClientConnection, thread: str, turn: str, home: Path) -> None:
    query: Message = {"threadId": thread, "limit": 1, "sortDirection": "desc", "itemsView": "full"}
    current = await invoke(ws, "thread/turns/list", query)
    check_private(current, home)
    check([row["id"] for row in cast(list[Message], current["data"])] == [turn])
    check(bool(current["nextCursor"]))
    older = await invoke(ws, "thread/turns/list", {**query, "cursor": current["nextCursor"]})
    check_private(older, home)
    check(
        len(cast(list[Message], older["data"])) == 1
        and cast(list[Message], older["data"])[0]["id"] != turn
    )
    page = await invoke(ws, "thread/items/list", {"threadId": thread, "turnId": turn})
    check_private(page, home)
    entries = cast(list[Message], page["data"])
    check(all(row["turnId"] == turn for row in entries))
    check(any(mapping(row["item"]).get("text") == EXPECTED_TEXT for row in entries))
    print("verified paginated turns, items and redaction", flush=True)


async def controller(action: str, home: Path) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-IB",
        "-m",
        "domain_agent_server.controller",
        action,
        "--home",
        str(home),
        cwd=home,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
        env={"HOME": str(home), "LANG": "C.UTF-8", "PATH": "/usr/bin:/bin"},
    )


@asynccontextmanager
async def service(home: Path) -> AsyncGenerator[asyncio.subprocess.Process, None]:
    check(not ENDPOINT.exists())
    proc = await controller("serve", home)
    try:
        async with asyncio.timeout(15):
            while not ENDPOINT.is_socket():
                check(proc.returncode is None)
                await asyncio.sleep(0.05)
        yield proc
    finally:
        if proc.returncode is None:
            proc.terminate()
        try:
            async with asyncio.timeout(25):
                check(await proc.wait() == 0 and not ENDPOINT.exists())
        except TimeoutError:
            proc.kill()
            await proc.wait()
            raise


async def joined(package: Path, login: int, home: Path, exchange: Exchange, port: int) -> None:
    users = fixture_users(package, Path.home() / "clients")
    state = home / ".codex"
    state.mkdir(mode=0o700)
    (state / "config.toml").write_text(configuration(port))
    (home / "literals.json").write_text(json.dumps([base64.b64encode(MARKER).decode("ascii")]))
    (home / "controller.json").write_text(
        json.dumps(
            {
                "version": 2,
                "package": str(package),
                "socket": str(ENDPOINT),
                "loginUid": login,
                "clientKeys": [client_key()],
                "installation": installation(),
                "users": [
                    {
                        "identity": u.identity,
                        "name": u.name,
                        "host": u.host,
                        "port": u.port,
                        "credentials": str(u.credentials),
                        "contactBinding": u.contact_binding,
                    }
                    for u in users
                ],
            }
        )
    )
    prepare = await controller("prepare", home)
    check(await prepare.wait() == 0)
    print("verified independent controller preparation", flush=True)
    exchange.identity = users[0].identity
    exchange.uid = THREADS[0].uid
    directory = "/tmp/codex-remote-attachments/client/fixture"
    path = directory + "/draft.bin"
    payload = base64.b64encode(fixture_bytes(0)).decode("ascii")
    thread = ""
    choice: Choice | None = None
    for phase in (0, 1):
        exchange.call = f"native-{phase}"
        text = f"# Files mentioned by the user:\n## {exchange.call}.bin: {path}\n## My request:\ncheck fixture"
        async with service(home) as proc, connect() as ws:
            await initialize(ws)
            if phase == 0:
                other = await controller("prepare", home)
                check(await other.wait() != 0)
            menu = await invoke(ws, "model/list", {"includeHidden": True})
            models = Catalog(cast(list[Message], menu["data"]))
            default = await preferences(ws, models, phase)
            if phase == 0:
                await invoke(
                    ws,
                    "thread/start",
                    {"config": {"model_provider": "foreign"}},
                    refuse=True,
                )
                await invoke(ws, "fs/createDirectory", {"path": directory, "recursive": True})
                await invoke(ws, "fs/writeFile", {"path": path, "dataBase64": payload})
                opened = await invoke(
                    ws,
                    "thread/start",
                    {
                        "cwd": "/home/client",
                        "historyMode": "paginated",
                        "threadSource": "fixture",
                        "dynamicTools": [],
                        "approvalPolicy": "on-request",
                        "approvalsReviewer": "user",
                        "sandbox": "workspace-write",
                        "config": {
                            "features.concurrent_reasoning_summaries": True,
                            "features.realtime_conversation": False,
                            "sandbox_workspace_write": {
                                "network_access": True,
                                "writable_roots": ["/foreign"],
                            },
                        },
                    },
                )
                check(mapping(opened["thread"])["historyMode"] == "paginated")
                check_private(opened, home)
                thread = identifier(mapping(opened["thread"])["id"])
                check(default == Choice(str(opened["model"]), str(opened["reasoningEffort"])))
                exchange.choice = default
                print("verified native draft and dedicated thread", flush=True)
            else:
                check(choice is not None)
                opened = await invoke(
                    ws,
                    "thread/resume",
                    {
                        "threadId": thread,
                        "excludeTurns": True,
                        "initialTurnsPage": {"limit": 1, "itemsView": "full"},
                    },
                )
                check_private(opened, home)
                check(choice == Choice(str(opened["model"]), str(opened["reasoningEffort"])))
                check(mapping(opened["thread"])["turns"] == [])
                check(len(cast(list[object], mapping(opened["initialTurnsPage"])["data"])) == 1)
                await invoke(
                    ws,
                    "turn/start",
                    {
                        "threadId": thread,
                        "clientUserMessageId": "native-0",
                        "input": [{"type": "text", "text": "duplicate"}],
                    },
                    refuse=True,
                )
                exchange.choice = choice
                exchange.previous = exchange.path
                exchange.submitted = exchange.verified = False
                print("verified resumed thread and saved model", flush=True)
            for method in (
                "thread/attachment/list",
                "thread/backgroundTerminals/list",
                "thread/queue/list",
            ):
                check(
                    await invoke(ws, method, {"threadId": thread})
                    == {"data": [], "nextCursor": None}
                )
            print("verified account, home and scoped lists", phase, flush=True)
            params: Message = {
                "threadId": thread,
                "input": [{"type": "text", "text": text}],
                "clientUserMessageId": exchange.call,
                "summary": "auto",
                "turnTrigger": "fixture",
                "approvalPolicy": "on-request",
                "approvalsReviewer": "user",
                "sandboxPolicy": {
                    "type": "workspaceWrite",
                    "networkAccess": True,
                    "writableRoots": ["/foreign"],
                    "excludeSlashTmp": False,
                },
            }
            release = threading.Event()
            exchange.release = release
            ack = await invoke(ws, "turn/start", params)
            turn = identifier(mapping(ack["turn"])["id"])
            if phase == 0:
                await verify_stream(ws, thread, turn, home, release)
                check(exchange.verified and not exchange.failed)
                choice = models.default
                check(choice != default)
                await invoke(
                    ws,
                    "thread/settings/update",
                    {"threadId": thread, **choice.settings()},
                )
                print(
                    "verified native receipt, busy picker, guarded command and answer",
                    flush=True,
                )
            else:
                await ws.close()
                check(not exchange.submitted and not exchange.verified)
                proc.terminate()
                await asyncio.sleep(0.3)
                check(proc.returncode is None)
                release.set()
                async with asyncio.timeout(20):
                    check(await proc.wait() == 0)
                check(exchange.verified and not exchange.failed)
                print("verified shutdown drains accepted work", flush=True)
        with closing(Assignments(home)) as db:
            check(db.lookup(thread) == users[0].identity and db.selected_model(thread) == choice)
    async with service(home), connect() as ws:
        await initialize(ws)
        read = await invoke(ws, "thread/read", {"threadId": thread})
        check_private(read, home)
        await history(ws, thread, turn, home)
        check(exchange.verified and not exchange.failed)
        page = await invoke(
            ws,
            "thread/list",
            {
                "sourceKinds": [],
                "modelProviders": [],
                "sortKey": "updated_at",
                "sortDirection": "desc",
                "useStateDbOnly": False,
            },
        )
        check([row["id"] for row in cast(list[Message], page["data"])] == [thread])
        fork = await invoke(ws, "thread/fork", {"threadId": thread})
        check_private(fork, home)
        child = identifier(mapping(fork["thread"])["id"])
        await invoke(ws, "turn/start", {**params, "threadId": child}, refuse=True)
        print(
            "verified drain on disconnect, replay, scoped list, fork and refusal",
            flush=True,
        )
    with closing(Assignments(home)) as db:
        check(db.lookup(child) == users[1].identity and db.selected_model(child) == choice)
    with closing(Ledger(home)) as ledger:
        entries = ledger.recent(users[0].identity)
        check(
            len(entries) == 2
            and all(e.closed and e.exit_code == 0 and e.masked == len(MARKER) for e in entries)
        )
        check(not any(ledger.recent(u.identity) for u in users[1:]))
        print("verified two exact guarded commands without duplicate execution", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--disposable", required=True, action="store_true")
    parser.add_argument("--login-uid", required=True, type=int)
    parser.add_argument("--package", required=True, type=Path)
    args = parser.parse_args()
    exchange = Exchange(response_text="fixture complete " + MARKER.decode())
    try:
        check(os.getuid() != 0)
        os.umask(0o077)
        with (
            tempfile.TemporaryDirectory(dir=Path.home()) as folder,
            publication(args.login_uid).active(),
        ):
            asyncio.run(exercise(args.package, args.login_uid, Path(folder)))
        with tempfile.TemporaryDirectory(dir=Path.home()) as folder, loopback(exchange) as port:
            asyncio.run(joined(args.package, args.login_uid, Path(folder), exchange, port))
    except Exception as error:
        import traceback

        if exchange.call:
            print(
                "provider failure",
                exchange.failed,
                "submitted",
                exchange.submitted,
                "verified",
                exchange.verified,
                flush=True,
            )

        locations = [
            f.lineno
            for f in traceback.extract_tb(error.__traceback__)
            if Path(f.filename).name == "qualify_native.py"
        ]
        print("fixture stages", locations, flush=True)
        raise SystemExit("Native qualification failed") from None


if __name__ == "__main__":
    main()
