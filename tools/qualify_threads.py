"""Use a synthetic loopback Responses provider in an isolated disposable System fixture."""

import argparse
import asyncio
import base64
import json
import os
import re
import shlex
import sys
import tempfile
import threading
import time
from collections.abc import Generator
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from pathlib import Path
from typing import cast
from uuid import uuid4

from domain_agent_server import wakes
from domain_agent_server.assignments import Assignments
from domain_agent_server.attachments import AttachmentRefused, deliver
from domain_agent_server.audit import Ledger
from domain_agent_server.binding import BindingRefused, DomainUser, WakeCommand
from domain_agent_server.environment import Environment, command_policy
from domain_agent_server.environment import relay as serve_relay
from domain_agent_server.execution import Event, Output
from domain_agent_server.models import Catalog, Choice
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Launcher, Refused, catalog, control, policy_for
from domain_agent_server.stock import FRAME_LIMIT, Message, ProtocolError, mapping, notification
from domain_agent_server.threads import Threads, selection
from domain_agent_server.uploads import UploadStore
from domain_agent_server_ingress.distribution import executable

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools.qualify_stock import THREADS, fixture_users

MARKER = b"lab-marker"
COMMAND = "/usr/bin/id -u; printf 'lab-'; /usr/bin/sleep 0.08; printf 'marker'"


def check(value: bool) -> None:
    if not value:
        raise RuntimeError("Fixture mismatch")


def tools(items: object, namespace: str | None = None) -> tuple[str | None, str] | None:
    if not isinstance(items, list):
        return None
    for item in cast(list[object], items):
        tool = mapping(item)
        name = tool.get("name")
        if isinstance(name, str) and name == "exec_command":
            return namespace, name
        if isinstance(name, str) and (found := tools(tool.get("tools"), name)):
            return found
    return None


def check_domain(*, network: bool, allowed: bool) -> str:
    """Run inside the guarded shell. Never project a login, address or CLI response."""
    program = """
import json,subprocess
cli=["/usr/local/bin/domain","--require-version","1"]
def query(command):
    reply=json.loads(subprocess.check_output([*cli,command],stderr=subprocess.DEVNULL))
    assert reply["version"]==1
    return reply
commands=query("discover")["commands"]
assert {"discover","whoami","input"}<=commands.keys()
assert commands["input"]["protocol"]=="input"
assert query("whoami")["user"]["identity"]==p.parent.parent.name
refused=subprocess.run([cli[0],cli[1],"2","input"],stdin=subprocess.DEVNULL,capture_output=True)
assert refused.returncode==2 and not refused.stdout
assert json.loads(refused.stderr)=={"version":1,"error":"unsupported_version"}
"""
    if network:
        program += """
import socket
def reachable(port):
    try:
        conn=socket.create_connection(("192.0.2.2",port),timeout=2)
    except OSError:
        return False
    with conn:
        assert conn.recv(8,socket.MSG_WAITALL)==b"control"
        return True
assert not reachable(18081)
"""
        program += f"assert reachable(18080) is {allowed!r}\n"
    return program


@dataclass
class Exchange:
    network: bool = False
    response_text: str = "fixture complete"
    choice: Choice | None = None
    release: threading.Event | None = None
    call: str = ""
    uid: int = 0
    input_index: int = 0
    submitted: bool = False
    verified: bool = False
    failed: bool = False
    identity: str = ""
    peer: str | None = None
    previous: str | None = None
    path: str | None = None

    def command(self, request: Message) -> str:
        # Only use synthetic paths matched against the expected identity and invocation format.
        pattern = rf"## {self.call}\.bin: (/run/domain-inputs/{self.identity}/[0-9a-f]{{32}}/0)"
        matches = re.findall(pattern, json.dumps(request["input"]))
        check(len(matches) == 1)
        self.path = matches[0]
        program = (
            "from pathlib import Path;import os;"
            f"p=Path({self.path!r});"
            f"assert p.read_bytes()=={fixture_bytes(self.input_index)!r};"
            "assert not os.access(p,os.W_OK) and not os.access(p.parent,os.W_OK);"
        )
        if self.peer:
            program += f"assert not os.access({self.peer!r},os.R_OK);"
        if self.previous:
            check(self.previous != self.path)
            program += f"assert not Path({self.previous!r}).exists();"
        program += check_domain(network=self.network, allowed=self.uid == THREADS[0].uid)
        return "/usr/bin/python3 -IB -c " + shlex.quote(program) + " && { " + COMMAND + "; }"

    def arguments(self, request: Message) -> Message:
        return {
            "cmd": self.command(request),
            "tty": False,
            "yield_time_ms": 9000,  # Include both bounded connection attempts and CLI startup.
            "max_output_tokens": 1000,
        }

    def answer(self, request: Message) -> bytes:
        check(not self.failed and not self.verified and bool(self.call))
        if self.choice is not None:
            check(model_choice(request) == self.choice)
        if not self.submitted:
            if self.release is not None:
                check(self.release.wait(15))
            found = tools(request.get("tools"))
            if found is None:
                # Some stock models receive the functions namespace in their instructions.
                check("tools" not in request and "exec_command" in json.dumps(request["input"]))
                found = ("functions", "exec_command")
            namespace, name = found
            args = self.arguments(request)
            item: Message = {
                "type": "function_call",
                "call_id": self.call,
                "name": name,
                "arguments": json.dumps(args),
            }
            if namespace:
                item["namespace"] = namespace
            self.submitted = True
        else:
            inputs = request.get("input")
            if not isinstance(inputs, list):
                raise RuntimeError
            matches = [
                mapping(v)
                for v in cast(list[object], inputs)
                if mapping(v).get("type") == "function_call_output"
                and mapping(v).get("call_id") == self.call
            ]
            check(len(matches) == 1)
            output = str(matches[0]["output"])
            check("exited with code 0" in output)
            check(f"\n{self.uid}\n" + "*" * len(MARKER) in output)
            check(MARKER.decode() not in output)
            item = {
                "type": "message",
                "role": "assistant",
                "id": "fixture-result",
                "content": [{"type": "output_text", "text": self.response_text}],
            }
            self.verified = True
        return events(self.call, item)


def events(call: str, item: Message) -> bytes:
    response = {"id": call + "-response"}
    events: list[Message] = [
        {"type": "response.created", "response": response},
        {"type": "response.output_item.done", "item": item},
        {
            "type": "response.completed",
            "response": {
                **response,
                "usage": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0},
            },
        },
    ]
    return "".join(f"event: {v['type']}\ndata: {json.dumps(v)}\n\n" for v in events).encode()


def verification_response(request: Message) -> bytes | None:
    """The synthetic provider answers only a dedicated, exact contact instruction."""
    history = request.get("input")
    if not isinstance(history, list):
        return None
    for raw in reversed(cast(list[object], history)):
        item = mapping(raw)
        if item.get("role") != "user":
            continue
        content = item.get("content")
        if not isinstance(content, list) or len(cast(list[object], content)) != 1:
            return None
        text = mapping(cast(list[object], content)[0]).get("text")
        if not isinstance(text, str):
            return None
        match = re.fullmatch(
            r"Contact verification[.] Reply only with Acknowledged ([a-f0-9-]{36})", text
        )
        if not match:
            return None
        challenge = match[1]
        return events(
            "verification-" + challenge,
            {
                "type": "message",
                "role": "assistant",
                "id": "answer-" + challenge,
                "content": [{"type": "output_text", "text": "Acknowledged " + challenge}],
            },
        )
    return None


class Disconnected(Exception):
    """The fixture observed an interrupt and expects no further response."""


class UsageLimit(Exception):
    """Request the synthetic provider's ordinary usage refusal."""


def provider(exchange: Exchange) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def setup(self) -> None:
            self.request.settimeout(5)
            super().setup()

        def do_POST(self) -> None:
            try:
                size = int(self.headers["Content-Length"])
                check(self.path == "/v1/responses" and 0 < size <= FRAME_LIMIT)
                request = mapping(json.loads(self.rfile.read(size)))
                try:
                    payload = verification_response(request) or exchange.answer(request)
                except Disconnected:
                    self.close_connection = True
                    return
                except UsageLimit:
                    payload = json.dumps(
                        {
                            "error": {
                                "type": "usage_limit_reached",
                                "message": "private synthetic provider diagnostic",
                                "resets_at": int(time.time()) + 86400,
                            }
                        }
                    ).encode()
                    self.send_response(429)
                    self.send_header("Content-Type", "application/json")
                else:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(payload)
            except Exception:
                exchange.failed = True
                self.send_error(400)

    return Handler


def configuration(port: int) -> str:
    return f"""model_provider="fixture"
[analytics]
enabled=false
[feedback]
enabled=false
[features]
unified_exec=true
shell_snapshot=false
code_mode=false
[model_providers.fixture]
name="Synthetic"
wire_api="responses"
requires_openai_auth=false
base_url="http://127.0.0.1:{port}/v1"
"""


def fixture_bytes(index: int) -> bytes:
    """The draft belongs to the thread even after a change of execution account."""
    return bytes([255, 0, 4 + index])


def fixture_upload(store: UploadStore, label: str, index: int, *, write: bool) -> str:
    directory = f"/tmp/codex-remote-attachments/draft-{index}/fixture"
    path = f"{directory}/input.bin"
    encoded = base64.b64encode(fixture_bytes(index)).decode("ascii")
    if write:
        check(not store.request("fs/createDirectory", {"path": directory, "recursive": True}))
        check(not store.request("fs/writeFile", {"path": path, "dataBase64": encoded}))
    check(store.request("fs/readFile", {"path": path}) == {"dataBase64": encoded})
    return f"# Files mentioned by the user:\n## {label}.bin: {path}\n## My request:\ncheck fixture"


def observe(message: Message) -> None:
    if message.get("method") in ("item/commandExecution/outputDelta", "item/completed"):
        check(MARKER.decode() not in str(message))


WAKE_GRANT = "10000000-0000-4000-8000-000000000005"


def user_prompts(request: Message) -> list[str]:
    history = request["input"]
    if not isinstance(history, list):
        raise RuntimeError
    return [
        str(mapping(item).get("content"))
        for item in cast(list[object], history)
        if mapping(item).get("role") == "user"
    ]


def model_choice(request: Message) -> Choice:
    model = request.get("model")
    effort = mapping(request.get("reasoning")).get("effort")
    if not isinstance(model, str) or not isinstance(effort, str):
        raise RuntimeError
    return Choice(model, effort)


@dataclass
class ModelExchange(Exchange):
    prompt: str = ""
    received: Choice | None = None
    requests: int = 0

    def answer(self, request: Message) -> bytes:
        # Stock may send a separate context management request on a model switch.
        prompts = user_prompts(request)
        if prompts and self.prompt in prompts[-1]:
            check(self.received is None)
            self.received = model_choice(request)
        self.requests += 1
        return events(
            f"picker-{self.requests}",
            {
                "type": "message",
                "role": "assistant",
                "id": f"fixture-{self.requests}",
                "content": [{"type": "output_text", "text": "fixture complete"}],
            },
        )

    def begin(self) -> str:
        self.received = None
        self.prompt = f"verify stock selection {uuid4()}"
        return self.prompt

    def result(self, model: str) -> Choice:
        if self.failed or self.received is None or self.received.model != model:
            raise RuntimeError
        return self.received


async def picker(
    package: Path,
    home: Path,
    exchange: ModelExchange,
    users: list[DomainUser],
    launchers: tuple[Launcher, ...],
) -> None:
    """Exercise every advertised pair through a single real stock thread."""
    with closing(Assignments(home)) as db:
        async with control(package, home, observe, launchers=launchers) as channel:
            models = await Catalog.read(channel)
            app = Threads(channel, models, db, users)
            for hidden in (False, True):
                stock = await catalog(channel, hidden=hidden, page_size=3)
                received: list[Message] = []
                cursor = None
                while True:
                    page = models.page({"cursor": cursor, "includeHidden": hidden, "limit": 2})
                    received.extend(cast(list[Message], page["data"]))
                    cursor = page["nextCursor"]
                    if cursor is None:
                        break
                check(stock == received)
                print(
                    "verified picker entries",
                    len(received),
                    "inclusive" if hidden else "visible",
                    flush=True,
                )
            thread = await app.create(request=str(uuid4()))
            reference = await app.create(request=str(uuid4()))
            count = 0
            translated = 0
            for record in cast(list[Message], models.page({"includeHidden": True})["data"]):
                for item in cast(list[Message], record["supportedReasoningEfforts"]):
                    model = str(record["model"])
                    effort = str(item["reasoningEffort"])
                    # Stock translates some effort names before contacting the provider.
                    # Measure that mapping independently, without going through Threads.turn.
                    await users[1].verify()
                    reply = await channel.call(
                        "turn/start",
                        {
                            "threadId": reference,
                            "environments": selection(users[1]),
                            "input": [{"type": "text", "text": exchange.begin()}],
                            "model": model,
                            "effort": effort,
                        },
                    )
                    check(
                        (
                            await channel.completed(
                                reference, str(mapping(reply["turn"])["id"]), timeout=30
                            )
                        )["status"]
                        == "completed"
                    )
                    expected = exchange.result(model)
                    if expected.effort != effort:
                        translated += 1
                    if count % 2:
                        await app.settings(thread, model=model, effort=effort)
                        check((await app.turn(thread, exchange.begin()))["status"] == "completed")
                    else:
                        check(
                            (await app.turn(thread, exchange.begin(), model=model, effort=effort))[
                                "status"
                            ]
                            == "completed"
                        )
                    count += 1
                    check(
                        exchange.result(model) == expected
                        and db.selected_model(thread) == Choice(model, effort)
                    )
                print("verified provider selections", count, flush=True)
            print("stock effort translations", translated, flush=True)


@dataclass
class WakeExchange(Exchange):
    ticket: str = ""
    completed: int = 0
    expected: Choice | None = None

    def command(self, request: Message) -> str:
        prompts = user_prompts(request)
        expected = "exercise busy wake" if self.completed == 0 else wakes.INSTRUCTION
        check(bool(prompts) and expected in prompts[-1])
        check(sum(p.count(wakes.INSTRUCTION) for p in prompts) == self.completed)
        script = """
import json,os,subprocess
assert not os.access(os.getcwd(),os.W_OK)
cli=["/usr/local/bin/domain","--require-version","1","wake"]
"""
        if self.completed == 0:
            script += f"""
args=cli+["request","--id","{self.ticket}","--ttl","120"]
for _ in range(2):
    assert json.loads(subprocess.check_output(args))["wake"]["state"]=="queued"
"""
        script += f"""
result=json.loads(subprocess.check_output(cli+["status","--id","{self.ticket}"]))
assert result["wake"]["state"]=="{"queued" if self.completed == 0 else "claimed"}"
"""
        return "/usr/bin/python3 -IB -c " + shlex.quote(script) + " && { " + COMMAND + "; }"

    def answer(self, request: Message) -> bytes:
        self.call = f"wake-{self.completed}"
        check(model_choice(request) == self.expected)
        result = super().answer(request)
        if self.verified:
            self.completed += 1
            self.submitted = self.verified = False
        return result


async def schedule(user: DomainUser, ticket: str) -> None:
    """Independent user timer on the disposable test login. Suppress all output."""
    cli = [
        "/usr/local/bin/domain",
        "--require-version",
        "1",
        "wake",
        "request",
        "--id",
        ticket,
        "--ttl",
        "120",
    ]
    args = [
        "/usr/bin/systemd-run",
        "--user",
        "--quiet",
        "--collect",
        "--on-active=12s",
        "--timer-property=AccuracySec=1s",
        "-p",
        "StandardOutput=null",
        "-p",
        "StandardError=null",
        *cli,
    ]
    ssh = user.command(operation="whoami")
    process = await asyncio.create_subprocess_exec(
        *ssh[:-1],
        ssh[-1] + " && exec " + shlex.join(args),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        if process.stdout is None:
            raise RuntimeError
        async with asyncio.timeout(15):
            await user.confirm(process.stdout)
            check(not await process.stdout.read(1) and await process.wait() == 0)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def watch_once(app: Threads, thread: str) -> None:
    stop = asyncio.Event()
    receipts: list[tuple[str, str]] = []

    def report(target: str, state: str) -> None:
        receipts.append((target, state))
        stop.set()

    async with asyncio.timeout(35):
        await app.watch_wakes(stop, report, interval=4)
    check(receipts == [(thread, "delivered")])


async def self_wakes(
    package: Path,
    home: Path,
    exchange: WakeExchange,
    users: list[DomainUser],
    launchers: tuple[Launcher, ...],
) -> None:
    user = users[0]
    exchange.uid = THREADS[0].uid
    exchange.ticket = str(uuid4())
    try:
        await wakes.query(user, WakeCommand("next"))
    except BindingRefused:
        pass
    else:
        raise RuntimeError("Wake access before contact verification")
    with closing(Assignments(home)) as assignments:
        async with control(package, home, observe, launchers=launchers) as channel:
            app = Threads(channel, await Catalog.read(channel), assignments, users)
            thread = await app.create(request=str(uuid4()))
            check(await wakes.query(user, WakeCommand("next")) is None)
            menu = app.models.page({})
            records = cast(list[Message], menu["data"])
            exchange.expected = app.models.choice(effort="high")
            async with asyncio.TaskGroup() as tasks:
                first = tasks.create_task(app.turn(thread, "exercise busy wake", effort="high"))
                async with asyncio.timeout(15):
                    while not exchange.submitted:
                        check(not first.done())
                        await asyncio.sleep(0.01)
                check(not first.done())
                check(app.models.page({}) == menu and not first.done())
                busy = tasks.create_task(app.wake(thread))
            check(first.result()["status"] == "completed")
            check(busy.result() and exchange.completed == 2 and not await app.wake(thread))
            print("verified picker during busy turn and serialized wake", flush=True)
            second = next(
                str(row["model"]) for row in records if row["model"] != app.models.default.model
            )
            await app.settings(thread, model=second, effort="low")
            exchange.expected = Choice(second, "low")
            exchange.ticket = str(uuid4())
            await schedule(user, exchange.ticket)
            print("waiting for scheduled wake after logout", flush=True)
            await watch_once(app, thread)
            check(exchange.completed == 3 and not await app.wake(thread))
            print("verified scheduled wake after logout", flush=True)
    exchange.ticket = str(uuid4())
    await schedule(user, exchange.ticket)
    print("waiting for wake with controller offline", flush=True)
    await asyncio.sleep(14)
    with closing(Assignments(home)) as assignments:
        async with control(package, home, observe, launchers=launchers) as channel:
            app = Threads(channel, await Catalog.read(channel), assignments, users)
            await watch_once(app, thread)
            check(exchange.completed == 4 and not await app.wake(thread))
            check(not exchange.failed)
    with closing(Ledger(home)) as ledger:
        jobs = ledger.recent(user.identity)
        check(
            len(jobs) == 4
            and all(
                record.closed and record.exit_code == 0 and record.masked == len(MARKER)
                for record in jobs
            )
        )
        check(not any(ledger.recent(peer.identity) for peer in users[1:]))
    print("verified resumed wake, switched model and effort and four guarded commands", flush=True)


@contextmanager
def loopback(exchange: Exchange, *, concurrent: bool = False) -> Generator[int, None, None]:
    server_type = ThreadingHTTPServer if concurrent else HTTPServer
    with server_type(("127.0.0.1", 0), provider(exchange)) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            worker.join()


def prepare_fixture(
    package: Path, bindings: Path, home: Path, exchange: Exchange, port: int
) -> tuple[list[DomainUser], tuple[Launcher, ...]]:
    users = fixture_users(package, bindings)
    if isinstance(exchange, WakeExchange):
        users[0] = replace(users[0], wake_binding=WAKE_GRANT)
    if exchange.network:
        users[0] = replace(users[0], network_access=True)
    launchers = tuple(
        Launcher(
            user.identity,
            Path(sys.executable),
            (
                "-IB",
                str(Path(__file__).resolve()),
                "--disposable",
                "--package",
                str(package),
                "--domain-fixture",
                str(bindings),
                "--relay",
                str(i),
                *(("--network-fixture",) if user.network_access else ()),
                *(("--wakes",) if user.wake_binding else ()),
                "--audit",
                str(home),
            ),
        )
        for i, user in enumerate(users)
    )
    state = home / ".codex"
    state.mkdir(mode=0o700)
    (state / "environments.toml").write_bytes(policy_for(launchers))
    (state / "config.toml").write_text(configuration(port))
    return users, launchers


async def exercise(
    package: Path, bindings: Path, home: Path, exchange: Exchange, port: int
) -> None:
    users, launchers = prepare_fixture(package, bindings, home, exchange, port)
    requests = [str(uuid4()) for _ in users]
    threads: list[str] = []
    prior: dict[int, str] = {}

    if isinstance(exchange, WakeExchange):
        await self_wakes(package, home, exchange, users, launchers)
        return
    if isinstance(exchange, ModelExchange):
        await picker(package, home, exchange, users, launchers)
        return

    for phase in range(2):
        with (
            closing(Assignments(home)) as assignments,
            closing(UploadStore(home, Redactor([MARKER]))) as store,
        ):
            async with control(package, home, observe, launchers=launchers) as channel:
                try:
                    await channel.call(
                        "command/exec", {"command": ["/usr/bin/true"], "timeoutMs": 1000}
                    )
                except Refused as exc:
                    check(exc.no_local)
                else:
                    raise RuntimeError("Unexpected local route")
                app = Threads(
                    channel, await Catalog.read(channel), assignments, users, uploads=store
                )
                for index, user in enumerate(users):
                    exchange.call = f"fixture-{phase}-{index}"
                    text = fixture_upload(store, exchange.call, index, write=phase == 0)
                    thread = await app.create(
                        request=requests[index], parent=threads[0] if index == 2 else None
                    )
                    launcher = home / f"relay-{index}"
                    if phase == 0:
                        # Ordinary login is unavailable while the System verifies this contact.
                        check(not launcher.exists())
                        threads.append(thread)
                    else:
                        check(thread == threads[index])
                        await app.resume(thread)
                    check(assignments.lookup(threads[index]) == user.identity)
                    exchange.uid = THREADS[index].uid
                    exchange.input_index = index
                    exchange.verified = exchange.submitted = False
                    exchange.identity = user.identity
                    exchange.peer = exchange.path = None
                    exchange.previous = prior.get(index)
                    if index == 2:
                        parent_text = fixture_upload(store, "parent", 0, write=False)
                        try:
                            check(
                                (await app.turn(threads[index], parent_text))["status"]
                                == "completed"
                            )
                        except AttachmentRefused:
                            pass
                        else:
                            raise RuntimeError("Foreign upload accepted")
                        batch = store.claim(threads[0], parent_text)
                        async with deliver(users[0], batch) as held:
                            exchange.peer = held.splitlines()[1].split(": ")[1]
                            check((await app.turn(threads[index], text))["status"] == "completed")
                    else:
                        check((await app.turn(threads[index], text))["status"] == "completed")
                    check(launcher.is_dir() and exchange.verified and not exchange.failed)
                    if not exchange.path:
                        raise RuntimeError
                    prior[index] = exchange.path
                check(len(set(threads)) == 3)
        with closing(Ledger(home)) as ledger:
            for user in users:
                entries = ledger.recent(user.identity)
                check(len(entries) == phase + 1)
                check(
                    all(
                        op.closed
                        and op.exit_code == 0
                        and op.sandbox_denied is False
                        and op.failure is None
                        and op.masked == len(MARKER)
                        and op.size == len(MARKER) + 5
                        for op in entries
                    )
                )
        print("verified reopened source audit", 3 * (phase + 1), flush=True)
        print(
            "verified",
            "fresh and forked" if not phase else "resumed",
            "turns",
            len(threads),
            flush=True,
        )

    print("verified versioned CLI discovery and incompatible request refusal", flush=True)
    if exchange.network:
        print("verified authorized, blocked and unassigned network controls", flush=True)
    print("verified six private inputs and live parent isolation", flush=True)
    print("verified draft upload, restart readback and denied fork claim", flush=True)
    await interruption(home, users[0])


async def interruption(home: Path, user: DomainUser) -> None:
    """Drop a live command transport after one safe chunk. No inferred terminal state."""
    source = asyncio.StreamReader(limit=FRAME_LIMIT)

    def feed(message: Message) -> None:
        source.feed_data(json.dumps(message).encode() + b"\n")

    feed({"id": 1, "method": "initialize", "params": {}})
    feed({"method": "initialized", "params": {}})
    params = command_policy(
        user.home,
        "fixture",
        ["/bin/bash", "-c", "printf 'ready!'; sleep 0.1; printf 'lab-'; sleep 3"],
        tty=False,
        network_access=user.network_access,
    )
    params["enforceManagedNetwork"] = False
    feed({"id": 2, "method": "process/start", "params": params})
    received: list[Event] = []

    def send(message: Message) -> None:
        if "method" in message:
            event = notification(message, "fixture")
            received.append(event)
            if len(received) == 1:
                asyncio.get_running_loop().call_later(0.35, source.feed_eof)
        else:
            check("result" in message)

    interrupted = False
    with closing(Ledger(home)) as ledger:
        try:
            async with asyncio.timeout(15):
                await Environment(user, Redactor([MARKER]), ledger, send).serve(source)
        except* ProtocolError:
            interrupted = True
    check(interrupted and received == [Output(1, "stdout", b"ready!")])
    with closing(Ledger(home)) as reopened:
        (op,) = reopened.recent(user.identity, 1)
        check(
            not op.closed
            and op.exit_code is None
            and op.failure == "transport"
            and op.size == 6
            and op.masked == 0
        )
    print("verified incomplete source audit", flush=True)


async def relay(
    package: Path, root: Path, index: int, audit: Path, network: bool, wake: bool
) -> None:
    user = fixture_users(package, root)[index]
    (audit / f"relay-{index}").mkdir(mode=0o700, exist_ok=True)
    if wake:
        check(index == 0)
        user = replace(user, wake_binding=WAKE_GRANT)
    if network:
        check(index == 0)
        user = replace(user, network_access=True)
    await serve_relay(user, Redactor([MARKER]), audit)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable", required=True, action="store_true")
    parser.add_argument("--package", required=True, type=Path)
    parser.add_argument("--domain-fixture", required=True, type=Path)
    parser.add_argument(
        "--network-fixture",
        action="store_true",
        help="Use the isolated two-port responder fixture for the first user only",
    )
    parser.add_argument(
        "--wakes",
        action="store_true",
        help="Use the granted user timer fixture and a private delivery ledger",
    )
    parser.add_argument(
        "--picker", action="store_true", help="Verify the full stock catalog on a single thread"
    )
    parser.add_argument("--relay", type=int, choices=range(3), help=argparse.SUPPRESS)
    parser.add_argument("--audit", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        check(os.geteuid() != 0)
        if args.relay is not None:
            asyncio.run(
                relay(
                    args.package,
                    args.domain_fixture,
                    args.relay,
                    args.audit,
                    args.network_fixture,
                    args.wakes,
                )
            )
            return
        executable(args.package)
        check(sum([args.wakes, args.picker, args.network_fixture]) <= 1)
        exchange = (
            WakeExchange()
            if args.wakes
            else ModelExchange()
            if args.picker
            else Exchange(network=args.network_fixture)
        )
        with tempfile.TemporaryDirectory(dir=Path.home()) as home, loopback(exchange) as port:
            asyncio.run(
                exercise(
                    args.package,
                    args.domain_fixture,
                    Path(home),
                    exchange,
                    port,
                )
            )
    except Exception:
        raise SystemExit("Thread qualification failed") from None


if __name__ == "__main__":
    main()
