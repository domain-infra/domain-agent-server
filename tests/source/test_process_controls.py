"""Exercise guarded interactive calls and exchange deadlines with synthetic stock frames."""

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, closing
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest

from domain_agent_server import process_controls, stock
from domain_agent_server.audit import Ledger
from domain_agent_server.binding import CommandService, DomainUser
from domain_agent_server.environment import Environment, Starts, admit, command_policy
from domain_agent_server.execution import Incomplete
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import Message, frame, mapping
from domain_agent_server_ingress.distribution import VERSION

IDENTITY = "b0000000-0000-4000-8000-000000000001"
HOME = Path("/home") / IDENTITY
HANDLE: Message = {"processId": "owned"}
WRITE: Message = {**HANDLE, "writeId": "one", "chunk": "eAo="}
LAUNCH: Message = {
    **command_policy(HOME, "owned", ["/bin/sh", "-c", "read x"], tty=True),
    "enforceManagedNetwork": False,
}


def test_exact_replay_protection_outlasts_a_long_run():
    with closing(Starts()) as starts:
        for i in range(20_000):
            assert starts.claim(f"process-{i}")
        for i in (0, 1, 4095, 4096, 19999):
            assert not starts.claim(f"process-{i}")
        assert not starts.claim("\ud800")
        assert starts.claim("fresh")


def test_pipe_input_keeps_the_same_managed_policy():
    pipe = admit(HOME, LAUNCH | {"tty": False, "pipeStdin": True})
    assert pipe["pipeStdin"] is True and not pipe["tty"]
    assert pipe["sandbox"] == admit(HOME, LAUNCH)["sandbox"]


@pytest.mark.parametrize(
    ("method", "params"),
    [
        ("write", WRITE | {"chunk": "YQ= "}),
        ("write", WRITE | {"chunk": "YR=="}),
        ("write", WRITE | {"writeId": True}),
        ("write", WRITE | {"extra": 0}),
        ("signal", HANDLE | {"signal": "other"}),
        ("terminate", HANDLE | {"pid": 2}),
        ("other", HANDLE),
    ],
)
def test_control_requests_are_exact(method: str, params: Message):
    assert not process_controls.valid_control("process/" + method, params)


class Channel:
    def __init__(self) -> None:
        self.request = asyncio.StreamReader()
        self.response = asyncio.StreamReader()
        self.delivered = asyncio.Queue[Message]()
        self.submitted = asyncio.Queue[Message]()
        self.enabled = True
        self.finished = asyncio.Event()

    def send(self, identifier: int, method: str, params: Message) -> None:
        self.request.feed_data(
            json.dumps({"id": identifier, "method": method, "params": params}).encode() + b"\n"
        )

    def event(self, method: str, seq: int, **params: object) -> None:
        self.feed({"method": "process/" + method, "params": {**HANDLE, "seq": seq, **params}})

    def feed(self, data: Message) -> None:
        self.response.feed_data(json.dumps(data).encode() + b"\n")

    def write(self, line: bytes) -> None:
        request = frame(line)
        identifier = request.get("id")
        match request["method"]:
            case "initialize":
                self.feed(
                    {
                        "id": identifier,
                        "result": {
                            "environmentInfo": {
                                "cwd": HOME.as_uri(),
                                "userHomeDir": HOME.as_uri(),
                                "platformOs": "linux",
                                "executorVersion": VERSION,
                            }
                        },
                    }
                )
            case "initialized":
                pass
            case "process/start":
                self.feed({"id": identifier, "result": {**HANDLE, "sandboxType": "linuxSeccomp"}})
            case _:
                self.submitted.put_nowait(request)

    async def drain(self) -> None:
        pass

    def close(self) -> None:
        pass

    @asynccontextmanager
    async def connect(
        self, *, operation: CommandService | str = "executor"
    ) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
        assert operation == "executor" or isinstance(operation, CommandService)
        yield self.response, cast(asyncio.StreamWriter, self)
        if self.response.at_eof() or not self.enabled:
            self.finished.set()

    async def run(self, ledger: Ledger) -> None:
        user = SimpleNamespace(
            identity=IDENTITY,
            home=HOME,
            connect=self.connect,
            network_access=False,
            wake_queue=None,
        )
        relay = Environment(
            cast(DomainUser, user),
            Redactor([b"abc"]),
            ledger,
            self.delivered.put_nowait,
            authorized=lambda: self.enabled,
        )
        await relay.serve(self.request)

    async def start(self) -> None:
        self.send(1, "initialize", {})
        self.request.feed_data(b'{"method":"initialized"}\n')
        self.send(2, "process/start", LAUNCH)
        assert "result" in await self.delivered.get()
        assert (await self.delivered.get())["result"] == {**HANDLE, "sandboxType": "linuxSeccomp"}


def test_read_write_interrupt_exit_and_final_poll_share_one_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    tmp_path.chmod(0o700)
    # Stand in for the former minute. A silent, established process must remain usable.
    monkeypatch.setattr(stock, "EXCHANGE_SECONDS", 0.05)

    async def exercise(ledger: Ledger):
        channel = Channel()
        async with asyncio.timeout(3), asyncio.TaskGroup() as jobs:
            jobs.create_task(channel.run(ledger))
            await channel.start()
            await asyncio.sleep(0.10)
            channel.event("output", 1, stream="pty", chunk="YWI=")
            channel.send(3, "process/write", WRITE | {"processId": "other"})
            assert "error" in await channel.delivered.get()
            channel.send(4, "process/write", WRITE)
            write = await channel.submitted.get()
            assert write["params"] == WRITE
            channel.send(5, "process/read", HANDLE)
            assert mapping((await channel.delivered.get())["result"])["chunks"] == []
            channel.event("output", 2, stream="pty", chunk="Yw==")
            for chunk in ("Kio=", "Kg=="):
                assert mapping((await channel.delivered.get())["params"])["chunk"] == chunk
            channel.feed({"id": write["id"], "result": {"status": "accepted"}})
            assert await channel.delivered.get() == {"id": 4, "result": {"status": "accepted"}}
            channel.send(6, "process/signal", HANDLE | {"signal": "interrupt"})
            interrupt = await channel.submitted.get()
            assert interrupt["method"] == "process/signal"
            channel.enabled = False
            channel.send(7, "process/write", WRITE | {"writeId": "two"})
            assert "error" in await channel.delivered.get()
            channel.send(8, "process/terminate", HANDLE)
            stop = await channel.submitted.get()
            assert stop["method"] == "process/terminate"
            channel.event("exited", 3, exitCode=130, sandboxDenied=False)
            channel.event("closed", 4)
            channel.feed({"id": stop["id"], "result": {"running": True}})
            channel.feed({"id": interrupt["id"], "result": {}})
            assert (await channel.delivered.get())["method"] == "process/exited"
            assert (await channel.delivered.get()) == {"id": 8, "result": {"running": True}}
            assert (await channel.delivered.get()) == {"id": 6, "result": {}}
            poll = await channel.submitted.get()
            assert poll["method"] == "process/read"
            channel.feed(
                {
                    "id": poll["id"],
                    "result": {
                        "exited": True,
                        "exitCode": 130,
                        "closed": True,
                        "failure": None,
                        "sandboxDenied": False,
                        "chunks": [],
                        "nextSeq": 5,
                    },
                }
            )
            assert (await channel.delivered.get())["method"] == "process/closed"
            await channel.finished.wait()
            channel.enabled = True
            channel.send(9, "process/start", LAUNCH)
            assert "error" in await channel.delivered.get()
            channel.send(10, "process/read", HANDLE)
            replay = mapping((await channel.delivered.get())["result"])
            assert replay["closed"] and replay["chunks"] == [
                {"seq": 1, "stream": "pty", "chunk": "Kio="},
                {"seq": 2, "stream": "pty", "chunk": "Kg=="},
            ]
            channel.request.feed_eof()
        [receipt] = ledger.recent(IDENTITY)
        assert receipt.closed and receipt.exit_code == 130 and receipt.failure is None

    with closing(Ledger(tmp_path)) as ledger:
        asyncio.run(exercise(ledger))


@pytest.mark.parametrize("failure", ["reply", "loss", "timeout"])
def test_an_unconfirmed_write_never_retries_or_publishes_pending_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(process_controls, "EXCHANGE_SECONDS", 0.08)

    async def exercise(ledger: Ledger):
        channel = Channel()
        async with asyncio.timeout(3):
            with pytest.raises(ExceptionGroup) as stopped:
                async with asyncio.TaskGroup() as jobs:
                    jobs.create_task(channel.run(ledger))
                    await channel.start()
                    channel.event("output", 1, stream="pty", chunk="YWI=")
                    channel.send(4, "process/write", WRITE)
                    write = await channel.submitted.get()
                    if failure == "reply":
                        channel.feed(
                            {
                                "id": write["id"],
                                "result": {"status": "accepted", "extra": "forbidden"},
                            }
                        )
                    elif failure == "loss":
                        channel.response.feed_eof()
            assert stopped.value.subgroup(Incomplete)
        assert channel.delivered.empty() and channel.submitted.empty()
        [receipt] = ledger.recent(IDENTITY)
        assert (
            receipt.failure
            == {"reply": "protocol", "loss": "transport", "timeout": "deadline"}[failure]
        )

    with closing(Ledger(tmp_path)) as ledger:
        asyncio.run(exercise(ledger))
