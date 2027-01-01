"""Observe a quota failure, peer progress and replay using stock in an offline VM."""

import argparse
import asyncio
import json
import os
import sys
import threading
import time
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast
from uuid import uuid4

from domain_agent_server import review, wakes
from domain_agent_server.allowance import Sample
from domain_agent_server.assignments import Assignments, identifier
from domain_agent_server.binding import BindingRefused
from domain_agent_server.conversations import Projection
from domain_agent_server.models import Catalog
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Channel, control, policy_for
from domain_agent_server.stock import Message, mapping
from domain_agent_server.turns import Intent

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.qualify_threads import (
    Disconnected,
    ModelExchange,
    UsageLimit,
    check,
    configuration,
    loopback,
    user_prompts,
)
from tools.synthetic import seed


def synthetic_sample(intent: Intent, *, available: bool) -> Sample:
    # These guests have no real account. Supply controlled evidence to the
    # reservation, never a credential or provider login to the stock server.
    now = int(time.time())
    return Sample(intent.thread, intent.choice, bytes(32), now, now + 10, available)


async def follow_up(channel: Channel, store: Assignments, thread: str) -> None:
    failed = store.turns.latest(thread)
    if failed is None:
        raise RuntimeError
    due = failed.eligible_at()
    if due is None:
        raise RuntimeError
    check(due <= int(time.time()) + 1)
    await asyncio.sleep(max(0, due - time.time()))
    choice = failed.intent.choice
    restored = await channel.call(
        "thread/resume",
        {"threadId": thread, "sandbox": "read-only", **choice.startup(), **review.settings()},
    )
    review.verify(restored)
    check(mapping(restored["thread"])["id"] == thread)
    await channel.require_no_mcp(thread)
    page = await channel.call(
        "thread/turns/list",
        {"threadId": thread, "itemsView": "full", "sortDirection": "desc", "limit": 1},
    )
    try:
        store.reserve_continuation(failed, page, synthetic_sample(failed.intent, available=False))
    except BindingRefused:
        pass
    else:
        raise RuntimeError
    ready = synthetic_sample(failed.intent, available=True)
    intent = store.reserve_continuation(failed, page, ready)
    started = await channel.call(
        "turn/start",
        {
            "threadId": thread,
            "environments": [],
            "clientUserMessageId": intent.operation,
            "input": [{"type": "text", "text": wakes.INSTRUCTION}],
            **choice.settings(),
            **review.settings(),
        },
    )
    stock = identifier(mapping(started["turn"])["id"])
    check(stock != failed.stock)
    store.accept_turn(intent, stock)
    done = await channel.completed(thread, stock, timeout=20)
    check(done["status"] == "completed")
    store.finish_turn(intent, done)
    receipt = store.turns.latest(thread)
    check(
        receipt is not None
        and receipt.predecessor == failed.stock
        and receipt.intent.choice == choice
    )
    try:
        store.reserve_continuation(failed, page, ready)
    except BindingRefused:
        return
    raise RuntimeError


class QuotaExchange(ModelExchange):
    def __init__(self):
        super().__init__(prompt="synthetic peer")
        self.refusals = 0
        self.blocked = threading.Event()
        self.resume = threading.Event()
        self.overlap = threading.Event()

    def answer(self, request: Message) -> bytes:
        prompts = user_prompts(request)
        if prompts and "synthetic depleted" in prompts[-1]:
            self.refusals += 1
            raise UsageLimit
        if prompts and "synthetic stalled" in prompts[-1]:
            self.blocked.set()
            check(self.resume.wait(15))
        if prompts and "synthetic concurrent" in prompts[-1]:
            check(self.blocked.is_set() and not self.resume.is_set())
            self.overlap.set()
        return super().answer(request)


async def submit(
    channel: Channel, prompt: str, *, lose_reply: Path | None = None
) -> tuple[str, Message]:
    reply = await channel.call(
        "thread/start", {"sandbox": "read-only", "environments": [], **review.settings()}
    )
    review.verify(reply)
    thread = identifier(mapping(reply["thread"])["id"])
    settings: Message = {}
    if lose_reply is not None:
        # Deliberately leave only the pre-dispatch intent in the durable store.
        choice = (await Catalog.read(channel)).default
        request, identity = str(uuid4()), str(uuid4())
        with closing(Assignments(lose_reply)) as store:
            store.submit(request, identity, None)
            seed(store, request, identity, thread, choice)
            intent = Intent(thread, identity, choice, "interactive")
            check(store.reserve_turn(intent, message_id="synthetic-client"))
            store.turns.monitor(intent, synthetic_sample(intent, available=False))
            settings = {**choice.settings(), "clientUserMessageId": intent.operation}
    started = await channel.call(
        "turn/start",
        {
            **settings,
            "threadId": thread,
            "environments": [],
            "input": [{"type": "text", "text": prompt}],
            **review.settings(),
        },
    )
    turn = identifier(mapping(started["turn"])["id"])
    return thread, await channel.completed(thread, turn, timeout=20)


class DeadlineExchange(ModelExchange):
    """Exercise the real stream parser without using an account or waiting for a clock."""

    def answer(self, request: Message) -> bytes:
        # Stock can prepend context with the same role as the user's request.
        prompts = user_prompts(request)
        if prompts and wakes.INSTRUCTION in prompts[-1]:
            return super().answer(request)
        if prompts and "synthetic cutoff" in prompts[-1]:
            reason = "reasoning_deadline_exceeded"
        elif prompts and "synthetic output limit" in prompts[-1]:
            reason = "max_output_tokens"
        else:
            raise RuntimeError
        self.requests += 1
        response: Message = {
            "id": "resp_" + str(uuid4()),
            "object": "response",
            "status": "in_progress",
            "output": [],
        }
        events: list[Message] = [
            {"type": "response.created", "sequence_number": 0, "response": response},
            {
                "type": "response.incomplete",
                "sequence_number": 1,
                "response": {
                    **response,
                    "status": "incomplete",
                    "incomplete_details": {"reason": reason},
                },
            },
        ]
        return "".join(f"event: {v['type']}\ndata: {json.dumps(v)}\n\n" for v in events).encode()


def configure(home: Path, port: int) -> None:
    state = home / ".codex"
    state.mkdir(mode=0o700)
    (state / "environments.toml").write_bytes(policy_for())
    (state / "config.toml").write_text(
        configuration(port) + "request_max_retries=0\nstream_max_retries=0\n"
    )


async def monitored_start(channel: Channel, store: Assignments, prompt: str) -> tuple[Intent, str]:
    choice = (await Catalog.read(channel)).default
    opened = await channel.call(
        "thread/start",
        {"sandbox": "read-only", "environments": [], **review.settings()},
    )
    review.verify(opened)
    thread = identifier(mapping(opened["thread"])["id"])
    request, identity = str(uuid4()), str(uuid4())
    store.submit(request, identity, None)
    seed(store, request, identity, thread, choice)
    intent = Intent(thread, identity, choice, "interactive")
    check(store.reserve_turn(intent))
    store.turns.monitor(intent, synthetic_sample(intent, available=True))
    result = await channel.call(
        "turn/start",
        {
            "threadId": thread,
            "environments": [],
            "clientUserMessageId": intent.operation,
            "input": [{"type": "text", "text": prompt}],
            **choice.settings(),
            **review.settings(),
        },
    )
    stock = identifier(mapping(result["turn"])["id"])
    store.accept_turn(intent, stock)
    return intent, stock


class ReplacementExchange(ModelExchange):
    """Hold only the initial request until stock confirms the interrupt."""

    def __init__(self):
        super().__init__(prompt=wakes.INSTRUCTION)
        self.blocked = threading.Event()
        self.interrupted = threading.Event()

    def answer(self, request: Message) -> bytes:
        prompts = user_prompts(request)
        if prompts and "synthetic maintenance" in prompts[-1]:
            check(not self.blocked.is_set())
            self.blocked.set()
            check(self.interrupted.wait(15))
            raise Disconnected
        return super().answer(request)


async def exercise_replacement(package: Path) -> None:
    exchange = ReplacementExchange()
    with TemporaryDirectory(dir="/dev/shm") as root, loopback(exchange) as port:
        home = Path(root)
        configure(home, port)
        async with control(package, home, lambda _: None) as channel:
            with closing(Assignments(home)) as store:
                try:
                    intent, stock = await monitored_start(channel, store, "synthetic maintenance")
                    thread = intent.thread
                    check(await asyncio.to_thread(exchange.blocked.wait, 5))
                    check(store.turns.request_replacement(intent, stock))
                    reply = await channel.call(
                        "turn/interrupt", {"threadId": thread, "turnId": stock}
                    )
                    check(reply == {})
                    store.turns.acknowledge_replacement(intent, stock)
                    ended = await channel.completed(thread, stock, timeout=10)
                    check(ended["status"] == "interrupted")
                    store.finish_turn(intent, ended)
                    print("stock-maintenance-interrupted", flush=True)
                finally:
                    exchange.interrupted.set()
        async with control(package, home, lambda _: None) as channel:
            with closing(Assignments(home)) as store:
                await follow_up(channel, store, thread)
        check(
            exchange.requests == 1 and exchange.received == intent.choice and not exchange.failed
        )
        print("stock-maintenance-continuation-verified", flush=True)


async def exercise_deadline(package: Path, home: Path) -> None:
    """Use an empty disposable controller home with a preinstalled managed observer."""
    check(home.resolve(strict=True) == home and not any(home.iterdir()))
    exchange = DeadlineExchange()
    with loopback(exchange) as port:
        configure(home, port)
        turns: dict[str, bool] = {}
        async with control(package, home, lambda _: None) as channel:
            with closing(Assignments(home)) as store:
                for prompt, expected in (
                    ("synthetic cutoff", True),
                    ("synthetic output limit", False),
                ):
                    intent, stock = await monitored_start(channel, store, prompt)
                    thread = intent.thread
                    ended = await channel.completed(thread, stock, timeout=20)
                    check(
                        ended["status"] == "failed"
                        and mapping(ended["error"])["message"] == "TURN_FAILED"
                    )
                    store.finish_turn(intent, ended)
                    turns[thread] = expected
        check(len(turns) == 2 and exchange.requests == 2 and not exchange.failed)
        async with control(package, home, lambda _: None) as channel:
            with closing(Assignments(home)) as store:
                for thread, expected in turns.items():
                    latest = await channel.call(
                        "thread/turns/list",
                        {
                            "threadId": thread,
                            "itemsView": "full",
                            "sortDirection": "desc",
                            "limit": 1,
                        },
                    )
                    receipt = store.turns.latest(thread)
                    if receipt is None:
                        raise RuntimeError
                    check(receipt.deadline_seen == expected)
                    check(receipt.verified_deadline(latest) == expected)
                    if expected:
                        await follow_up(channel, store, thread)
                    else:
                        check(receipt.eligible_at() is None)
        check(exchange.requests == 3 and not exchange.failed)
        print("stock-deadline-continuation-verified", flush=True)
        print("stock-deadline-evidence-verified", flush=True)


async def exercise(package: Path) -> None:
    exchange = QuotaExchange()
    view = Projection(Redactor([]))
    with TemporaryDirectory(dir="/dev/shm") as root, loopback(exchange, concurrent=True) as port:
        home = Path(root)
        configure(home, port)
        async with control(package, home, lambda _: None) as channel:
            thread, report = await submit(channel, "synthetic depleted", lose_reply=home)
            failed = view.turn(report)
            check(
                failed["status"] == "failed"
                and failed["error"]
                == {
                    "message": "USAGE_LIMIT_EXCEEDED",
                    "codexErrorInfo": "usageLimitExceeded",
                    "additionalDetails": None,
                }
            )
            check(channel.available())
            print("stock-quota-isolated", flush=True)
            peer, result = await submit(channel, exchange.prompt)
            check(
                thread != peer
                and result["status"] == "completed"
                and exchange.received is not None
            )
            print("stock-peer-completed", flush=True)
            async with asyncio.TaskGroup() as tasks:
                waiting = tasks.create_task(submit(channel, "synthetic stalled"))
                try:
                    check(await asyncio.to_thread(exchange.blocked.wait, 5))
                    print("stock-peer-stalled", flush=True)
                    independent, done = await submit(channel, "synthetic concurrent")
                    check(exchange.overlap.is_set() and not waiting.done())
                    check(done["status"] == "completed" and channel.available())
                finally:
                    exchange.resume.set()
            stalled, finished = waiting.result()
            check(stalled != independent and finished["status"] == "completed")
            print("stock-overlap-verified", flush=True)

        async with control(package, home, lambda _: None) as channel:
            page = await channel.call("thread/read", {"threadId": thread, "includeTurns": True})
            record = mapping(page["thread"])
            check(record["id"] == thread)
            rows = record["turns"]
            if not isinstance(rows, list):
                raise RuntimeError
            [row] = cast(list[object], rows)
            replay = view.turn(mapping(row))
            check(all(replay[k] == failed[k] for k in ("id", "status", "error")))
            with closing(Assignments(home)) as store:
                [receipt] = store.turns.pending()
                check(receipt.stock is None and receipt.intent.thread == thread)
                latest = await channel.call(
                    "thread/turns/list",
                    {"threadId": thread, "itemsView": "full", "sortDirection": "desc", "limit": 1},
                )
                matched = receipt.correlated(latest)
                check(matched["id"] == failed["id"])
                store.finish_turn(receipt.intent, matched, recovered=True)
            with closing(Assignments(home)) as store:
                current = store.turns.latest(thread)
                check(
                    current is not None
                    and current.stock == failed["id"]
                    and current.reason == "usageLimitExceeded"
                    and not store.turns.pending()
                )
            print("stock-intent-reconciled", flush=True)
            with closing(Assignments(home)) as store:
                await follow_up(channel, store, thread)
                print("stock-quota-continuation-verified", flush=True)
        check(exchange.refusals == 1 and not exchange.failed)
        print("stock-quota-replay-verified", flush=True)
    await exercise_replacement(package)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", required=True, type=Path)
    parser.add_argument("--disposable", required=True, action="store_true")
    parser.add_argument("--deadline-home", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        if args.deadline_home is not None:
            asyncio.run(exercise_deadline(args.package, args.deadline_home))
        else:
            asyncio.run(exercise(args.package))
    except Exception:
        raise SystemExit("Outcome qualification failed") from None


if __name__ == "__main__":
    main()
