"""Authorize native thread operations and project only published conversation fields."""

import re
from collections.abc import Callable
from typing import cast

from domain_agent_server import client_options as options
from domain_agent_server import client_queue, discovery, review
from domain_agent_server.assignments import identifier
from domain_agent_server.binding import BindingRefused
from domain_agent_server.models import Choice
from domain_agent_server.outcomes import public_error
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import CLIENT_HOME as HOME
from domain_agent_server.stock import Message, ProtocolError, mapping
from domain_agent_server.threads import Threads

_INPUT = re.compile(r"/run/domain-inputs/[0-9a-f-]{36}/[0-9a-f]{32}/[0-9]+")
METHODS = frozenset(
    {
        *discovery.LISTS,
        *client_queue.METHODS,
        "account/read",
        "thread/start",
        "thread/fork",
        "thread/resume",
        "thread/read",
        "thread/list",
        "thread/turns/list",
        "thread/items/list",
        "thread/settings/update",
        "turn/interrupt",
        "turn/steer",
    }
)


def _string(value: object) -> str:
    if not isinstance(value, str):
        raise ProtocolError
    return value


def _records(value: object) -> list[Message]:
    if not isinstance(value, list):
        raise ProtocolError
    return [mapping(v) for v in cast(list[object], value)]


def _fields(record: Message, *names: str) -> Message:
    return {
        name: record[name]
        for name in names
        if name in record and type(record[name]) in (int, bool, str, type(None))
    }


class Projection:
    """Apply the current literal policy to complete client-visible text on every read."""

    def __init__(self, rules: Redactor, verifications: tuple[tuple[str, str], ...] = ()):
        self._rules = rules
        self._turns = frozenset(turn for turn, _ in verifications)
        self._challenges = frozenset(version for _, version in verifications)

    def scoped(self, threads: Threads, thread: str) -> "Projection":
        return Projection(self._rules, threads.verifications(thread))

    def visible(self, turn: object) -> bool:
        return identifier(turn) not in self._turns

    def _internal_label(self, label: str) -> bool:
        return any(version in label for version in self._challenges)

    async def client_record(self, threads: Threads, record: Message) -> Message:
        """Supply a useful preview without retaining a second copy of user input."""
        thread = identifier(record.get("id"))
        preview = _string(record.get("preview"))
        name = record.get("name")
        if name is not None and self._internal_label(_string(name)):
            name = None
        if name is not None:
            name = self.text(name)
        if not self._internal_label(preview):
            preview = self.text(preview, complete=False)
        else:
            preview = ""
            page = await threads.history(
                thread, items=False, page={"sortDirection": "asc", "itemsView": "full", "limit": 8}
            )
            for turn in _records(page.get("data")):
                if not self.visible(turn.get("id")):
                    continue
                for item in _records(turn.get("items")):
                    if item.get("type") == "userMessage" and (shown := self.item(item)):
                        preview = _string(_records(shown["content"])[0]["text"])[:160]
                        break
                if preview:
                    break
        return self._thread(record, threads.selected(thread), preview, name)

    def text(self, value: object, *, complete: bool = True) -> str:
        raw = _string(value)
        stream = self._rules.stream()
        start, _ = stream.feed(raw.encode())
        if complete:
            end, _ = stream.finish()
            start += end
        else:
            # A snapshot may split an enrolled literal. Never flush a pending prefix.
            # A later read replays the entire field under the current rules.
            stream.abort()
        return _INPUT.sub("[temporary input]", start.decode("utf-8", errors="replace"))

    def item(self, item: Message, *, complete: bool = True) -> Message | None:
        kind = item.get("type")
        data = _fields(item, "id", "type", "startedAtMs", "completedAtMs")
        if kind == "agentMessage":
            return {
                **data,
                "text": self.text(item.get("text"), complete=complete),
                **_fields(item, "phase"),
            }
        if kind == "userMessage":
            parts = _records(item.get("content"))
            if any(part.get("type") != "text" for part in parts):
                raise ProtocolError
            text = "".join(_string(part.get("text")) for part in parts)
            return {
                **data,
                "content": [{"type": "text", "text": self.text(text), "text_elements": []}],
            }
        if kind == "commandExecution":
            result: Message = {
                **data,
                "cwd": HOME,
                "command": self.text(item.get("command")),
                "commandActions": [],
                **_fields(item, "status", "exitCode", "durationMs"),
            }
            if item.get("aggregatedOutput") is not None:
                result["aggregatedOutput"] = self.text(
                    item["aggregatedOutput"],
                    complete=complete and item.get("status") != "inProgress",
                )
            return result
        return None

    def event(self, thread: str, turn: str, method: str, value: Message) -> Message | None:
        if method == "turn/completed":
            if value.get("id") != turn:
                raise ProtocolError
            return {"method": method, "params": {"threadId": thread, "turn": self.turn(value)}}
        if method != "item/completed":
            raise ProtocolError
        item = self.item(value)
        if item is None:
            return None
        return {"method": method, "params": {"threadId": thread, "turnId": turn, "item": item}}

    def turn(self, turn: Message) -> Message:
        items = [
            shown
            for item in _records(turn.get("items"))
            if (shown := self.item(item, complete=turn.get("status") == "completed")) is not None
        ]
        return {
            "id": identifier(turn.get("id")),
            "items": items,
            "error": public_error(turn),
            **_fields(turn, "status", "startedAt", "completedAt", "durationMs", "itemsView"),
        }

    def _thread(self, thread: Message, choice: Choice, preview: str, name: object) -> Message:
        status = mapping(thread.get("status")).get("type")
        if status not in ("idle", "active", "notLoaded", "systemError"):
            raise ProtocolError
        source = _string(thread.get("source"))
        return {
            **_fields(
                thread,
                "cliVersion",
                "historyMode",
                "createdAt",
                "updatedAt",
                "ephemeral",
                "forkedFromId",
                "modelProvider",
                "sessionId",
            ),
            "id": identifier(thread.get("id")),
            "source": source,
            "projectId": None,
            "cwd": HOME,
            "model": choice.model,
            "reasoningEffort": choice.effort,
            "preview": preview,
            "name": name,
            "status": {"type": status, **({"activeFlags": []} if status == "active" else {})},
            "turns": [
                self.turn(t) for t in _records(thread.get("turns")) if self.visible(t.get("id"))
            ],
        }

    def page(self, response: Message, *, items: bool = False) -> Message:
        data: list[Message] = []
        for row in _records(response.get("data")):
            if not self.visible(row.get("turnId" if items else "id")):
                continue
            if items:
                shown = self.item(
                    mapping(row.get("item")),
                    complete=type(row.get("completedAtMs")) is int
                    and not row.get("outputDeferred"),
                )
                if shown is not None:
                    data.append(
                        {
                            "turnId": identifier(row.get("turnId")),
                            "item": shown,
                            **_fields(row, "startedAtMs", "completedAtMs", "outputDeferred"),
                        }
                    )
            else:
                data.append(self.turn(row))
        return {"data": data, **_fields(response, "nextCursor", "backwardsCursor")}

    async def opened(self, reply: Message, threads: Threads) -> Message:
        thread = await self.client_record(threads, mapping(reply.get("thread")))
        choice = threads.selected(identifier(thread["id"]))
        return {
            "thread": thread,
            **(
                {"initialTurnsPage": self.page(mapping(reply["initialTurnsPage"]))}
                if reply.get("initialTurnsPage") is not None
                else {}
            ),
            "cwd": HOME,
            "model": choice.model,
            "reasoningEffort": choice.effort,
            "modelProvider": _string(reply.get("modelProvider")),
            **review.settings(),
            "sandbox": {"type": "readOnly", "networkAccess": False},
        }


async def request(threads: Threads, view: Projection, method: str, params: Message) -> Message:
    if method == "account/read":
        return await threads.account(params)
    if method == "thread/list":
        page = await threads.listing(options.listing(params))
        return {
            **page,
            "data": [
                await view.scoped(threads, identifier(item.get("id"))).client_record(threads, item)
                for item in _records(page["data"])
            ],
        }
    thread = None if method == "thread/start" else identifier(params.get("threadId"))
    if method == "turn/steer" and thread:
        options.only(params, "threadId", "expectedTurnId", "input", "clientUserMessageId")
        target = identifier(params.get("expectedTurnId"))
        await threads.steer(
            thread,
            target,
            options.input_text(params),
            message_id=options.client_message_id(params),
        )
        return {"turnId": target}
    if method == "turn/interrupt" and thread:
        options.only(params, "threadId", "turnId")
        await threads.interrupt(thread, identifier(params.get("turnId")))
        return {}
    if method in client_queue.METHODS and thread:
        return await threads.queue(
            thread, client_queue.Request.parse(method, params, view.text), view.text
        )
    if method in discovery.LISTS and thread:
        return await threads.side_list(thread, method, params)
    if method in ("thread/turns/list", "thread/items/list") and thread:
        items = method == "thread/items/list"
        page = options.items(params) if items else options.turns(params)
        result = await threads.history(thread, items=items, page=page)
        return view.scoped(threads, thread).page(result, items=items)
    if method == "thread/read" and thread:
        options.only(params, "threadId", "includeTurns")
        turns = params.get("includeTurns")
        if turns is not None and type(turns) is not bool:
            raise BindingRefused
        reply = await threads.read(thread, turns=turns is True)
        return {
            "thread": await view.scoped(threads, thread).client_record(
                threads, mapping(reply["thread"])
            )
        }
    model, effort = options.selection(params)
    if method == "thread/settings/update" and thread:
        options.only(params, "threadId", "model", "effort")
        if model is None and effort is None:
            raise BindingRefused
        await threads.settings(thread, model=model, effort=effort)
        return {}
    history = options.opening(method, params)
    if method == "thread/resume" and thread:
        reply = await threads.resume(thread, model=model, effort=effort, history=history)
    elif method in ("thread/start", "thread/fork"):
        reply = await threads.start(parent=thread, model=model, effort=effort, history=history)
    else:
        raise BindingRefused
    opened = identifier(mapping(reply.get("thread")).get("id"))
    return await view.scoped(threads, opened).opened(reply, threads)


async def turn(
    threads: Threads,
    view: Projection,
    params: Message,
    reply: Callable[[Message], None],
    notice: Callable[[Message], None],
    *,
    queued: bool = False,
) -> None:
    """Send one receipt. Presentation failure must never interrupt a submitted command."""
    thread = identifier(params.get("threadId"))
    receipt: str | None = None
    unavailable = False

    def started(raw: Message) -> None:
        nonlocal receipt, unavailable
        try:
            receipt = identifier(raw["id"])
            result: Message = {"id": receipt, "items": [], "status": "inProgress", "error": None}
            reply({"turn": result})
            notice({"method": "turn/started", "params": {"threadId": thread, "turn": result}})
        except Exception:
            unavailable = True

    def completed(raw: Message) -> None:
        nonlocal unavailable
        if unavailable:
            return
        try:
            if receipt is None:
                raise ProtocolError
            if event := view.event(thread, receipt, "item/completed", raw):
                notice(event)
        except Exception:
            unavailable = True

    if queued:
        options.only(params, "threadId", "queuedSubmissionId")
        target = params.get("queuedSubmissionId")
        report = await threads.start_queued(
            thread,
            identifier(target) if target is not None else None,
            on_started=started,
            on_item=completed,
        )
    else:
        key = options.message_id(params)
        model, effort = options.selection(params)
        report = await threads.turn(
            thread,
            options.input_text(params),
            model=model,
            effort=effort,
            message_id=key,
            on_started=started,
            on_item=completed,
        )
    if unavailable or not receipt or report.get("id") != receipt:
        raise ProtocolError
    if event := view.event(thread, receipt, "turn/completed", report):
        notice(event)
