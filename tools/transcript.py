"""Select only the published messages of one authorized, inactive stock thread."""

import hashlib
import json
from collections.abc import AsyncIterator
from typing import Protocol, cast

from domain_agent_server.assignments import identifier
from domain_agent_server.conversations import Projection
from domain_agent_server.stock import Message, ProtocolError, mapping

PAGE = 16
MAX_TURNS = 65536
MAX_TEXT = 64 * 2**20


class History(Protocol):
    async def call(self, method: str, params: Message) -> Message: ...


def records(data: object) -> list[Message]:
    if not isinstance(data, list):
        raise ProtocolError
    return [mapping(value) for value in cast(list[object], data)]


async def header(stock: History, thread: str) -> int:
    response = await stock.call("thread/read", {"threadId": thread, "includeTurns": False})
    row = mapping(response.get("thread"))
    updated = row.get("updatedAt")
    if (
        row.get("id") != thread
        or row.get("forkedFromId") is not None
        or row.get("ephemeral") is not False
        or mapping(row.get("status")).get("type") != "notLoaded"
        or type(updated) is not int
    ):
        raise ProtocolError
    return updated


def messages(turn: Message, view: Projection, number: int) -> bytes:
    if (
        turn.get("status") not in ("completed", "failed", "interrupted")
        or turn.get("itemsView") != "full"
        or (turn.get("error") is not None and turn.get("status") == "completed")
    ):
        raise ProtocolError
    output: list[dict[str, str]] = []
    for item in records(turn.get("items")):
        kind = item.get("type")
        if not isinstance(kind, str):
            raise ProtocolError
        if kind not in ("userMessage", "agentMessage"):
            continue
        shown = view.item(item)
        if shown is None:
            raise ProtocolError
        if kind == "userMessage":
            text = records(shown["content"])[0]["text"]
            role = "user"
        else:
            text = shown["text"]
            role = "assistant"
        if not isinstance(text, str):
            raise ProtocolError
        output.append({"role": role, "text": text})
    if not output:
        raise ProtocolError
    data = {"turn": number, "status": turn["status"], "messages": output}
    return json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"


async def transcript(stock: History, thread: str, view: Projection) -> AsyncIterator[bytes]:
    """Read complete pages in chronological order. No tool output, bindings or cursors."""
    stamp = await header(stock, identifier(thread))
    seen: set[str] = set()
    cursors: set[bytes] = set()
    total = 0
    published = 0
    params: Message = {
        "threadId": thread,
        "sortDirection": "asc",
        "limit": PAGE,
        "itemsView": "full",
    }
    while True:
        page = await stock.call("thread/turns/list", dict(params))
        rows = records(page.get("data"))
        if not rows or len(rows) > PAGE:
            raise ProtocolError
        for row in rows:
            turn = identifier(row.get("id"))
            if turn in seen or len(seen) >= MAX_TURNS:
                raise ProtocolError
            seen.add(turn)
            if not view.visible(turn):
                continue
            published += 1
            line = messages(row, view, published)
            total += len(line)
            if total > MAX_TEXT:
                raise ProtocolError
            yield line
        if "nextCursor" not in page:
            raise ProtocolError
        cursor = page["nextCursor"]
        if cursor is None:
            break
        if not isinstance(cursor, str) or not 0 < len(cursor) <= 4096:
            raise ProtocolError
        digest = hashlib.sha256(cursor.encode()).digest()
        if digest in cursors:
            raise ProtocolError
        cursors.add(digest)
        params["cursor"] = cursor
    if await header(stock, thread) != stamp:
        raise ProtocolError
