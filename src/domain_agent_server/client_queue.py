"""Native queue requests. Only the controller may turn pending input into work."""

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import cast

from domain_agent_server import client_options as options
from domain_agent_server.assignments import identifier
from domain_agent_server.binding import BindingRefused
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import FRAME_LIMIT, Message, ProtocolError
from domain_agent_server.submissions import Submission, Submissions

LIST = "thread/queue/list"
START = "thread/queue/start"
METHODS = frozenset(
    {
        LIST,
        "thread/queue/add",
        "thread/queue/update",
        "thread/queue/delete",
        "thread/queue/reorder",
    }
)
# A native response also needs its RPC id (up to 1024 escaped characters), cursor and envelope.
PAGE_BYTES = FRAME_LIMIT - 8192


def _size(value: object) -> int:
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())


def _show(item: Submission, project: Callable[[str], str]) -> Message:
    return {
        "id": item.id,
        "clientUserMessageId": project(item.client_id),
        "input": [{"type": "text", "text": project(item.text), "text_elements": []}],
    }


def _cursor(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        key, _, revision = value.partition("/")
        try:
            identifier(key)
            identifier(revision)
            return value
        except ProtocolError:
            pass
    raise BindingRefused


@dataclass(frozen=True, repr=False)
class Request:
    method: str
    cursor: str | None = None
    limit: int = 32
    key: str = ""
    text: str = ""
    order: tuple[str, ...] = ()

    @classmethod
    def parse(cls, method: str, args: Message, project: Callable[[str], str]) -> "Request":
        if method == LIST:
            options.only(args, "threadId", "cursor", "limit")
            limit = args.get("limit")
            if limit is None:
                limit = 32
            if type(limit) is not int or limit < 1:
                raise BindingRefused
            return cls(method, _cursor(args.get("cursor")), min(limit, 128))
        if method == "thread/queue/delete":
            options.only(args, "threadId", "queuedSubmissionId")
            return cls(method, key=identifier(args.get("queuedSubmissionId")))
        if method == "thread/queue/reorder":
            options.only(args, "threadId", "queuedSubmissionIds")
            keys = args.get("queuedSubmissionIds")
            if not isinstance(keys, list):
                raise BindingRefused
            return cls(method, order=tuple(identifier(k) for k in cast(list[object], keys)))
        if method not in ("thread/queue/add", "thread/queue/update"):
            raise BindingRefused
        adding = method == "thread/queue/add"
        options.only(
            args,
            "threadId",
            "input",
            "clientUserMessageId" if adding else "queuedSubmissionId",
            "responsesapiClientMetadata",
        )
        if args.get("responsesapiClientMetadata") not in (None, {}):
            raise BindingRefused
        key = (
            options.client_message_id(args)
            if adding
            else identifier(args.get("queuedSubmissionId"))
        )
        if key is None or (adding and project(key) != key):
            raise BindingRefused
        text = options.input_text(args)
        # Reserve room for the immutable client id and item fields even on edit.
        if max(len(json.dumps(text)), _size(project(text))) + 2048 > PAGE_BYTES:
            raise BindingRefused
        return cls(method, key=key, text=text)

    def apply(
        self,
        queue: Submissions,
        thread: str,
        identity: str,
        rules: Redactor,
        project: Callable[[str], str],
        scope: bytes | None,
    ) -> Message:
        if self.method == LIST:
            page, more = queue.page(thread, self.cursor, self.limit)
            data: list[Message] = []
            remaining = PAGE_BYTES
            for item in page:
                value = _show(item, project)
                remaining -= _size(value) + 1
                if remaining < 0:
                    if not data:
                        raise BindingRefused
                    more = True
                    break
                data.append(value)
            return {"data": data, "nextCursor": page[len(data) - 1].cursor if more else None}
        if self.method == "thread/queue/delete":
            return {"deleted": queue.delete(thread, self.key)}
        if self.method == "thread/queue/reorder":
            queue.reorder(thread, list(self.order))
            return {}
        if self.method == "thread/queue/add":
            item = queue.add(thread, identity, self.key, self.text, rules, scope=scope)
        elif self.method == "thread/queue/update":
            item = queue.update(thread, self.key, self.text, rules)
        else:
            raise BindingRefused
        return {"queuedSubmission": _show(item, project)}
