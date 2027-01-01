"""Native request boundary for one authenticated client authority."""

import json
from collections.abc import Callable
from dataclasses import dataclass

from domain_agent_server import client_queue, conversations, discovery, preferences
from domain_agent_server.assignments import identifier
from domain_agent_server.attachments import AttachmentRefused
from domain_agent_server.binding import BindingRefused
from domain_agent_server.models import Catalog
from domain_agent_server.server import Refused
from domain_agent_server.stock import FRAME_LIMIT, Message, ProtocolError, fields, mapping
from domain_agent_server.threads import Threads
from domain_agent_server.uploads import UploadRefused, UploadStore


def decode(raw: str | bytes) -> Message:
    if not isinstance(raw, str):
        raise ProtocolError
    try:
        if len(raw.encode("utf-8")) > FRAME_LIMIT:
            raise ProtocolError
        message = mapping(json.loads(raw, object_pairs_hook=fields))
        # Reject non-finite numbers and unpaired surrogates in nested parameters.
        json.dumps(message, allow_nan=False, ensure_ascii=False).encode("utf-8")
        return message
    except (ValueError, RecursionError):
        raise ProtocolError from None


def encode(message: Message) -> str:
    result = json.dumps(message, allow_nan=False, ensure_ascii=False, separators=(",", ":"))
    if len(result.encode("utf-8")) > FRAME_LIMIT:
        raise ProtocolError
    return result


@dataclass(frozen=True)
class Client:
    """Share one app-owned catalog and draft store across this authority's connections."""

    info: Message
    models: Catalog
    uploads: UploadStore
    threads: Threads | None = None

    def __post_init__(self) -> None:
        if self.threads and (
            self.models is not self.threads.models or not self.threads.owns(self.uploads)
        ):
            raise BindingRefused

    def request(self, method: str, params: Message) -> Message:
        if self.threads and method in preferences.METHODS:
            return self.threads.preferences.request(self.models, method, params)
        if (
            method in ("fs/getMetadata", "fs/readDirectory")
            and params.get("path") in discovery.DIRECTORIES
        ):
            return discovery.directory(method, params)
        if method == "model/list":
            return self.models.page(params)
        if method in (
            "fs/createDirectory",
            "fs/writeFile",
            "fs/readFile",
            "fs/readDirectory",
            "fs/getMetadata",
        ):
            return self.uploads.request(method, params)
        raise BindingRefused


class Session:
    def __init__(self, client: Client):
        self._client = client
        self._started = False
        self._acknowledged = False
        self._pending: set[str | int] = set()
        self._view = conversations.Projection(client.uploads.rules)
        self._originating: set[tuple[str, str]] = set()
        self._closed = False

    @property
    def started(self) -> bool:
        """A valid initialize request completed on this connection."""
        return self._started

    def close(self) -> None:
        self._closed = True
        if self._client.threads:
            self._client.threads.detach(self)

    def _listen(self, threads: Threads, thread: str, publish: Callable[[str], None]) -> None:
        if self._closed:
            return

        def update(turn: str | None) -> None:
            if self._closed:
                return
            if turn is None:
                publish(encode({"method": "thread/queue/changed", "params": {"threadId": thread}}))
                return
            if (thread, turn) in self._originating:
                return
            view = self._view.scoped(threads, thread)
            if not view.visible(turn):
                raise BindingRefused
            current: Message = {"id": turn, "items": [], "status": "inProgress", "error": None}
            publish(
                encode({"method": "turn/started", "params": {"threadId": thread, "turn": current}})
            )
            self._follow(threads, thread, turn, view, publish)

        threads.listen_queue(thread, self, update)

    def _follow(
        self,
        threads: Threads,
        thread: str,
        turn: str,
        view: conversations.Projection,
        publish: Callable[[str], None],
    ) -> None:
        def notify(method: str, value: Message) -> None:
            if not self._closed and (event := view.event(thread, turn, method, value)):
                publish(encode(event))

        threads.follow(thread, turn, self, notify)

    async def _start(
        self,
        threads: Threads,
        args: Message,
        reply: Callable[[Message], None],
        publish: Callable[[str], None],
        *,
        queued: bool,
    ) -> None:
        thread = identifier(args.get("threadId"))
        origin: tuple[str, str] | None = None

        def accepted(result: Message) -> None:
            nonlocal origin
            origin = (thread, identifier(mapping(result["turn"])["id"]))
            self._originating.add(origin)
            reply(result)
            self._listen(threads, thread, publish)

        try:
            await conversations.turn(
                threads,
                self._view,
                args,
                accepted,
                lambda event: publish(encode(event)),
                queued=queued,
            )
        finally:
            if origin:
                self._originating.discard(origin)

    async def _resume(
        self,
        threads: Threads,
        args: Message,
        reply: Callable[[Message], None],
        publish: Callable[[str], None],
    ) -> None:
        thread = identifier(args.get("threadId"))
        turn = threads.running(thread)
        result = await conversations.request(threads, self._view, "thread/resume", args)
        if turn is not None and not self._closed and (thread, turn) not in self._originating:
            view = self._view.scoped(threads, thread)
            if not view.visible(turn):
                raise BindingRefused

            # Publish the snapshot before following. No await can interleave a completion.
            if threads.running(thread) != turn:
                raise BindingRefused
            reply(result)
            if not self._closed:
                self._follow(threads, thread, turn, view, publish)
        else:
            reply(result)
        self._listen(threads, thread, publish)

    def _call(self, method: str, params: Message) -> Message:
        if method == "initialize":
            if self._started or params.keys() - {"clientInfo", "capabilities"}:
                raise BindingRefused
            info = mapping(params.get("clientInfo"))
            if any(
                not isinstance(info.get(key), str) or not info[key] for key in ("name", "version")
            ):
                raise BindingRefused
            if params.get("capabilities") is not None:
                mapping(params["capabilities"])
            result = self._client.info
            self._started = True
            return result
        if not self._started:
            raise BindingRefused
        return self._client.request(method, params)

    async def dispatch(self, raw: str | bytes, publish: Callable[[str], None]) -> None:
        message = decode(raw)
        method = message.get("method")
        params = message.get("params", {})
        if (
            message.keys() - {"id", "method", "params"}
            or not isinstance(method, str)
            or not method
        ):
            raise ProtocolError
        if "id" not in message:
            if (
                method != "initialized"
                or not self._started
                or self._acknowledged
                or params not in ({}, None)
            ):
                raise ProtocolError
            self._acknowledged = True
            return
        key = message["id"]
        if type(key) is not int and (not isinstance(key, str) or len(key) > 1024):
            raise ProtocolError
        if key in self._pending:
            raise ProtocolError
        self._pending.add(key)
        acknowledged = False

        def reply(result: Message) -> None:
            nonlocal acknowledged
            encoded = encode({"id": key, "result": result})
            acknowledged = True
            self._pending.discard(key)
            publish(encoded)

        try:
            args = (
                {} if method == "configRequirements/read" and params is None else mapping(params)
            )
            threads = self._client.threads
            if (
                self._started
                and threads is not None
                and method in ("turn/start", client_queue.START)
            ):
                await self._start(
                    threads, args, reply, publish, queued=method == client_queue.START
                )
            elif self._started and threads is not None and method == "thread/resume":
                await self._resume(threads, args, reply, publish)
            elif self._started and threads is not None and method in conversations.METHODS:
                result = await conversations.request(threads, self._view, method, args)
                reply(result)
                if method in ("thread/start", "thread/fork"):
                    self._listen(threads, identifier(mapping(result["thread"])["id"]), publish)
                elif method in client_queue.METHODS:
                    self._listen(threads, identifier(args["threadId"]), publish)
            else:
                reply(self._call(method, args))
        except (BindingRefused, UploadRefused, ProtocolError, Refused, AttachmentRefused):
            if acknowledged:
                raise ProtocolError from None
            publish(encode({"id": key, "error": {"code": -32602, "message": "REQUEST_REFUSED"}}))
        finally:
            if not acknowledged:
                self._pending.discard(key)
