"""Assign one dedicated domain user per thread on a private stock channel."""

import asyncio
import time
from collections.abc import Callable, Iterable
from contextlib import AsyncExitStack, nullcontext, suppress
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, cast
from uuid import uuid4

from domain_agent_server import (
    access,
    approval_wakes,
    client_queue,
    contact,
    discovery,
    grant_operations,
    lease_command,
    leased_ssh,
    leases,
    operations,
    review,
    wakes,
    workspace,
)
from domain_agent_server.allowance import Sample, Usage
from domain_agent_server.assignments import Assignments, identifier
from domain_agent_server.attachments import AttachmentRefused, Batch, deliver, prepare, references
from domain_agent_server.binding import (
    BindingRefused,
    DomainUser,
    WakeCommand,
    add_binding,
    bindings,
)
from domain_agent_server.client_options import History
from domain_agent_server.creations import Order, Recovery
from domain_agent_server.models import Catalog, Choice
from domain_agent_server.redactor import Redactor
from domain_agent_server.repairs import Approval
from domain_agent_server.replacements import Receipt as ReplacementReceipt
from domain_agent_server.replacements import Replacement
from domain_agent_server.server import Channel, Refused
from domain_agent_server.stock import Message, ProtocolError, mapping
from domain_agent_server.submissions import Submission
from domain_agent_server.turns import Intent, Observation, Receipt, input_keys
from domain_agent_server.uploads import UploadStore

if TYPE_CHECKING:
    from domain_agent_server.executors import Executors
    from domain_agent_server.provisioning import Profile, Provisioner


def selection(user: DomainUser) -> list[Message]:
    home = str(user.home)
    return [{"environmentId": user.identity, "cwd": home, "runtimeWorkspaceRoots": [home]}]


type Follower = Callable[[str, Message], None]


@dataclass
class ActiveTurn:
    """Only the running turn owns its steering channel and temporary inputs."""

    intent: Intent
    stock: str
    proposal: operations.Proposal | None
    inputs: AsyncExitStack
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    awaiting: str | None = None
    followers: dict[object, Follower] = field(default_factory=dict[object, Follower])

    def notify(self, method: str, value: Message) -> None:
        # A broken observer cannot stop the owner or another connected client.
        for key, send in tuple(self.followers.items()):
            try:
                send(method, value)
            except Exception:
                self.followers.pop(key, None)


class Threads:
    """Serialize mutations by assigned domain user on one shared private channel."""

    def __init__(
        self,
        channel: Channel,
        models: Catalog,
        assignments: Assignments,
        users: Iterable[DomainUser],
        *,
        uploads: UploadStore | None = None,
        rules: Redactor | None = None,
        daily_wake_limit: int = 48,
        usage: Usage | None = None,
        executors: "Executors | None" = None,
        provisioner: "Provisioner | None" = None,
    ):
        if uploads is not None and assignments.root != uploads.root:
            raise BindingRefused
        if type(daily_wake_limit) is not int or daily_wake_limit < 0:
            raise BindingRefused
        self._daily_limit = daily_wake_limit
        self._usage = usage
        self._checking: set[str] = set()
        self._control = channel
        self._executors = executors
        self.models = models
        self._assignments = assignments
        self.preferences = assignments.preferences
        self._uploads = uploads
        self._creation = asyncio.Lock()
        # Bound simultaneous SSH discovery. Never hold a slot during a model turn.
        self._polls = asyncio.Semaphore(4)
        self._users = bindings(users)
        if provisioner and (
            self._users or (rules is None and provisioner.profile.lease_resources)
        ):
            raise BindingRefused
        self._provisioner = provisioner
        self._joined = asyncio.Event()
        self._mutations = {identity: asyncio.Lock() for identity in self._users}
        if rules is None and any(user.lease_resources for user in self._users.values()):
            raise BindingRefused
        self._rules = rules
        self._loaded: dict[str, str] = {}
        self._running: dict[str, ActiveTurn] = {}
        self._listeners: dict[str, dict[object, Callable[[str | None], None]]] = {}
        self._changed = {identity: asyncio.Event() for identity in self._users}

    def users(self) -> Iterable[DomainUser]:
        """A live view for delegated checks. Authority still requires an active assignment."""
        return self._users.values()

    def _admit(self, user: DomainUser) -> DomainUser:
        add_binding(self._users, user)
        self._mutations[user.identity] = asyncio.Lock()
        self._changed[user.identity] = asyncio.Event()
        self._joined.set()
        return user

    def _mutation(self, thread: str) -> asyncio.Lock:
        # One dedicated user per active assignment. Never allocate from client input.
        return self._mutations[self._resolve(thread).identity]

    def _resolve(self, thread: str) -> DomainUser:
        user = self._users.get(self._assignments.lookup(thread))
        if user is None or not self._assignments.bound(thread, user.contact_binding):
            raise BindingRefused
        return user

    def _choice(
        self, thread: str | None, model: str | None = None, effort: str | None = None
    ) -> Choice:
        current = (
            self._assignments.selected_model(thread)
            if thread
            else self.preferences.default(self.models)
        )
        return self.models.choice(current, model=model, effort=effort)

    async def _reconcile(self, request: str | None = None) -> None:
        """Only recover an already witnessed acknowledgment. Never submit stock on retry."""
        for identity, thread, binding, version in self._assignments.pending(request):
            user = self._users.get(identity)
            if not user or user.contact_binding != binding:
                continue
            try:
                if await contact.verified(user, thread) != version:
                    continue
                await user.verify(fresh=True)
            except BindingRefused:
                continue
            self._assignments.activate(identity, thread, binding, version)

    async def _latest(self, thread: str) -> Message:
        return await self._control.call(
            "thread/turns/list",
            {"threadId": thread, "limit": 1, "sortDirection": "desc", "itemsView": "full"},
        )

    async def _sample(self, thread: str, choice: Choice) -> Sample | None:
        return await self._usage.read(thread, choice) if self._usage else None

    async def maintain_setups(self, stop: asyncio.Event) -> None:
        if self._provisioner and not self._creation.locked():
            db = self._assignments
            await self._provisioner.maintain(db.root, db.creations, stop)

    async def _recover_user(self, provisioner: "Provisioner", previous: Recovery) -> bool:
        """Only a missing publisher result permits another automatic readback."""
        if previous.identity in self._users:
            return True
        db = self._assignments
        pending = not db.bound(previous.thread, previous.binding, previous.challenge)
        user = await provisioner.reopen(db.root, previous, fresh=pending)
        if user is None:
            return False
        if pending:
            db.activate(user.identity, previous.thread, previous.binding, previous.challenge)
        user = wakes.hosted(user, previous.challenge)
        receipt = db.turns.latest(previous.thread)
        if receipt and receipt.ended is None:
            # Neither the client nor the wake watcher can see this user yet.
            try:
                await self._settle(user, receipt)
            except (BindingRefused, Refused, ProtocolError):
                db.turns.observe(receipt, "receipt")
        self._admit(user)
        return True

    async def _restore_hosted(self, provisioner: "Provisioner", stop: asyncio.Event) -> None:
        db = self._assignments
        # Snapshot before opening the listener. Never sweep work created during recovery.
        recoveries = db.creations.recoverable()
        orders = db.creations.outstanding()
        for receipt in db.turns.pending():
            db.turns.observe(receipt, "receipt")

        while recoveries or orders:
            retry: list[Recovery] = []
            for previous in recoveries:
                if not await provisioner.issuer.wait_for_peer(stop):
                    return
                async with self._creation:
                    if stop.is_set():
                        return
                    try:
                        if not await self._recover_user(provisioner, previous):
                            retry.append(previous)
                    except BindingRefused:
                        continue
            for request in orders:
                if not await provisioner.issuer.wait_for_peer(stop):
                    return
                async with self._creation:
                    if stop.is_set():
                        return
                    try:
                        await self._reserve(db.creations.order(request), resume=True)
                    except (BindingRefused, Refused, ProtocolError):
                        continue
            orders.clear()
            recoveries = retry
            if retry:
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=5)

    async def _reserve(self, order: Order, *, resume: bool) -> DomainUser:
        db = self._assignments
        if not self._provisioner:
            raise BindingRefused
        choice = self.models.choice(order.choice)
        if order.parent:
            await self._resolve(order.parent).verify()
        if resume:
            await self._open(order.thread, choice, History(exclude=True))
        user = await self._provisioner.reserve(db.root, db.creations, order)
        version = await self._enroll(user, order.thread, choice)
        return self._admit(wakes.hosted(user, version))

    async def _settle(self, user: DomainUser, receipt: Receipt) -> None:
        intent = receipt.intent
        if (
            user.identity != intent.identity
            or receipt.effects
            or receipt.has_inputs
            or (intent.source == "scheduled" and intent.binding != user.wake_binding)
            or (intent.source == "approval" and intent.binding != user.contact_binding)
        ):
            raise BindingRefused
        page = await self._latest(intent.thread)
        report = receipt.correlated(page)
        self._assignments.finish_turn(intent, report, recovered=receipt.stock is None)

    async def reconcile(self, stop: asyncio.Event | None = None) -> None:
        if self._provisioner:
            await self._restore_hosted(self._provisioner, stop or asyncio.Event())
            return
        async with self._creation:
            await self._reconcile()
        for receipt in self._assignments.turns.pending():
            thread = receipt.intent.thread
            try:
                async with self._mutation(thread):
                    user = self._resolve(thread)
                    await user.verify()
                    await self._settle(user, receipt)
            except (BindingRefused, Refused, ProtocolError):
                # Unmatched or incomplete evidence leaves this thread held.
                self._assignments.turns.observe(receipt, "receipt")

    async def create(
        self,
        *,
        request: str,
        parent: str | None = None,
        model: str | None = None,
        effort: str | None = None,
    ) -> str:
        """One operation UUID per creation. A duplicate receipt never loads the thread."""
        thread, _ = await self._create(request, parent, model, effort)
        return thread

    async def start(
        self,
        *,
        parent: str | None = None,
        model: str | None = None,
        effort: str | None = None,
        history: History | None = None,
    ) -> Message:
        """Reserve a fresh operation for a native request. Never reuse a client RPC id."""
        _, reply = await self._create(str(uuid4()), parent, model, effort, history)
        if reply is None:
            raise BindingRefused
        return reply

    async def _create(
        self,
        request: str,
        parent: str | None,
        model: str | None,
        effort: str | None,
        history: History | None = None,
    ) -> tuple[str, Message | None]:
        async with self._mutation(parent) if parent is not None else nullcontext(), self._creation:
            if self._provisioner:
                for previous_user in self._assignments.creations.recoverable(request):
                    if not await self._recover_user(self._provisioner, previous_user):
                        raise BindingRefused
            else:
                await self._reconcile(request)
            previous = self._assignments.previous(request, parent)
            if previous is not None:
                await self._resolve(previous).verify()
                return previous, None
            if parent is not None:
                await self._resolve(parent).verify()
            choice = self._choice(parent, model, effort)
            db = self._assignments
            if self._provisioner:
                if db.creations.outstanding(request):
                    order = db.creations.order(request)
                    if order.parent != parent or order.choice != choice:
                        raise BindingRefused
                    await self._reserve(order, resume=True)
                    return order.thread, None
                db.creations.begin(request, parent, choice)
                keys = await asyncio.to_thread(
                    self._provisioner.keys, db.root, request, create=True
                )
                try:
                    thread, response = await self._new_stock(
                        parent, choice, history, self._provisioner.profile
                    )
                except BaseException:
                    # The origin is spent. No public key could yet have reached the issuer.
                    await asyncio.to_thread(
                        self._provisioner.discard_unused, db.root, request, keys.fingerprint
                    )
                    raise
                order = db.creations.issued(request, thread, keys.fingerprint)
                user = await self._reserve(order, resume=False)
            else:
                user = self._users[db.available(self._users)]
                await contact.available(user)
                db.submit(request, user.identity, parent)
                thread, response = await self._new_stock(parent, choice, history, user)
                db.stage(request, user.identity, thread, choice, user.contact_binding)
                await self._enroll(user, thread, choice)
            self._loaded[thread] = user.identity
            return thread, response

    async def _new_stock(
        self,
        parent: str | None,
        choice: Choice,
        history: History | None,
        capabilities: "DomainUser | Profile",
    ) -> tuple[str, Message]:
        params: Message = {
            **review.settings(),
            "sandbox": "read-only",
            **choice.startup(),
        }
        method = "thread/start"
        if history:
            params.update(history.options())
        if parent is None:
            # Stock initializes a selected executor immediately. The System only
            # publishes the ordinary login after the contact turn succeeds.
            params["environments"] = []
            if self._rules is not None:
                tools = [
                    access.specification(),
                    grant_operations.specification(),
                    workspace.specification(),
                    workspace.lease_specification(),
                ]
                if capabilities.lease_resources:
                    tools.append(lease_command.specification())
                if capabilities.ssh_lease:
                    tools.append(leased_ssh.specification())
                params["dynamicTools"] = tools
        else:
            method = "thread/fork"
            params["threadId"] = parent
        response = await self._control.call(method, params)
        review.verify(response)
        return identifier(mapping(response.get("thread")).get("id")), response

    async def _enroll(self, user: DomainUser, thread: str, choice: Choice) -> str:
        def record(challenge: str, turn: str) -> None:
            self._assignments.witnessed(thread, user.contact_binding, challenge, turn)

        version = await contact.enroll(user, self._control, thread, choice, record)
        await user.verify(fresh=True)
        self._assignments.activate(user.identity, thread, user.contact_binding, version)
        return version

    async def recover_hosted(self, approval: Approval) -> None:
        """A drained owner operation. No client, executor or automatic work can join."""
        service = self._provisioner
        if service is None or self._users or self._loaded:
            raise BindingRefused
        db = self._assignments
        repair = db.repair(approval)
        if repair.started and repair.witness is None:
            raise BindingRefused
        user = await service.confirm(db.root, repair.previous)
        if user is None:
            raise BindingRefused
        await service.repin(db.root, repair, user)
        thread = approval.thread
        version = repair.witness
        if version is None:
            choice = self.models.choice(repair.choice)
            await self._open(thread, choice, History(exclude=True))
            await self._empty_stock_queue(thread)
            repair.begin()
            version = await contact.enroll(user, self._control, thread, choice, repair.record)
        # A witnessed reply permits only an independent readback, never another turn.
        if await contact.verified(user, thread) != version:
            raise BindingRefused
        await user.verify()
        if await service.confirm(db.root, repair.previous) != user:
            raise BindingRefused
        keys = service.keys(db.root, repair.previous.credential)
        db.repair(approval).finish(keys.fingerprint, version)

    async def replace_hosted(self, order: Replacement, result: ReplacementReceipt) -> None:
        """An exclusive owner operation. Never repeat an uncertain verification."""
        service = self._provisioner
        if service is None or self._users or self._loaded:
            raise BindingRefused
        db = self._assignments
        old = order.prior
        prior, fingerprint = db.replacement(order)
        if fingerprint is None:
            raise BindingRefused
        db.available([result.identity])
        choice = self.models.choice(prior)
        user = await service.successor(db.root, order, result, fingerprint)
        await self._open(old.thread, choice, History(exclude=True))
        await self._empty_stock_queue(old.thread)
        if result.deadline <= time.time():
            raise BindingRefused
        db.stage_replacement(
            old.request,
            old.thread,
            old.identity,
            old.binding,
            user.identity,
            user.contact_binding,
            order=order,
        )
        await self._enroll(user, old.thread, choice)

    async def replace_lost(self, *, request: str, thread: str, lost: str, successor: str) -> None:
        """Use a drained channel without client admission. Require a separate ordinary resume."""
        async with self._creation:
            user = self._users.get(identifier(successor))
            if user is None or lost in self._users or self._loaded:
                raise BindingRefused
            previous, old_choice = self._assignments.predecessor(request, thread, lost)
            self._assignments.available([successor])
            choice = self.models.choice(old_choice)
            await contact.replacement(user, thread, previous)
            await self._open(thread, choice, History(exclude=True))
            self._assignments.stage_replacement(
                request, thread, lost, previous, successor, user.contact_binding
            )
            await self._enroll(user, thread, choice)

    def running(self, thread: str) -> str | None:
        active = self._running.get(thread)
        return active.stock if active else None

    def follow(self, thread: str, turn: str, key: object, send: Follower) -> None:
        active = self._running.get(thread)
        if (
            not active
            or active.stock != turn
            or self._resolve(thread).identity != active.intent.identity
        ):
            raise BindingRefused
        active.followers[key] = send

    def listen_queue(self, thread: str, key: object, notify: Callable[[str | None], None]) -> None:
        """Subscribe only after a successful open or queue request on this connection."""
        self._resolve(thread)
        self._listeners.setdefault(thread, {})[key] = notify

    def _notify_queue(self, thread: str, turn: str | None = None) -> None:
        listeners = self._listeners.get(thread, {})
        for key, notify in tuple(listeners.items()):
            try:
                notify(turn)
            except Exception:
                listeners.pop(key, None)

    async def _empty_stock_queue(self, thread: str) -> None:
        await discovery.empty_list(
            self._control, thread, client_queue.LIST, {"threadId": thread, "limit": 1}
        )

    async def queue(
        self, thread: str, request: client_queue.Request, project: Callable[[str], str]
    ) -> Message:
        user = self._resolve(thread)
        await user.verify()
        await self._empty_stock_queue(thread)
        if self._resolve(thread) != user:
            raise BindingRefused
        queue = self._assignments.submissions
        if not self._uploads:
            if (
                request.method == client_queue.LIST
                and not request.cursor
                and not queue.waiting(thread)
            ):
                return {"data": [], "nextCursor": None}
            raise BindingRefused
        scope = None
        if request.method == "thread/queue/add":
            self._checking.discard(thread)
            choice = self._choice(thread)
            prior = self._assignments.turns.latest(thread)
            if prior and prior.intent.choice == choice and prior.scope:
                scope = prior.scope
            else:
                sample = await self._sample(thread, choice)
                if (
                    self._resolve(thread) != user
                    or self._choice(thread) != choice
                    or self._assignments.turns.latest(thread) != prior
                ):
                    raise BindingRefused
                scope = sample.scope if sample else None
        result = request.apply(queue, thread, user.identity, self._uploads.rules, project, scope)
        if request.method != client_queue.LIST and result.get("deleted") is not False:
            self._checking.discard(thread)
            self._notify_queue(thread)
            self._changed[user.identity].set()
        return result

    def detach(self, key: object) -> None:
        for thread, listeners in tuple(self._listeners.items()):
            listeners.pop(key, None)
            if not listeners:
                del self._listeners[thread]
        for active in self._running.values():
            active.followers.pop(key, None)

    async def _snapshot(
        self, active: ActiveTurn, history: History, model: str | None, effort: str | None
    ) -> Message:
        """Read the already loaded turn without resuming stock or changing its policy."""
        thread = active.intent.thread
        if self._choice(thread, model, effort) != active.intent.choice:
            raise BindingRefused
        user = await self._active(thread)
        if user.identity != active.intent.identity or self._running.get(thread) is not active:
            raise BindingRefused
        snapshot = await self._control.call(
            "thread/read", {"threadId": thread, "includeTurns": not history.exclude}
        )
        record = mapping(snapshot.get("thread"))
        if record.get("id") != thread or mapping(record.get("status")).get("type") != "active":
            raise BindingRefused
        result: Message = {"thread": record, "modelProvider": record.get("modelProvider")}
        if history.initial is not None:
            result["initialTurnsPage"] = await self._control.call(
                "thread/turns/list", {**history.initial, "threadId": thread}
            )
        if self._running.get(thread) is not active or self._resolve(thread) != user:
            raise BindingRefused
        return result

    async def resume(
        self,
        thread: str,
        *,
        model: str | None = None,
        effort: str | None = None,
        history: History | None = None,
    ) -> Message:
        active = self._running.get(thread)
        if active:
            return await self._snapshot(active, history or History(), model, effort)
        lock = self._mutation(thread)
        if lock.locked():
            # A submission or change of ownership may still be in flight.
            raise BindingRefused
        if model is not None or effort is not None:
            self._checking.discard(thread)
        async with lock:
            user = self._resolve(thread)
            return await self._resume(thread, user, self._choice(thread, model, effort), history)

    async def _resume(
        self, thread: str, user: DomainUser, choice: Choice, history: History | None = None
    ) -> Message:
        self._loaded.pop(thread, None)
        await user.verify()
        reply = await self._open(thread, choice, history)
        self._assignments.select_model(thread, choice)
        self._loaded[thread] = user.identity
        return reply

    async def _open(self, thread: str, choice: Choice, history: History | None) -> Message:
        reply = await self._control.call(
            "thread/resume",
            {
                "threadId": thread,
                **review.settings(),
                "sandbox": "read-only",
                **choice.startup(),
                **(history.options() if history else {}),
            },
        )
        review.verify(reply)
        if mapping(reply.get("thread")).get("id") != thread:
            raise ProtocolError
        return reply

    def verifications(self, thread: str) -> tuple[tuple[str, str], ...]:
        self._resolve(thread)
        return self._assignments.verifications(thread)

    def selected(self, thread: str) -> Choice:
        return self._assignments.selected_model(thread)

    def owns(self, uploads: UploadStore) -> bool:
        return self._uploads is uploads

    async def read(self, thread: str, *, turns: bool) -> Message:
        await self._resolve(thread).verify()
        response = await self._control.call(
            "thread/read", {"threadId": thread, "includeTurns": turns}
        )
        if mapping(response.get("thread")).get("id") != thread:
            raise ProtocolError
        return response

    async def account(self, params: Message) -> Message:
        return await discovery.account(self._control, params)

    async def side_list(self, thread: str, method: str, params: Message) -> Message:
        await self._resolve(thread).verify()
        return await discovery.empty_list(self._control, thread, method, params)

    async def history(self, thread: str, *, items: bool, page: Message) -> Message:
        await self._resolve(thread).verify()
        method = "thread/items/list" if items else "thread/turns/list"
        return await self._control.call(method, {**page, "threadId": thread})

    async def listing(self, params: Message) -> Message:
        reply = await self._control.call("thread/list", params)
        records = reply.get("data")
        if not isinstance(records, list):
            raise ProtocolError
        visible: list[Message] = []
        for value in cast(list[object], records):
            record = mapping(value)
            thread = identifier(record.get("id"))
            try:
                await self._resolve(thread).verify()
            except BindingRefused:
                continue
            visible.append(record)
        return {
            "data": visible,
            "nextCursor": reply.get("nextCursor"),
            "backwardsCursor": reply.get("backwardsCursor"),
        }

    async def _execution(self, thread: str, user: DomainUser) -> None:
        if self._executors:
            await self._executors.ensure(self._control, thread, user)
        await self._control.require_no_mcp(thread)

    async def _active(self, thread: str) -> DomainUser:
        user = self._resolve(thread)
        if self._loaded.get(thread) != user.identity:
            raise BindingRefused
        await user.verify()
        return user

    async def settings(
        self, thread: str, *, model: str | None = None, effort: str | None = None
    ) -> None:
        self._checking.discard(thread)
        async with self._mutation(thread):
            await self._active(thread)
            choice = self._choice(thread, model, effort)
            await self._control.call(
                "thread/settings/update", {"threadId": thread, **choice.settings()}
            )
            self._assignments.select_model(thread, choice)

    def _claim(self, thread: str, text: str, message_id: str | None) -> Batch:
        if message_id is not None:
            self._assignments.check_message(thread, message_id)
        return self._uploads.claim(thread, text) if self._uploads else prepare(thread, text, ())

    async def steer(
        self, thread: str, turn: str, text: str, *, message_id: str | None = None
    ) -> None:
        """Serialize steering for this turn without waiting for the turn's mutation lock."""
        active = self._running.get(thread)
        if active is None or active.stock != turn:
            raise BindingRefused
        async with active.lock:
            if self._running.get(thread) is not active:
                raise BindingRefused
            user = await self._active(thread)
            await self._execution(thread, user)
            if self._running.get(thread) is not active or self._resolve(thread) != user:
                raise BindingRefused
            self._assignments.turns.check_steer(active.intent, turn)
            batch = self._claim(thread, text, message_id)
            prompt = (
                await active.inputs.enter_async_context(deliver(user, batch))
                if batch.bodies
                else batch.text
            )
            if self._running.get(thread) is not active or self._resolve(thread) != user:
                raise BindingRefused
            operation = self._assignments.reserve_steer(
                active.intent,
                turn,
                message_id,
                input_keys(tuple(references(text))) if batch.bodies else b"",
            )
            if active.proposal:
                active.proposal.discard()
            active.awaiting = operation
            reply = await self._control.call(
                "turn/steer",
                {
                    "threadId": thread,
                    "expectedTurnId": turn,
                    "clientUserMessageId": operation,
                    "input": [{"type": "text", "text": prompt}],
                },
            )
            if reply != {"turnId": turn}:
                raise ProtocolError
            self._assignments.turns.acknowledge_steer(thread, operation)

    async def turn(
        self,
        thread: str,
        text: str,
        *,
        model: str | None = None,
        effort: str | None = None,
        message_id: str | None = None,
        on_started: Callable[[Message], None] | None = None,
        on_item: Callable[[Message], None] | None = None,
    ) -> Message:
        self._checking.discard(thread)
        async with self._mutation(thread):
            user = await self._active(thread)
            return await self._submit(
                user,
                thread,
                text,
                self._choice(thread, model, effort),
                message_id=message_id,
                on_started=on_started,
                on_item=on_item,
            )

    async def start_queued(
        self,
        thread: str,
        key: str | None,
        *,
        on_started: Callable[[Message], None] | None = None,
        on_item: Callable[[Message], None] | None = None,
        stop: asyncio.Event | None = None,
    ) -> Message:
        """Select exactly one revision while idle. An automatic start needs a clean predecessor."""
        lock = self._mutation(thread)
        if lock.locked() or not self._uploads:
            raise BindingRefused
        async with lock:
            user = self._resolve(thread)
            queue = self._assignments.submissions
            item = queue.select(thread, key)
            if self._choice(thread) != item.choice or self._assignments.command_pending(thread):
                raise BindingRefused
            if stop is not None:
                if stop.is_set() or item.scope is None or not queue.ready(item):
                    raise BindingRefused
                self._checking.add(thread)
            try:
                if self._loaded.get(thread) != user.identity:
                    await self._resume(thread, user, item.choice)
                return await self._submit(
                    user,
                    thread,
                    item.text,
                    item.choice,
                    queued=item,
                    stop=stop,
                    on_started=on_started,
                    on_item=on_item,
                )
            finally:
                self._checking.discard(thread)

    async def _submit(
        self,
        user: DomainUser,
        thread: str,
        text: str,
        choice: Choice,
        *,
        message_id: str | None = None,
        queued: Submission | None = None,
        stop: asyncio.Event | None = None,
        on_started: Callable[[Message], None] | None = None,
        on_item: Callable[[Message], None] | None = None,
    ) -> Message:
        self._assignments.turns.check(thread, interactive=True)
        if queued:
            await user.verify()
            await self._empty_stock_queue(thread)
        await self._execution(thread, user)
        batch = self._claim(thread, text, message_id)
        intent = Intent(
            thread,
            user.identity,
            choice,
            "interactive",
            inputs=input_keys(tuple(references(text))) if batch.bodies else b"",
        )
        async with deliver(user, batch) as prompt:
            challenge = await contact.verified(user, thread) if queued else None
            sample = await self._sample(thread, choice)
            if self._resolve(thread) != user or (
                queued and not self._assignments.bound(thread, user.contact_binding, challenge)
            ):
                raise BindingRefused
            if stop is not None and (
                stop.is_set()
                or thread not in self._checking
                or not queued
                or not self._assignments.submissions.ready(queued)
                or not sample
                or not sample.available
                or not sample.current(thread, choice, int(time.time()))
                or sample.scope != queued.scope
            ):
                raise BindingRefused
            params = self._turn_params(user, intent, prompt)
            self._control.check_request("turn/start", params)
            self._assignments.reserve_turn(
                intent, message_id=message_id, sample=sample, queued=queued
            )
            self._checking.discard(thread)
            if queued:
                self._notify_queue(thread)
            report, active = await self._send_turn(
                user,
                intent,
                params,
                on_started=on_started,
                on_item=on_item,
                queued=queued is not None,
            )
        self._finish(active, report)
        return report

    def _finish(self, active: ActiveTurn, report: Message) -> None:
        self._assignments.finish_turn(active.intent, report)
        active.notify("turn/completed", report)
        if self._assignments.submissions.waiting(active.intent.thread):
            self._changed[active.intent.identity].set()

    @staticmethod
    def _turn_params(user: DomainUser, intent: Intent, prompt: str) -> Message:
        thread, choice = intent.thread, intent.choice
        params: Message = {
            "threadId": thread,
            "clientUserMessageId": intent.operation,
            "input": [{"type": "text", "text": prompt}],
            "environments": selection(user),
            **choice.settings(),
            **review.settings(),
        }
        if user.wake_queue:
            params["sandboxPolicy"] = {
                "type": "workspaceWrite",
                "writableRoots": [str(user.wake_queue)],
                "networkAccess": user.network_access,
                "excludeSlashTmp": True,
                "excludeTmpdirEnvVar": True,
            }
        elif user.network_access:
            params["sandboxPolicy"] = {"type": "readOnly", "networkAccess": True}
        return params

    async def _send_turn(
        self,
        user: DomainUser,
        intent: Intent,
        params: Message,
        *,
        on_started: Callable[[Message], None] | None = None,
        on_item: Callable[[Message], None] | None = None,
        queued: bool = False,
    ) -> tuple[Message, ActiveTurn]:
        thread = intent.thread
        try:
            reply = await self._control.call("turn/start", params)
        except Refused:
            self._assignments.refuse_turn(intent)
            raise
        turn = identifier(mapping(reply.get("turn")).get("id"))
        self._assignments.accept_turn(intent, turn)
        if on_started is not None:
            on_started(mapping(reply["turn"]))

        proposal = (
            operations.Proposal(self._assignments, user, thread, self._rules)
            if self._rules
            else None
        )

        effects = False

        def record_effect() -> None:
            nonlocal effects
            if not effects:
                self._assignments.turns.effect(intent)
                effects = True

        def observe(item: Message) -> None:
            if item.get("type") == "userMessage" and item.get("clientId") == active.awaiting:
                active.awaiting = None
            if item.get("type") not in ("userMessage", "agentMessage", "reasoning"):
                record_effect()
            if on_item:
                on_item(item)
            active.notify("item/completed", item)

        async def resource(params: Message) -> Message:
            record_effect()
            if self._rules is None or self._resolve(thread) != user:
                raise ProtocolError
            if params.get("tool") == access.TOOL:
                return await access.answer(user, self._rules, params)
            if params.get("tool") in (workspace.TOOL, workspace.LEASE_TOOL):
                return await workspace.answer(user, self._rules, params)
            if proposal and params.get("tool") in (leased_ssh.TOOL, grant_operations.TOOL):
                if active.awaiting is not None:
                    return {
                        "success": False,
                        "contentItems": [{"type": "inputText", "text": "STEERING_PENDING"}],
                    }
                return proposal.answer(params)
            return await leases.answer(user, self._rules, params)

        async with AsyncExitStack() as inputs:
            active = ActiveTurn(intent, turn, proposal, inputs)
            self._running[thread] = active
            if queued:
                self._notify_queue(thread, turn)
            try:
                completed = await self._control.completed(
                    thread,
                    turn,
                    timeout=None,
                    on_item=observe,
                    on_tool=resource if self._rules is not None else None,
                )
            finally:
                # Refuse late arrivals. Drain any in-flight steer before releasing its inputs.
                del self._running[thread]
                async with active.lock:
                    pass
        if proposal:
            latest = self._assignments.turns.latest(thread)
            if (
                completed["status"] == "completed"
                and latest
                and not latest.stopped
                and active.awaiting is None
            ):
                await proposal.finish(self._control)
            else:
                proposal.discard()
        return completed, active

    async def _deliver_automatic(self, user: DomainUser, intent: Intent, prompt: str) -> None:
        try:
            report, active = await self._send_turn(
                user, intent, self._turn_params(user, intent, prompt)
            )
        except Refused:
            raise BindingRefused from None
        self._finish(active, report)
        if report["status"] != "completed":
            # Keep the durable claim unresolved. Polling must not redispatch it.
            raise BindingRefused

    async def wake(self, thread: str, *, stop: asyncio.Event | None = None) -> bool:
        """One poll on a controller-selected thread. Serialize with interactive work on this thread."""
        async with self._mutation(thread):
            user = self._resolve(thread)
            if self._assignments.submissions.waiting(thread):
                return False
            binding = user.wake_binding
            if not binding:
                raise BindingRefused
            async with self._polls:
                if stop and stop.is_set():
                    return False
                pending = await wakes.query(user, WakeCommand("next"))
            if pending is None or (stop and stop.is_set()):
                return False
            if self._assignments.check_delivery(
                thread, binding, pending.key, int(time.time()), self._daily_limit
            ):
                self._assignments.turns.check(thread, interactive=False)
            choice = self._choice(thread)
            if self._loaded.get(thread) != user.identity:
                await self._resume(thread, user, choice)
            if self._resolve(thread) != user:
                raise BindingRefused
            await self._execution(thread, user)
            if stop and stop.is_set():
                return False
            sample = await self._sample(thread, choice)
            if stop and stop.is_set():
                return False
            if self._assignments.submissions.waiting(thread):
                return False
            claimed = await wakes.query(user, WakeCommand("claim", pending.key))
            now = int(time.time())
            if claimed != pending or not pending.valid(now):
                raise BindingRefused
            if stop and stop.is_set():
                # The owner can present a claimed request again. No stock intent exists.
                return False
            intent = Intent(thread, user.identity, choice, "scheduled", binding, pending.key)
            fresh = self._assignments.reserve_turn(
                intent, now=now, limit=self._daily_limit, sample=sample, expires=pending.expires
            )
            if fresh:
                await self._deliver_automatic(user, intent, wakes.INSTRUCTION)
            if await wakes.query(user, WakeCommand("ack", pending.key)) != pending:
                raise BindingRefused
            return fresh

    async def accept_notification(self, body: bytes) -> bytes:
        """Require the live assignment and duty. Do not wait for a model turn."""
        packet = approval_wakes.dispatch(body, int(time.time()))
        item = packet.notice
        identity, binding, challenge = map(str, (item.recipient, packet.binding, item.route))
        thread = self._assignments.assigned_thread(identity)
        if thread is None or not self._assignments.bound(thread, binding, challenge):
            raise BindingRefused
        user = self._resolve(thread)
        if user.contact_binding != binding:
            raise BindingRefused
        async with self._polls:
            if await contact.verified(user, thread) != challenge:
                raise BindingRefused
            notice = await approval_wakes.resolve(user, packet)
        if self._resolve(thread) != user:
            raise BindingRefused
        if self._assignments.accept_approval(
            thread,
            identity,
            binding,
            challenge,
            notice.key,
            str(item.identifier),
            packet.digest(),
            item.expires,
            int(time.time()),
        ):
            self._changed[identity].set()
        return packet.accepted()

    async def approval_wake(
        self, thread: str, *, stop: asyncio.Event | None = None
    ) -> tuple[bool, bool]:
        """Deliver at most one current request per pass. Return delivery and degraded status."""
        if self._assignments.submissions.waiting(thread):
            return False, False
        user = self._resolve(thread)
        binding = user.contact_binding
        async with self._polls:
            if stop and stop.is_set():
                return False, False
            result = await approval_wakes.poll(user)
        if not result.pending or (stop and stop.is_set()):
            return False, result.degraded
        async with self._mutation(thread):
            if self._resolve(thread) != user:
                raise BindingRefused
            priority = self._assignments.approval_priority(thread, int(time.time()))
            for notice in sorted(result.pending, key=lambda entry: entry.key not in priority):
                if stop and stop.is_set():
                    return False, result.degraded
                prior = self._assignments.deliveries.find(thread, binding, notice.key)
                if prior and prior.disposition:
                    continue
                if not self._assignments.check_delivery(
                    thread, binding, notice.key, int(time.time()), self._daily_limit
                ):
                    continue
                self._assignments.turns.check(thread, interactive=False)
                choice = self._choice(thread)
                if self._loaded.get(thread) != user.identity:
                    await self._resume(thread, user, choice)
                await self._execution(thread, user)
                version = await contact.verified(user, thread)
                if not self._assignments.bound(thread, binding, version):
                    raise BindingRefused
                sample = await self._sample(thread, choice)
                await approval_wakes.confirm(user, notice)
                if self._resolve(thread) != user:
                    raise BindingRefused
                if stop and stop.is_set():
                    return False, result.degraded
                intent = Intent(thread, user.identity, choice, "approval", binding, notice.key)
                if self._assignments.reserve_turn(
                    intent, now=int(time.time()), limit=self._daily_limit, sample=sample
                ):
                    await self._deliver_automatic(user, intent, approval_wakes.prompt(notice))
                    return True, result.degraded
            return False, result.degraded

    async def interrupt_for_replacement(self) -> None:
        """Ask stock once per active turn. No user stop or terminal result is inferred."""
        turns = self._assignments.turns

        async def pause(active: ActiveTurn) -> None:
            thread = active.intent.thread
            async with active.lock:
                if self._running.get(thread) is not active or not turns.request_replacement(
                    active.intent, active.stock
                ):
                    return
                try:
                    reply = await self._control.call(
                        "turn/interrupt", {"threadId": thread, "turnId": active.stock}
                    )
                except (Refused, ProtocolError, TimeoutError):
                    return
                if reply == {}:
                    turns.acknowledge_replacement(active.intent, active.stock)

        await asyncio.gather(*(pause(active) for active in tuple(self._running.values())))

    async def interrupt(self, thread: str, turn: str) -> None:
        """Record a stop even if stock finishes racing the native interrupt."""
        user = self._resolve(thread)
        latest = self._assignments.turns.latest(thread)
        if not latest or latest.intent.identity != user.identity or latest.stock != turn:
            raise BindingRefused
        self._assignments.stop_turn(thread, turn)
        self._checking.discard(thread)
        if latest.state == "accepted" and not latest.stopped:
            reply = await self._control.call(
                "turn/interrupt", {"threadId": thread, "turnId": turn}
            )
            if reply != {}:
                raise ProtocolError

    async def _obligation(self, user: DomainUser, intent: Intent) -> wakes.Request | None:
        if intent.source == "scheduled":
            if not user.wake_binding or user.wake_binding != intent.binding or not intent.request:
                raise BindingRefused
            pending = await wakes.query(user, WakeCommand("next"))
            if not pending or pending.key != intent.request:
                raise BindingRefused
            if await wakes.query(user, WakeCommand("claim", pending.key)) != pending:
                raise BindingRefused
            return pending
        if intent.source == "approval":
            if user.contact_binding != intent.binding:
                raise BindingRefused
            poll = await approval_wakes.poll(user)
            for notice in poll.pending:
                if notice.key == intent.request:
                    await approval_wakes.confirm(user, notice)
                    return None
            raise BindingRefused
        return None

    async def reconcile_delivery(self, thread: str) -> bool:
        """Close only a known terminal wake after expiry or verified removal of its binding."""
        ledger = self._assignments.deliveries
        claim = ledger.find(thread)
        if not claim or claim.source != "scheduled" or ledger.status(claim) != "terminal":
            return False
        user = self._resolve(thread)
        if user.identity != claim.identity:
            raise BindingRefused
        if claim.expires is not None and claim.expires <= int(time.time()):
            return self._assignments.retire_delivery(claim)
        if user.wake_binding == claim.binding:
            return False
        # Only the controller owner's configured binding can establish withdrawal here.
        # Require a current login and contact. An empty or failed queue read proves nothing.
        async with self._polls:
            await user.verify()
            version = await contact.verified(user, thread)
        if self._resolve(thread) != user or not self._assignments.bound(
            thread, user.contact_binding, version
        ):
            raise BindingRefused
        return self._assignments.retire_delivery(claim, withdrawn=True)

    async def continue_once(self, thread: str, stop: asyncio.Event) -> bool:
        """Revalidate a failed turn without replaying its prompt, action or approval."""
        if not self._usage or stop.is_set() or self._assignments.submissions.waiting(thread):
            return False
        failed = self._assignments.turns.latest(thread)
        due = failed.eligible_at() if failed else None
        if failed is None or due is None or due > int(time.time()):
            return False
        intent = failed.intent
        if intent.source != "interactive" and not self._daily_limit:
            self._assignments.turns.observe(failed, "suspended")
            return False
        lock = self._mutation(thread)
        if lock.locked():
            return False
        async with lock:
            if (
                self._assignments.turns.latest(thread) != failed
                or self._assignments.command_pending(thread)
                or stop.is_set()
            ):
                return False
            stage: Observation = "identity"
            try:
                user = self._resolve(thread)
                if intent.identity != user.identity:
                    raise BindingRefused
                stage = "selection"
                if self._choice(thread) != intent.choice:
                    raise BindingRefused
                self._checking.add(thread)
                stage = "access"
                async with self._polls:
                    await user.verify()
                    challenge = await contact.verified(user, thread)
                    if not self._assignments.bound(thread, user.contact_binding, challenge):
                        raise BindingRefused
                if stop.is_set() or thread not in self._checking:
                    return False
                stage = "environment"
                if self._loaded.get(thread) != user.identity:
                    await self._resume(thread, user, intent.choice)
                await self._execution(thread, user)
                stage = "meter"
                sample = await self._sample(thread, intent.choice)
                if stop.is_set() or thread not in self._checking:
                    return False
                if not sample:
                    self._assignments.turns.observe(failed, "meter")
                    return False
                if failed.scope != sample.scope:
                    stage = "scope"
                    raise BindingRefused
                if not sample.available:
                    self._assignments.turns.observe(failed, "allowance")
                    return False
                stage = "obligation"
                async with self._polls:
                    pending = await self._obligation(user, intent)
                stage = "history"
                page = await self._latest(thread)
                if stop.is_set() or thread not in self._checking:
                    return False
                stage = "obligation"
                if (
                    self._resolve(thread) != user
                    or (pending and not pending.valid(int(time.time())))
                    or not self._assignments.bound(thread, user.contact_binding, challenge)
                ):
                    raise BindingRefused
                stage = "reservation"
                successor = self._assignments.reserve_continuation(
                    failed, page, sample, expires=pending.expires if pending else None
                )
            except (BindingRefused, Refused, ProtocolError):
                self._assignments.turns.observe(failed, stage)
                raise
            finally:
                self._checking.discard(thread)
            await self._deliver_automatic(user, successor, wakes.INSTRUCTION)
            if pending and await wakes.query(user, WakeCommand("ack", pending.key)) != pending:
                raise BindingRefused
            return True

    async def watch_wakes(
        self, stop: asyncio.Event, report: Callable[[str, str], None], *, interval: int = 30
    ) -> None:
        """Run with the private controller. Stop after the current exchange drains."""
        if type(interval) is not int or interval < 1:
            raise ValueError
        jobs: dict[str, asyncio.Task[None]] = {}
        shutdown = asyncio.create_task(stop.wait())
        joined = asyncio.create_task(self._joined.wait())
        try:
            while not stop.is_set():
                self._joined.clear()
                for user in self._users.values():
                    if user.identity not in jobs:
                        jobs[user.identity] = asyncio.create_task(
                            self._watch_user(user, stop, report, interval)
                        )
                finished, _ = await asyncio.wait(
                    [*jobs.values(), shutdown, joined], return_when=asyncio.FIRST_COMPLETED
                )
                if finished != {joined}:
                    break
                joined = asyncio.create_task(self._joined.wait())
        finally:
            # Even a broken watcher must not cancel a peer's acknowledged submission.
            stop.set()
            for event in self._changed.values():
                event.set()
            await shutdown
            self._joined.set()
            await joined
            await asyncio.gather(*jobs.values(), return_exceptions=True)
        for job in jobs.values():
            job.result()

    async def _watch_user(
        self,
        user: DomainUser,
        stop: asyncio.Event,
        report: Callable[[str, str], None],
        interval: int,
    ) -> None:
        changed = self._changed[user.identity]
        while not stop.is_set():
            changed.clear()
            thread = self._assignments.assigned_thread(user.identity)
            if thread:
                try:
                    if await self.reconcile_delivery(thread):
                        report(thread, "delivery-retired")
                    elif await self.continue_once(thread, stop):
                        report(thread, "continued")
                except (BindingRefused, Refused, ProtocolError):
                    report(thread, "continuation-refused")
                if stop.is_set():
                    return
                if (
                    self._assignments.submissions.waiting(thread)
                    and not self._mutation(thread).locked()
                ):
                    try:
                        await self.start_queued(thread, None, stop=stop)
                    except (BindingRefused, Refused, ProtocolError, AttachmentRefused):
                        report(thread, "queue-held")
                    else:
                        report(thread, "queued")
                    if stop.is_set():
                        return
                try:
                    delivered, degraded = await self.approval_wake(thread, stop=stop)
                except BindingRefused:
                    report(thread, "approval-refused")
                else:
                    if degraded:
                        report(thread, "approval-refused")
                    if delivered:
                        report(thread, "approval-delivered")
                if not stop.is_set() and user.wake_binding:
                    try:
                        delivered = await self.wake(thread, stop=stop)
                    except BindingRefused:
                        report(thread, "refused")
                    else:
                        if delivered:
                            report(thread, "delivered")
            with suppress(TimeoutError):
                await asyncio.wait_for(changed.wait(), timeout=interval)
