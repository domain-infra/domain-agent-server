"""One proposed owner operation. Review it on the originating thread after the turn."""

import json
from dataclasses import dataclass
from uuid import uuid4

from domain_agent_server import grant_operations, leased_ssh, leases, review
from domain_agent_server.assignments import Assignments, identifier
from domain_agent_server.binding import (
    BindingRefused,
    DomainUser,
    GrantOperation,
    OwnerRefused,
    reference,
)
from domain_agent_server.files import FileRefused, admitted
from domain_agent_server.lease_command import LeaseCommand
from domain_agent_server.login import Action
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Channel, Refused
from domain_agent_server.stock import Message, ProtocolError, mapping


@dataclass
class Proposal:
    db: Assignments
    user: DomainUser
    thread: str
    rules: Redactor
    _pending: tuple[str, Action | GrantOperation] | None = None

    def _response(self, state: str, result: bool | None = None) -> Message:
        data: Message = {"state": state}
        if result is not None:
            data["result"] = result
        text = admitted(
            json.dumps(data, separators=(",", ":")).encode("ascii"), self.rules
        ).decode("ascii")
        return {"success": True, "contentItems": [{"type": "inputText", "text": text}]}

    def answer(self, params: Message) -> Message:
        tool = params.get("tool")
        if (
            tool not in (leased_ssh.TOOL, grant_operations.TOOL)
            or params.get("namespace") is not None
        ):
            raise ProtocolError
        try:
            route = self.user.ssh_lease
            args = mapping(params.get("arguments"))
            key = reference(args.get("id"))
            if tool == leased_ssh.TOOL and route is None:
                raise BindingRefused
            if args == {"action": "status", "id": key}:
                if self._pending and key == self._pending[0]:
                    return self._response("pending")
                return self._response(*self.db.ssh_status(self.thread, self.user.identity, key))
            if self._pending is not None:
                raise BindingRefused
            action: Action | GrantOperation
            if tool == grant_operations.TOOL:
                action = GrantOperation.parse(args)
                action.command()
            else:
                name = args.get("operation")
                if (
                    route is None
                    or set(args) != {"action", "id", "lease", "resource", "operation"}
                    or args["action"] != "submit"
                    or args["resource"] != route.resource
                    or not isinstance(name, str)
                ):
                    raise BindingRefused
                action = Action(identifier(args["lease"]), name)
                action.command(route)
            response = self._response("pending")
            self.db.reserve_ssh(self.thread, self.user.identity, key, action.lease)
            self._pending = key, action
            return response
        except (ProtocolError, BindingRefused, ValueError, FileRefused):
            return {
                "success": False,
                "contentItems": [
                    {
                        "type": "inputText",
                        "text": "SSH_UNAVAILABLE"
                        if tool == leased_ssh.TOOL
                        else "OPERATION_UNAVAILABLE",
                    }
                ],
            }

    def discard(self) -> None:
        """No review or dispatch was attempted for this abandoned proposal."""
        if self._pending is not None:
            key, _ = self._pending
            self._pending = None
            self.db.finish_ssh(self.thread, self.user.identity, key, "unavailable")

    async def finish(self, channel: Channel) -> None:
        """Never recover a pending operation. A lost execution reply leaves an uncertain receipt."""
        if self._pending is None:
            return
        key, action = self._pending
        self._pending = None
        identity = self.user.identity
        if self.db.lookup(self.thread) != identity:
            raise BindingRefused
        call = str(uuid4())
        if isinstance(action, GrantOperation):
            command = action.command()
            purpose = grant_operations.purpose(action)
        else:
            route = self.user.ssh_lease
            if route is None:
                raise BindingRefused
            purpose = (
                f"Leased SSH operation on {route.resource}. "
                + dict(route.operations)[action.operation]
            )
            command = action.command(route)
        request = review.proposed(command, purpose, call)
        try:
            admitted(purpose.encode("utf-8"), self.rules)
            admitted(command.encode("ascii"), self.rules)
            response = await channel.call(
                "thread/guardianReview", {"threadId": self.thread, "toolCall": request}
            )
            allowed = review.approved(response, call)
        except (Refused, ProtocolError, OSError, TimeoutError, FileRefused, UnicodeError):
            self.db.finish_ssh(self.thread, identity, key, "review_failed")
            return
        if not allowed:
            self.db.finish_ssh(self.thread, identity, key, "denied")
            return
        try:
            if isinstance(action, GrantOperation):
                await grant_operations.require_active(self.user, action)
            else:
                route = self.user.ssh_lease
                if route is None:
                    raise BindingRefused
                status = await leases.query(
                    self.user, LeaseCommand("status", route.resource, action.lease)
                )
                if status["state"] != "active":
                    raise BindingRefused
            if self.db.lookup(self.thread) != identity:
                raise BindingRefused
        except (BindingRefused, ProtocolError, OSError, TimeoutError, ValueError):
            self.db.finish_ssh(self.thread, identity, key, "unavailable")
            return
        try:
            result = (
                await grant_operations.execute(self.user, action)
                if isinstance(action, GrantOperation)
                else await leased_ssh.execute(self.user, action)
            )
        except OwnerRefused:
            self.db.finish_ssh(self.thread, identity, key, "unavailable")
            return
        except (BindingRefused, ProtocolError, OSError, TimeoutError, ValueError):
            return
        self.db.finish_ssh(self.thread, identity, key, "completed", result)
