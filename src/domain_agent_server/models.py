"""Stock model choices for one initialized app-server and client authority."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from typing import cast

from domain_agent_server.binding import BindingRefused
from domain_agent_server.server import Channel, catalog
from domain_agent_server.stock import Message, ProtocolError, mapping


@dataclass(frozen=True)
class Choice:
    model: str
    effort: str

    def settings(self) -> Message:
        return {"model": self.model, "effort": self.effort}

    def startup(self) -> Message:
        return {"model": self.model, "config": {"model_reasoning_effort": self.effort}}


def _name(value: object) -> str:
    if not isinstance(value, str) or not value or len(value) > 256 or not value.isprintable():
        raise ProtocolError
    return value


class Catalog:
    """Snapshot before admitting clients so picker reads never wait on a busy turn."""

    @classmethod
    async def read(cls, channel: Channel) -> Catalog:
        return cls(await catalog(channel, hidden=True))

    def __init__(self, records: list[Message]):
        self._all = deepcopy(records)
        self._visible: list[Message] = []
        self._efforts: dict[str, set[str]] = {}
        self._defaults: dict[str, str] = {}
        defaults: list[str] = []
        ids: set[str] = set()
        for record in self._all:
            key = _name(record.get("id"))
            model = _name(record.get("model"))
            levels = record.get("supportedReasoningEfforts")
            if (
                key in ids
                or model in self._efforts
                or not isinstance(levels, list)
                or type(record.get("hidden")) is not bool
                or type(record.get("isDefault")) is not bool
            ):
                raise ProtocolError
            ids.add(key)
            self._efforts[model] = {
                _name(mapping(level).get("reasoningEffort"))
                for level in cast(list[object], levels)
            }
            default = _name(record.get("defaultReasoningEffort"))
            if default not in self._efforts[model]:
                raise ProtocolError
            self._defaults[model] = default
            if not record["hidden"]:
                self._visible.append(record)
                if record["isDefault"]:
                    defaults.append(model)
        if len(defaults) != 1:
            raise ProtocolError
        self.default = Choice(defaults[0], self._defaults[defaults[0]])

    def choice(
        self, current: Choice | None = None, *, model: object = None, effort: object = None
    ) -> Choice:
        base = current or self.default
        name = base.model if model is None else model
        if not isinstance(name, str) or name not in self._efforts:
            raise BindingRefused
        if effort is None:
            effort = base.effort if name == base.model else self._defaults[name]
        if not isinstance(effort, str) or effort not in self._efforts[name]:
            raise BindingRefused
        return Choice(name, effort)

    def page(self, params: Message) -> Message:
        """Respond to model/list on the configured provider. Preserve stock record fields."""
        hidden = params.get("includeHidden")
        cursor = params.get("cursor")
        limit = params.get("limit")
        if (
            params.keys() - {"includeHidden", "limit", "cursor", "modelProvider"}
            or params.get("modelProvider") not in (None, "openai")
            or (hidden is not None and type(hidden) is not bool)
            or (limit is not None and (type(limit) is not int or limit < 0))
        ):
            raise BindingRefused
        records = self._all if hidden else self._visible
        prefix = "all/" if hidden else "visible/"
        start = 0
        if cursor is not None:
            for index, record in enumerate(records):
                if cursor == prefix + str(record["id"]):
                    start = index
                    break
            else:
                raise BindingRefused
        stop = start + (len(records) if limit is None else max(1, limit))
        next_cursor = prefix + str(records[stop]["id"]) if stop < len(records) else None
        return {"data": deepcopy(records[start:stop]), "nextCursor": next_cursor}
