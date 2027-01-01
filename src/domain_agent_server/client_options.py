"""Bounded presentation options for native clients. No host paths or policy pass through."""

from dataclasses import dataclass
from typing import cast

from domain_agent_server.assignments import identifier
from domain_agent_server.binding import BindingRefused
from domain_agent_server.server import CLIENT_HOME
from domain_agent_server.stock import Message, mapping

SOURCES = frozenset(
    {
        "cli",
        "vscode",
        "exec",
        "appServer",
        "subAgent",
        "subAgentReview",
        "subAgentCompact",
        "subAgentThreadSpawn",
        "subAgentOther",
        "unknown",
    }
)
FEATURES = ("features.concurrent_reasoning_summaries", "features.realtime_conversation")
POLICY = ("cwd", "approvalPolicy", "approvalsReviewer")


def only(params: Message, *allowed: str) -> None:
    if any(value is not None and key not in allowed for key, value in params.items()):
        raise BindingRefused


def _text(value: object, limit: int = 256) -> str:
    if not isinstance(value, str) or not value or len(value) > limit or not value.isprintable():
        raise BindingRefused
    return value


def _array(value: object, limit: int) -> list[object]:
    if not isinstance(value, list) or len(cast(list[object], value)) > limit:
        raise BindingRefused
    return cast(list[object], value)


def _policy(params: Message) -> None:
    if (
        params.get("cwd") not in (None, CLIENT_HOME)
        or params.get("approvalPolicy") not in (None, "never", "on-request")
        or params.get("approvalsReviewer")
        not in (None, "user", "auto_review", "guardian_subagent")
    ):
        raise BindingRefused


def _sandbox(value: object, *, turn: bool) -> None:
    # Validate the shape only. Discard even well-formed network and root preferences.
    data = mapping(value)
    if turn:
        if data.get("type") == "readOnly":
            keys = ("networkAccess",)
        elif data.get("type") == "workspaceWrite":
            keys = ("networkAccess", "excludeSlashTmp", "excludeTmpdirEnvVar", "writableRoots")
        else:
            raise BindingRefused
        data = {k: v for k, v in data.items() if k != "type"}
    else:
        keys = ("network_access", "exclude_slash_tmp", "exclude_tmpdir_env_var", "writable_roots")
    for key, item in data.items():
        if key not in keys:
            raise BindingRefused
        if key in ("writable_roots", "writableRoots"):
            for root in _array(item, 16):
                _text(root, 4096)
        elif type(item) is not bool:
            raise BindingRefused


def selection(params: Message) -> tuple[str | None, str | None]:
    model = params.get("model")
    effort = params.get("effort")
    config = mapping(params["config"]) if params.get("config") is not None else {}
    if config.keys() - {"model_reasoning_effort", "sandbox_workspace_write", *FEATURES}:
        raise BindingRefused
    if "sandbox_workspace_write" in config:
        _sandbox(config["sandbox_workspace_write"], turn=False)
    if any(key in config and type(config[key]) is not bool for key in FEATURES):
        raise BindingRefused
    if config.get("model_reasoning_effort") is not None:
        if effort is not None and effort != config["model_reasoning_effort"]:
            raise BindingRefused
        effort = config["model_reasoning_effort"]
    if (model is not None and not isinstance(model, str)) or (
        effort is not None and not isinstance(effort, str)
    ):
        raise BindingRefused
    return model, effort


def input_text(params: Message) -> str:
    entries = _array(params.get("input"), 1)
    if len(entries) != 1:
        raise BindingRefused
    entry = mapping(entries[0])
    only(entry, "type", "text", "text_elements")
    text = entry.get("text")
    if (
        entry.get("type") != "text"
        or not isinstance(text, str)
        or not text
        or entry.get("text_elements") not in (None, [])
    ):
        raise BindingRefused
    return text


def message_id(params: Message) -> str | None:
    only(
        params,
        *POLICY,
        "threadId",
        "input",
        "model",
        "effort",
        "sandboxPolicy",
        "clientUserMessageId",
        "summary",
        "turnTrigger",
    )
    _policy(params)
    if params.get("sandboxPolicy") is not None:
        _sandbox(params["sandboxPolicy"], turn=True)
    if params.get("summary") not in (None, "auto", "concise", "detailed", "none"):
        raise BindingRefused
    if params.get("turnTrigger") is not None:
        _text(params["turnTrigger"])
    return client_message_id(params)


def client_message_id(params: Message) -> str | None:
    value = params.get("clientUserMessageId")
    return _text(value) if value is not None else None


def _page(params: Message, *, anchor: bool = False) -> Message:
    page: Message = {}
    limit = params.get("limit")
    if limit is not None and (type(limit) is not int or limit < 0):
        raise BindingRefused
    page["limit"] = 32 if limit is None else min(32, max(limit, 1))
    direction = params.get("sortDirection")
    if direction is not None:
        if direction not in ("asc", "desc"):
            raise BindingRefused
        page["sortDirection"] = direction
    cursor = params.get("cursor")
    if anchor and isinstance(cursor, dict):
        position = cast(Message, cursor)
        if position.keys() != {"type", "itemId"} or position["type"] != "item":
            raise BindingRefused
        page["cursor"] = {"type": "item", "itemId": _text(position["itemId"])}
    elif cursor is not None:
        page["cursor"] = _text(cursor, 1024)
    return page


def listing(params: Message) -> Message:
    only(
        params,
        "cursor",
        "limit",
        "archived",
        "cwd",
        "sortDirection",
        "sortKey",
        "sourceKinds",
        "modelProviders",
        "useStateDbOnly",
    )
    if params.get("archived") is not None and params["archived"] is not False:
        raise BindingRefused
    if params.get("cwd") not in (None, CLIENT_HOME):
        raise BindingRefused
    page = _page(params)
    page["archived"] = False
    if params.get("sortKey") is not None:
        if params["sortKey"] not in ("created_at", "updated_at", "recency_at"):
            raise BindingRefused
        page["sortKey"] = params["sortKey"]
    if params.get("useStateDbOnly") is not None:
        if type(params["useStateDbOnly"]) is not bool:
            raise BindingRefused
        page["useStateDbOnly"] = params["useStateDbOnly"]
    for key in ("sourceKinds", "modelProviders"):
        if params.get(key) is not None:
            values = [_text(v, 128) for v in _array(params[key], 128)]
            if key == "sourceKinds" and set(values) - SOURCES:
                raise BindingRefused
            page[key] = values
    return page


def turns(params: Message, *, initial: bool = False) -> Message:
    only(
        params, "limit", "sortDirection", "itemsView", *(() if initial else ("threadId", "cursor"))
    )
    page = _page(params)
    view = params.get("itemsView")
    if view is not None:
        if view not in ("notLoaded", "summary", "full"):
            raise BindingRefused
        page["itemsView"] = view
    return page


def items(params: Message) -> Message:
    only(params, "threadId", "turnId", "cursor", "limit", "sortDirection", "deferOutput")
    if params.get("deferOutput") is not None and type(params["deferOutput"]) is not bool:
        raise BindingRefused
    # Retrieve complete output so every displayed item goes through the same redactor.
    page = _page(params, anchor=params.get("turnId") is not None)
    if params.get("turnId") is not None:
        page["turnId"] = identifier(params["turnId"])
    return page


@dataclass(frozen=True)
class History:
    mode: str | None = None
    exclude: bool = False
    initial: Message | None = None

    def options(self) -> Message:
        result: Message = {}
        if self.mode is not None:
            result["historyMode"] = self.mode
        if self.exclude:
            result["excludeTurns"] = True
        if self.initial is not None:
            result["initialTurnsPage"] = self.initial
        return result


def opening(method: str, params: Message) -> History:
    common = (*POLICY, "model", "config", "sandbox", "modelProvider")
    if method == "thread/start":
        only(
            params,
            *common,
            "dynamicTools",
            "historyMode",
            "threadSource",
            "ephemeral",
            "experimentalRawEvents",
            "allowProviderModelFallback",
        )
    elif method == "thread/fork":
        only(params, *common, "threadId", "excludeTurns", "threadSource", "ephemeral")
    else:
        only(params, *common, "threadId", "excludeTurns", "initialTurnsPage")
    _policy(params)
    if (
        params.get("sandbox") not in (None, "read-only", "workspace-write")
        or params.get("modelProvider") not in (None, "openai")
        or params.get("dynamicTools") not in (None, [])
        or any(
            params.get(key) is not None and params[key] is not False
            for key in ("ephemeral", "experimentalRawEvents", "allowProviderModelFallback")
        )
    ):
        raise BindingRefused
    if params.get("threadSource") is not None:
        _text(params["threadSource"])
    mode = params.get("historyMode")
    if mode is not None and (not isinstance(mode, str) or mode not in ("legacy", "paginated")):
        raise BindingRefused
    exclude = params.get("excludeTurns", False)
    if type(exclude) is not bool:
        raise BindingRefused
    initial = params.get("initialTurnsPage")
    return History(
        mode, exclude, turns(mapping(initial), initial=True) if initial is not None else None
    )
