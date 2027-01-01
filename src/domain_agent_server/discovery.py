"""Project native startup metadata without exposing account identifiers or host files."""

from domain_agent_server.binding import BindingRefused
from domain_agent_server.server import CLIENT_HOME, Channel
from domain_agent_server.stock import Message, mapping

LISTS = frozenset(
    {"thread/attachment/list", "thread/backgroundTerminals/list", "thread/queue/list"}
)
DIRECTORIES = (CLIENT_HOME, CLIENT_HOME + "/.codex")
# Stock PlanType is an enum. Never publish an arbitrary account string.
_PLANS = frozenset(
    [
        "free",
        "go",
        "plus",
        "pro",
        "prolite",
        "promax",
        "team",
        "self_serve_business_prolite",
        "self_serve_business_usage_based",
        "business",
        "ent26",
        "hc_consumption",
        "law",
        "finserv",
        "enterprise_cbp_automation",
        "enterprise_cbp_usage_based",
        "enterprise",
        "edu",
        "edu_plus",
        "edu_pro",
        "sci",
        "sci_plus",
        "unknown",
    ]
)


def directory(method: str, params: Message) -> Message:
    path = params.get("path")
    if params.keys() != {"path"} or path not in DIRECTORIES:
        raise BindingRefused
    if method == "fs/getMetadata":
        return {
            "createdAtMs": 0,
            "modifiedAtMs": 0,
            "isDirectory": True,
            "isFile": False,
            "isSymlink": False,
            "sizeBytes": 0,
        }
    if method == "fs/readDirectory":
        return {
            "entries": [{"fileName": ".codex", "isDirectory": True, "isFile": False}]
            if path == CLIENT_HOME
            else []
        }
    raise BindingRefused


def _account(value: object) -> Message | None:
    if value is None:
        return None
    record = mapping(value)
    kind = record.get("type")
    if kind in ("apiKey", "gcp") and record.keys() == {"type"}:
        return {"type": kind}
    if (
        kind == "amazonBedrock"
        and not record.keys() - {"type", "usesCodexManagedCredentials"}
        and type(record.get("usesCodexManagedCredentials", False)) is bool
    ):
        return record.copy()
    if kind == "chatgpt" and not record.keys() - {"type", "email", "workspaceName", "planType"}:
        plan = record.get("planType")
        if isinstance(plan, str) and plan in _PLANS:
            return {"type": "chatgpt", "planType": plan, "email": None}
    raise BindingRefused


async def account(channel: Channel, params: Message) -> Message:
    if params.keys() - {"refreshToken"} or params.get("refreshToken", False) is not False:
        raise BindingRefused
    result = await channel.call("account/read", {"refreshToken": False})
    required = result.get("requiresOpenaiAuth")
    if type(required) is not bool or result.keys() - {
        "account",
        "requiresOpenaiAuth",
        "workspaceRouting",
        "userId",
    }:
        raise BindingRefused
    return {"account": _account(result.get("account")), "requiresOpenaiAuth": required}


async def empty_list(channel: Channel, thread: str, method: str, params: Message) -> Message:
    """These stock side channels are not used for controller uploads or commands."""
    limit = params.get("limit")
    if (
        method not in LISTS
        or params.keys() - {"threadId", "cursor", "limit"}
        or params.get("cursor") is not None
        or (limit is not None and (type(limit) is not int or not 1 <= limit <= 128))
    ):
        raise BindingRefused
    result = await channel.call(method, {"threadId": thread, "limit": limit or 32})
    if (
        result.keys() - {"data", "nextCursor"}
        or result.get("data") != []
        or result.get("nextCursor") is not None
    ):
        raise BindingRefused
    return {"data": [], "nextCursor": None}
