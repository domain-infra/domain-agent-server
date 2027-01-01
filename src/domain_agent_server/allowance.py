"""Private, direct reads of ordinary included usage for supervised turns."""

import hashlib
import json
import time
from collections.abc import Mapping
from dataclasses import dataclass, field

from domain_agent_server.binding import BindingRefused
from domain_agent_server.models import Choice
from domain_agent_server.server import Channel, Refused
from domain_agent_server.stock import ProtocolError, mapping

FRESH_SECONDS = 15


def _id(value: object) -> str:
    if (
        not isinstance(value, str)
        or not value.isprintable()
        or not value
        or value.strip() != value
    ):
        raise BindingRefused
    return value


def _expiry(value: object, bucket: str, now: int) -> int:
    snapshot = mapping(value)
    if (
        snapshot.get("limitId") != bucket
        or snapshot.get("rateLimitReachedType") is not None
        or (
            snapshot.get("spendControlReached") is not None
            and snapshot.get("spendControlReached") is not False
        )
    ):
        raise BindingRefused
    windows = [
        mapping(snapshot[k]) for k in ("primary", "secondary") if snapshot.get(k) is not None
    ]
    if not windows:
        raise BindingRefused
    expiry = now + FRESH_SECONDS
    for window in windows:
        used = window.get("usedPercent")
        reset = window.get("resetsAt")
        if type(used) is not int or not 0 <= used < 100:
            raise BindingRefused
        if reset is not None:
            if type(reset) is not int or reset <= now:
                raise BindingRefused
            expiry = min(expiry, reset)
    return expiry


@dataclass(frozen=True)
class Sample:
    """Only the scope digest survives dispatch. Always obtain a new read after failure."""

    thread: str
    choice: Choice
    scope: bytes = field(repr=False)
    sampled: int
    expires: int
    available: bool

    def current(self, thread: str, choice: Choice, now: int) -> bool:
        return (
            self.thread == thread
            and self.choice == choice
            and self.sampled <= now < self.expires
            and self.expires <= self.sampled + FRESH_SECONDS
        )


class Usage:
    """The owner supplies model-to-meter mappings when stock reports multiple buckets."""

    def __init__(self, channel: Channel, meters: Mapping[str, str]):
        self._channel = channel
        self._meters = {_id(k): _id(v) for k, v in meters.items()}

    async def _user(self) -> str:
        reply = await self._channel.call("account/read", {"refreshToken": False})
        if mapping(reply.get("account")).get("type") != "chatgpt":
            raise BindingRefused
        return _id(reply.get("userId"))

    async def read(self, thread: str, choice: Choice) -> Sample | None:
        """Do not use a rolling event, reset prediction, credit balance or cached pass."""
        sampled = int(time.time())
        try:
            user = await self._user()
            reply = await self._channel.call(
                "account/rateLimits/read",
                {
                    "threadId": thread,
                    "excludeResetCreditDetails": True,
                    "supportsLunaReserve": False,
                },
            )
            # On the pinned release this field is present only for a matching
            # active account and user. Check for a login change around the read too.
            if type(reply.get("ordinaryUsageAllowed")) is not bool or await self._user() != user:
                return None
            account = _id(reply.get("accountId"))
            primary = mapping(reply.get("rateLimits"))
            buckets = mapping(reply.get("rateLimitsByLimitId"))
            bucket = self._meters.get(choice.model)
            if bucket is None:
                if buckets.keys() != {"codex"}:
                    return None
                bucket = "codex"
            ordinary = mapping(buckets.get("codex"))
            selected = mapping(buckets.get(bucket))
            if (
                primary.get("limitId") != "codex"
                or ordinary.get("limitId") != "codex"
                or selected.get("limitId") != bucket
            ):
                return None
            available = (
                reply["ordinaryUsageAllowed"] is True and reply.get("rateLimitUpsell") is None
            )
            try:
                expires = min(
                    _expiry(primary, "codex", sampled),
                    _expiry(ordinary, "codex", sampled),
                    _expiry(selected, bucket, sampled),
                )
            except BindingRefused:
                # Depletion can already be visible before the first human submission.
                # Capture identity for that submission, never permission to continue.
                expires = sampled + FRESH_SECONDS
                available = False
            scope = hashlib.sha256(
                json.dumps(["chatgpt", user, account, bucket], separators=(",", ":")).encode()
            ).digest()
            proof = Sample(thread, choice, scope, sampled, expires, available)
            return proof if proof.current(thread, choice, int(time.time())) else None
        except (BindingRefused, ProtocolError, Refused):
            return None
