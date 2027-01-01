"""Per-authority native preferences. Stock files and execution policy stay private."""

import hashlib
import json
import sqlite3
from typing import cast

from domain_agent_server import review
from domain_agent_server.binding import BindingRefused
from domain_agent_server.models import Catalog, Choice
from domain_agent_server.server import CLIENT_HOME
from domain_agent_server.state import transaction
from domain_agent_server.stock import Message, mapping

METHODS = frozenset(
    {"config/read", "configRequirements/read", "config/value/write", "config/batchWrite"}
)
_PATH = CLIENT_HOME + "/.codex/config.toml"
_USER = {"type": "user", "file": _PATH}
_FLAGS = {"type": "sessionFlags"}
_POLICY = {
    "approval_policy": review.POLICY,
    "approvals_reviewer": review.REVIEWER,
    "sandbox_mode": "read-only",
}
_OPTIONS = {
    "approval_policy": ("never", "on-request"),
    "approvals_reviewer": ("user", "auto_review", "guardian_subagent"),
    "sandbox_mode": ("read-only", "workspace-write", "danger-full-access"),
}
_EFFORT = "model_reasoning_effort"
_KEYS = frozenset({"model", _EFFORT, *_OPTIONS})
_FIELDS = frozenset({"keyPath", "value", "mergeStrategy"})


def _version(values: dict[str, str]) -> str:
    return hashlib.sha256(json.dumps(values, sort_keys=True).encode()).hexdigest()


def _edits(method: str, params: Message) -> Message:
    if params.get("filePath") not in (None, _PATH):
        raise BindingRefused
    extra = frozenset(params.keys() - {"filePath", "expectedVersion"})
    if method == "config/value/write" and extra == _FIELDS:
        items = [{key: params[key] for key in _FIELDS}]
    elif method == "config/batchWrite" and not extra - {"edits", "reloadUserConfig"}:
        raw = params.get("edits")
        if (
            type(params.get("reloadUserConfig", False)) is not bool
            or not isinstance(raw, list)
            or not 1 <= len(cast(list[object], raw)) <= len(_KEYS)
        ):
            raise BindingRefused
        items = [mapping(item) for item in cast(list[object], raw)]
    else:
        raise BindingRefused
    updates: Message = {}
    for edit in items:
        key = edit.get("keyPath")
        value = edit.get("value")
        if (
            edit.keys() != _FIELDS
            or edit["mergeStrategy"] not in ("replace", "upsert")
            or not isinstance(key, str)
            or key not in _KEYS
            or key in updates
            or (
                value is not None
                and (
                    not isinstance(value, str) or (key in _OPTIONS and value not in _OPTIONS[key])
                )
            )
        ):
            raise BindingRefused
        updates[key] = value
    return updates


class Preferences:
    """A single versioned layer shares the controller's bounded assignment database."""

    def __init__(self, db: sqlite3.Connection):
        self._db = db
        db.execute("""CREATE TABLE IF NOT EXISTS preferences (
            singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
            settings TEXT NOT NULL CHECK(length(settings) <= 4096)
        ) STRICT""")

    def _saved(self) -> dict[str, str]:
        row = self._db.execute("SELECT settings FROM preferences WHERE singleton=1").fetchone()
        if row is None:
            return {}
        values = mapping(json.loads(row[0]))
        if values.keys() - _KEYS or any(
            not isinstance(v, str) or (k in _OPTIONS and v not in _OPTIONS[k])
            for k, v in values.items()
        ):
            raise BindingRefused
        return cast(dict[str, str], values)

    @staticmethod
    def _current(models: Catalog, values: dict[str, str]) -> Choice:
        try:
            return models.choice(model=values.get("model"), effort=values.get(_EFFORT))
        except BindingRefused:
            # A catalog refresh can retire a preference. Never rewrite a thread.
            try:
                return models.choice(model=values.get("model"))
            except BindingRefused:
                return models.default

    def default(self, models: Catalog) -> Choice:
        return self._current(models, self._saved())

    def request(self, models: Catalog, method: str, params: Message) -> Message:
        if method == "configRequirements/read":
            if params:
                raise BindingRefused
            return {
                "requirements": {
                    "allowedApprovalPolicies": [_POLICY["approval_policy"]],
                    "allowedApprovalsReviewers": [_POLICY["approvals_reviewer"]],
                    "allowedSandboxModes": [_POLICY["sandbox_mode"]],
                }
            }
        if method == "config/read":
            if (
                params.keys() - {"includeLayers", "cwd"}
                or params.get("cwd") not in (None, CLIENT_HOME)
                or type(params.get("includeLayers", False)) is not bool
            ):
                raise BindingRefused
            saved = self._saved()
            choice = self._current(models, saved)
            user = {"name": _USER.copy(), "version": _version(saved)}
            flags = {"name": _FLAGS.copy(), "version": _version(_POLICY)}
            origins = dict.fromkeys(saved, user)
            origins.update(dict.fromkeys(_POLICY, flags))
            return {
                "config": {"model": choice.model, _EFFORT: choice.effort, **_POLICY},
                "origins": origins,
                "layers": [{**flags, "config": _POLICY.copy()}, {**user, "config": saved}]
                if params.get("includeLayers")
                else None,
            }
        updates = _edits(method, params)
        with transaction(self._db):
            saved = self._saved()
            if params.get("expectedVersion") not in (None, _version(saved)):
                raise BindingRefused
            if "model" in updates and (
                updates["model"] is None
                or updates["model"] != saved.get("model", models.default.model)
            ):
                saved.pop(_EFFORT, None)
            for key, value in updates.items():
                if isinstance(value, str):
                    saved[key] = value
                else:
                    saved.pop(key, None)
            models.choice(model=saved.get("model"), effort=saved.get(_EFFORT))
            self._db.execute(
                "INSERT OR REPLACE INTO preferences VALUES(1,?)",
                (json.dumps(saved, ensure_ascii=False),),
            )
        result: Message = {"status": "ok", "filePath": _PATH, "version": _version(saved)}
        for key in _POLICY:
            if key in updates and key in saved and saved[key] != _POLICY[key]:
                result.update(
                    status="okOverridden",
                    overriddenMetadata={
                        "message": "Execution policy is controlled by the app.",
                        "effectiveValue": _POLICY[key],
                        "overridingLayer": {"name": _FLAGS.copy(), "version": _version(_POLICY)},
                    },
                )
                break
        return result
