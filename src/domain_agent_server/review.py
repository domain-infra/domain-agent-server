"""App-owned automatic review for eligible stock requests."""

import json

from domain_agent_server.stock import Message, ProtocolError, mapping

POLICY = "on-request"
REVIEWER = "auto_review"


def settings() -> Message:
    return {"approvalPolicy": POLICY, "approvalsReviewer": REVIEWER}


def verify(reply: Message) -> None:
    """Require the effective settings before accepting an assignment or resume."""
    if any(reply.get(key) != value for key, value in settings().items()):
        raise ProtocolError


def proposed(command: str, purpose: str, call: str) -> Message:
    """Describe the exact command to stock without granting a shell or a sandbox exception."""
    return {
        "type": "function_call",
        "namespace": "functions",
        "name": "exec_command",
        "call_id": call,
        "arguments": json.dumps(
            {"cmd": command, "sandbox_permissions": "require_escalated", "justification": purpose},
            separators=(",", ":"),
        ),
    }


def approved(reply: Message, call: str) -> bool:
    assessment = mapping(reply.get("assessment"))
    if (
        reply.keys() - {"callId", "assessment", "usedRootEvidence"}
        or reply.get("callId") != call
        or reply.get("usedRootEvidence", False) is not False
        or set(assessment) != {"outcome", "riskLevel", "userAuthorization", "rationale"}
        or assessment["outcome"] not in ("allow", "deny")
        or assessment["riskLevel"] not in ("low", "medium", "high", "critical")
        or assessment["userAuthorization"] not in ("unknown", "low", "medium", "high")
        or not isinstance(assessment["rationale"], str)
        or not assessment["rationale"].strip()
    ):
        raise ProtocolError
    return assessment["outcome"] == "allow"
