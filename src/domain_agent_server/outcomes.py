"""Project stock turn outcomes without exposing or interpreting provider text."""

from domain_agent_server.stock import Message, ProtocolError, mapping

# Only these unit variants carry public meaning. A category never authorizes a retry.
_REASONS = {
    "usageLimitExceeded": "USAGE_LIMIT_EXCEEDED",
    "sessionBudgetExceeded": "SESSION_BUDGET_EXCEEDED",
    "apiKeySpendLimitExceeded": "SPEND_LIMIT_EXCEEDED",
    "projectSpendLimitExceeded": "SPEND_LIMIT_EXCEEDED",
    "organizationSpendLimitExceeded": "SPEND_LIMIT_EXCEEDED",
    "rateLimitExceeded": "RATE_LIMIT_EXCEEDED",
    "flexUnavailable": "CAPACITY_UNAVAILABLE",
    "serverOverloaded": "CAPACITY_UNAVAILABLE",
    "policyCapacityUnavailable": "POLICY_CAPACITY_UNAVAILABLE",
    "cyberPolicy": "POLICY_REFUSED",
    "bioPolicy": "POLICY_REFUSED",
    "misalignmentPolicyViolation": "POLICY_REFUSED",
    "tooManyDenials": "POLICY_REFUSED",
    "inferenceHookDenied": "POLICY_REFUSED",
    "contextWindowExceeded": "CONTEXT_WINDOW_EXCEEDED",
    "internalServerError": "INTERNAL_SERVER_ERROR",
    "modelNotFound": "MODEL_UNAVAILABLE",
    "unauthorized": "UNAUTHORIZED",
    "badRequest": "REQUEST_REFUSED",
    "threadRollbackFailed": "ROLLBACK_FAILED",
    "sandboxError": "SANDBOX_ERROR",
    "other": "TURN_FAILED",
}


def public_reason(code: str) -> str:
    return _REASONS.get(code, "TURN_FAILED")


def public_error(turn: Message) -> Message | None:
    """Use the same fixed vocabulary on a live result and every history page."""
    status = turn.get("status")
    if status in ("completed", "interrupted", "inProgress"):
        return None
    if status != "failed":
        raise ProtocolError
    error = mapping(turn.get("error"))
    if not isinstance(error.get("message"), str):
        raise ProtocolError
    code = error.get("codexErrorInfo")
    if not isinstance(code, str) or code not in _REASONS:
        code = "other"
    return {"message": public_reason(code), "codexErrorInfo": code, "additionalDetails": None}


def terminal(turn: Message) -> Message:
    """A terminal failure is a result. Contradictory or unfinished frames are not."""
    if turn.get("status") == "inProgress" or (
        turn.get("status") != "failed" and turn.get("error") is not None
    ):
        raise ProtocolError
    return {**turn, "error": public_error(turn)}
