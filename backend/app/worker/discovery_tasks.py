"""Celery task wrapper for broker-delivered source discovery claims.

Top-level imports are limited to stdlib and the lightweight Celery application.
The process context, database module, domain services, and boundary exception
type are imported inside the task invocation in the worker child.  The task
never logs raw request args/kwargs or claim tokens, never retries, and returns
only a sanitized JSON-safe summary (or ``None``).
"""

from __future__ import annotations

import logging
import uuid
from typing import Any, Optional

from app.worker.celery_app import DISCOVERY_DISPATCH_TASK_NAME, celery_app


logger = logging.getLogger(__name__)

_ALLOWED_STATUSES = frozenset({"completed", "partial", "failed", "skipped"})

# Fixed sanitized result tokens mirrored from the worker boundary.  Any other
# summary error value is replaced with the deterministic fallback token.
_SAFE_RESULT_TOKENS = frozenset(
    {
        "AcquisitionFailed",
        "AcquisitionTimeout",
        "AllPostingsFailed",
        "AlreadyLeased",
        "CleanupFailed",
        "ConnectorValidationError",
        "DiscoveryRunCreationOutcomeUnknown",
        "DispatchClaimExpired",
        "DispatchClaimLost",
        "DispatchClaimSuperseded",
        "DispatchConsumed",
        "DispatchConsumeFailed",
        "DispatchConsumeOutcomeUnknown",
        "DispatchConsumeTimeout",
        "DispatchReleaseFailed",
        "HeartbeatFailed",
        "HeartbeatThreadAlive",
        "Interrupted",
        "LeaseAcquisitionOutcomeUnknown",
        "LeaseLost",
        "LeaseReleaseFailed",
        "LeaseReleaseLost",
        "PostingProcessingError",
        "RunCreationFailed",
        "RunOnlyFallbackFailed",
        "RunOnlyFallbackSkipped",
        "SourceConfigurationChanged",
        "SourceInactive",
        "SourceNotDiscoverable",
        "SourceNotFound",
        "ValidationFailed",
    }
)
_RESULT_TOKEN_FALLBACK = "DiscoveryError"

_INVALID_PAYLOAD_LOG_TOKEN = "DiscoveryDispatchInvalidPayload"
_CONTEXT_FAILURE_LOG_TOKEN = "DiscoveryDispatchContextFailed"
_ORDINARY_FAILURE_LOG_TOKEN = "DiscoveryDispatchFailed"
_REPLACEMENT_UNAVAILABLE_LOG_TOKEN = "DiscoveryWorkerReplacementUnavailable"


def _validate_payload(
    source_id: object,
    claim_token: object,
    dispatch_version: object,
) -> Optional[tuple[str, str, int, str]]:
    if not isinstance(source_id, str) or not source_id.strip():
        return None
    try:
        parsed_source_id = uuid.UUID(source_id.strip())
    except (AttributeError, TypeError, ValueError):
        return None
    if not isinstance(claim_token, str) or not claim_token.strip():
        return None
    if (
        isinstance(dispatch_version, bool)
        or not isinstance(dispatch_version, int)
        or dispatch_version < 1
    ):
        return None
    return source_id, claim_token, int(dispatch_version), str(parsed_source_id)


def _sanitize_token(value: object) -> Optional[str]:
    if value is None:
        return None
    if not isinstance(value, str):
        return _RESULT_TOKEN_FALLBACK
    if value == "":
        return None
    cleaned: list[str] = []
    for part in value.split("; "):
        if part in _SAFE_RESULT_TOKENS:
            token = part
        elif part:
            token = _RESULT_TOKEN_FALLBACK
        else:
            continue
        if token not in cleaned:
            cleaned.append(token)
    if not cleaned:
        return None
    return "; ".join(cleaned)


def _safe_count(value: object) -> int:
    if type(value) is int and value >= 0:
        return value
    return 0


def _safe_uuid_text(value: object) -> Optional[str]:
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, str):
        try:
            return str(uuid.UUID(value.strip()))
        except (AttributeError, TypeError, ValueError):
            return None
    return None


def _sanitize_summary(
    summary: object,
    *,
    fallback_source_id: str,
) -> dict[str, Any]:
    source_text = _safe_uuid_text(getattr(summary, "source_id", None))
    if source_text is None:
        source_text = fallback_source_id
    raw_status = getattr(summary, "status", None)
    status = (
        raw_status
        if isinstance(raw_status, str) and raw_status in _ALLOWED_STATUSES
        else "failed"
    )
    return {
        "source_id": source_text,
        "run_id": _safe_uuid_text(getattr(summary, "run_id", None)),
        "status": status,
        "fetched": _safe_count(getattr(summary, "fetched", 0)),
        "inserted": _safe_count(getattr(summary, "inserted", 0)),
        "updated": _safe_count(getattr(summary, "updated", 0)),
        "skipped": _safe_count(getattr(summary, "skipped", 0)),
        "failed": _safe_count(getattr(summary, "failed", 0)),
        "error": _sanitize_token(getattr(summary, "error", None)),
        "cleanup_error": _sanitize_token(
            getattr(summary, "cleanup_error", None)
        ),
    }


def _log_safe_summary(summary: dict[str, Any]) -> None:
    logger.info(
        "Discovery dispatch summary source=%s run=%s status=%s "
        "fetched=%s inserted=%s updated=%s skipped=%s failed=%s "
        "error=%s cleanup_error=%s",
        summary["source_id"],
        summary["run_id"],
        summary["status"],
        summary["fetched"],
        summary["inserted"],
        summary["updated"],
        summary["skipped"],
        summary["failed"],
        summary["error"],
        summary["cleanup_error"],
    )


def _log_fixed_failure(token: str) -> None:
    logger.warning("Discovery dispatch failed: %s", token)


def _request_replacement(process_context_module: Any, reason: str) -> None:
    try:
        process_context_module.request_process_replacement(reason)
    except BaseException:
        # Replacement refusal/failure (e.g. solo mode) must not leak raw
        # exception details or mask the original failure path.
        _log_fixed_failure(_REPLACEMENT_UNAVAILABLE_LOG_TOKEN)


@celery_app.task(
    name=DISCOVERY_DISPATCH_TASK_NAME,
    ignore_result=True,
    acks_late=False,
    reject_on_worker_lost=False,
)
def execute_claimed_source(
    source_id: str,
    claim_token: str,
    dispatch_version: int,
) -> Optional[dict[str, Any]]:
    """Execute one broker-delivered source discovery claim attempt."""
    validated = _validate_payload(source_id, claim_token, dispatch_version)
    if validated is None:
        _log_fixed_failure(_INVALID_PAYLOAD_LOG_TOKEN)
        return None
    valid_source_id, valid_claim_token, valid_version, canonical_source_id = validated

    from app.worker import process_context as process_context_module

    try:
        context = process_context_module.get_process_context()
    except Exception:
        _log_fixed_failure(_CONTEXT_FAILURE_LOG_TOKEN)
        return None

    boundary = context.boundary
    dispatch_service = context.dispatch_service

    if bool(getattr(boundary, "fail_closed", False)):
        _request_replacement(process_context_module, "DiscoveryWorkerFailClosed")
        return None

    from app.services.discovery_worker_boundary import DiscoveryWorkerUnavailableError

    try:
        summary = boundary.execute_dispatch(
            valid_source_id,
            valid_claim_token,
            valid_version,
            dispatch_service=dispatch_service,
        )
    except DiscoveryWorkerUnavailableError:
        _request_replacement(process_context_module, "DiscoveryWorkerUnavailable")
        return None
    except Exception:
        if bool(getattr(boundary, "fail_closed", False)):
            _request_replacement(
                process_context_module, "DiscoveryWorkerFailClosed"
            )
        else:
            _log_fixed_failure(_ORDINARY_FAILURE_LOG_TOKEN)
        return None
    except BaseException:
        if bool(getattr(boundary, "fail_closed", False)):
            _request_replacement(
                process_context_module, "DiscoveryWorkerBaseExceptionFailClosed"
            )
        raise

    sanitized = _sanitize_summary(
        summary,
        fallback_source_id=canonical_source_id,
    )
    _log_safe_summary(sanitized)
    if bool(getattr(boundary, "fail_closed", False)):
        _request_replacement(
            process_context_module, "DiscoveryWorkerBoundaryPoisoned"
        )
    return sanitized


__all__ = [
    "execute_claimed_source",
]
