"""Celery-independent worker execution boundary for board discovery.

This module is deliberately limited to the process-local execution contract for
one source discovery attempt.  It does not configure a task queue, schedule,
worker process, or engine lifecycle.

The boundary is fail-closed when cleanup is unsafe or unknown: after a
propagating ``BaseException`` the service's attached cleanup disposition must
be safe, and after every normal return the discovery service must confirm no
heartbeat remains live.  Otherwise the process-local runtime is never reused
and subsequent calls raise ``DiscoveryWorkerUnavailableError``.  A caller must
not bypass that state by disposing or reusing the runtime; later worker
lifecycle integration should terminate/replace the process and may use
``may_dispose_engine()`` as the fail-closed gate before disposing the shared
SQLAlchemy engine.
"""

from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass
from typing import Any, Optional


CLEANUP_DISPOSITION_ATTRIBUTE = "discovery_cleanup_disposition"

_ALLOWED_STATUSES = frozenset({"completed", "partial", "failed", "skipped"})

# Fixed service result tokens that are safe to expose.  Any other token is
# replaced with a deterministic placeholder so raw exception text, lease
# tokens, credentials, and payload fragments can never reach a summary.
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


class InvalidDiscoverySourceIdError(ValueError):
    """Raised when a source id is not one valid UUID value."""


class DiscoveryWorkerBusyError(RuntimeError):
    """Raised when this process-local boundary is already executing."""


class DiscoveryWorkerUnavailableError(RuntimeError):
    """Raised after the process-local runtime fails closed."""


@dataclass(frozen=True)
class DiscoveryExecutionSummary:
    """Small, sanitized summary of one discovery attempt."""

    source_id: uuid.UUID
    run_id: Optional[uuid.UUID]
    status: str
    fetched: int = 0
    inserted: int = 0
    updated: int = 0
    skipped: int = 0
    failed: int = 0
    error: Optional[str] = None
    cleanup_error: Optional[str] = None


def normalize_source_id(value: object) -> uuid.UUID:
    """Validate and normalize one source UUID without importing app modules."""
    if isinstance(value, uuid.UUID):
        return value
    if not isinstance(value, str):
        raise InvalidDiscoverySourceIdError(
            "source_id must be a UUID string or uuid.UUID."
        )
    text = value.strip()
    if not text:
        raise InvalidDiscoverySourceIdError("source_id must be a valid UUID.")
    try:
        return uuid.UUID(text)
    except (AttributeError, TypeError, ValueError) as exc:
        raise InvalidDiscoverySourceIdError(
            "source_id must be a valid UUID."
        ) from exc


def _sanitize_result_token(
    value: object,
    *,
    fallback: str,
) -> Optional[str]:
    if value is None:
        return None
    if not isinstance(value, str):
        return fallback
    if value == "":
        return None
    cleaned: list[str] = []
    for part in value.split("; "):
        if part in _SAFE_RESULT_TOKENS:
            token = part
        elif part:
            token = fallback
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


def _build_summary(
    source_id: uuid.UUID,
    result: object,
) -> DiscoveryExecutionSummary:
    raw_status = getattr(result, "status", None)
    status = raw_status if raw_status in _ALLOWED_STATUSES else "failed"
    raw_run_id = getattr(result, "run_id", None)
    run_id = raw_run_id if isinstance(raw_run_id, uuid.UUID) else None
    return DiscoveryExecutionSummary(
        source_id=source_id,
        run_id=run_id,
        status=status,
        fetched=_safe_count(getattr(result, "fetched", 0)),
        inserted=_safe_count(getattr(result, "inserted", 0)),
        updated=_safe_count(getattr(result, "updated", 0)),
        skipped=_safe_count(getattr(result, "skipped", 0)),
        failed=_safe_count(getattr(result, "failed", 0)),
        error=_sanitize_result_token(
            getattr(result, "error", None),
            fallback=_RESULT_TOKEN_FALLBACK,
        ),
        cleanup_error=_sanitize_result_token(
            getattr(result, "cleanup_error", None),
            fallback=_RESULT_TOKEN_FALLBACK,
        ),
    )


class DiscoveryWorkerBoundary:
    """Process-local lazy runtime owner that executes one source at a time."""

    def __init__(self, *, dispatch_service: Any = None) -> None:
        self._state_lock = threading.Lock()
        self._execution_lock = threading.Lock()
        self._runtime: Any = None
        self._dispatch_service: Any = dispatch_service
        self._fail_closed_reason: Optional[str] = None

    @property
    def has_runtime(self) -> bool:
        with self._state_lock:
            return self._runtime is not None

    @property
    def fail_closed(self) -> bool:
        with self._state_lock:
            return self._fail_closed_reason is not None

    @property
    def fail_closed_reason(self) -> Optional[str]:
        with self._state_lock:
            return self._fail_closed_reason

    def execute_source(self, source_id: object) -> DiscoveryExecutionSummary:
        """Execute one discovery attempt, lazily building the shared runtime."""
        normalized_source_id = normalize_source_id(source_id)

        with self._state_lock:
            if self._fail_closed_reason is not None:
                raise DiscoveryWorkerUnavailableError(
                    "Discovery worker runtime is unavailable after unsafe "
                    "or unknown cleanup; process replacement is required."
                )

        if not self._execution_lock.acquire(blocking=False):
            raise DiscoveryWorkerBusyError(
                "Discovery worker boundary is already executing a source."
            )
        try:
            runtime = self._acquire_runtime()
            service = runtime.discovery_service
            try:
                result = service.discover_source(normalized_source_id)
            except BaseException as exc:
                self._record_base_exception_state(service, exc)
                raise
            summary = _build_summary(normalized_source_id, result)
            try:
                liveness = self._heartbeat_liveness(service)
            except BaseException:
                self._mark_failed_closed("heartbeat_liveness_unknown")
                raise
            if liveness == "live":
                self._mark_failed_closed("heartbeat_live")
            elif liveness != "clear":
                self._mark_failed_closed("heartbeat_liveness_unknown")
            return summary
        finally:
            self._execution_lock.release()

    def execute_dispatch(
        self,
        source_id: object,
        claim_token: object,
        dispatch_version: int,
        dispatch_service: Any = None,
    ) -> DiscoveryExecutionSummary:
        """Execute one claim-authorized discovery attempt.

        The caller must pass the explicit matching ``dispatch_version``. The
        claim token is required for the dispatch handoff but is never included
        in summaries, error messages, or logs. Runtime construction, the
        process-local execution lock, and fail-closed cleanup/liveness behavior
        are identical to ``execute_source``.
        """
        normalized_source_id = normalize_source_id(source_id)
        if not isinstance(claim_token, str) or not claim_token.strip():
            raise ValueError("claim_token must be a non-empty string.")
        if (
            isinstance(dispatch_version, bool)
            or not isinstance(dispatch_version, int)
            or dispatch_version < 1
        ):
            raise ValueError("dispatch_version must be a positive integer.")
        resolved_dispatch_service = (
            dispatch_service
            if dispatch_service is not None
            else self._dispatch_service
        )
        if resolved_dispatch_service is None:
            raise ValueError("dispatch_service is required for execute_dispatch.")

        with self._state_lock:
            if self._fail_closed_reason is not None:
                raise DiscoveryWorkerUnavailableError(
                    "Discovery worker runtime is unavailable after unsafe "
                    "or unknown cleanup; process replacement is required."
                )

        if not self._execution_lock.acquire(blocking=False):
            raise DiscoveryWorkerBusyError(
                "Discovery worker boundary is already executing a source."
            )
        try:
            runtime = self._acquire_runtime()
            service = runtime.discovery_service
            try:
                result = service.discover_claimed_source(
                    normalized_source_id,
                    claim_token,
                    dispatch_version,
                    dispatch_service=resolved_dispatch_service,
                )
            except BaseException as exc:
                self._record_base_exception_state(service, exc)
                raise
            summary = _build_summary(normalized_source_id, result)
            try:
                liveness = self._heartbeat_liveness(service)
            except BaseException:
                self._mark_failed_closed("heartbeat_liveness_unknown")
                raise
            if liveness == "live":
                self._mark_failed_closed("heartbeat_live")
            elif liveness != "clear":
                self._mark_failed_closed("heartbeat_liveness_unknown")
            return summary
        finally:
            self._execution_lock.release()

    def may_dispose_engine(self) -> bool:
        """Return True only when later lifecycle code may dispose the engine.

        This method performs no disposal itself and fails closed when no
        runtime exists, an execution is active, the boundary is poisoned, or
        the discovery service cannot confirm that no heartbeat is live.
        The lifecycle caller must first stop accepting new tasks and drain
        in-flight work; this is a safety check, not an atomic shutdown or
        admission lock.
        """
        if self._execution_lock.locked():
            return False
        with self._state_lock:
            if self._fail_closed_reason is not None:
                return False
            runtime = self._runtime
        if runtime is None:
            return False
        service = getattr(runtime, "discovery_service", None)
        liveness = self._heartbeat_liveness(service)
        if liveness == "live":
            self._mark_failed_closed("heartbeat_live")
            return False
        if liveness != "clear":
            self._mark_failed_closed("heartbeat_liveness_unknown")
            return False
        with self._state_lock:
            return self._fail_closed_reason is None

    def _acquire_runtime(self) -> Any:
        """Return the boundary's single runtime, building it lazily if needed."""
        with self._state_lock:
            if self._fail_closed_reason is not None:
                raise DiscoveryWorkerUnavailableError(
                    "Discovery worker runtime is unavailable after unsafe "
                    "or unknown cleanup; process replacement is required."
                )
            runtime = self._runtime
        if runtime is None:
            runtime = self._build_runtime()
        return runtime

    def _build_runtime(self) -> Any:
        from app.services.discovery_runtime import build_discovery_runtime

        runtime = build_discovery_runtime()
        with self._state_lock:
            self._runtime = runtime
        return runtime

    def _record_base_exception_state(
        self,
        service: Any,
        exc: BaseException,
    ) -> None:
        reason: Optional[str] = None
        try:
            disposition = getattr(
                exc,
                CLEANUP_DISPOSITION_ATTRIBUTE,
                None,
            )
            if disposition is None:
                reason = "cleanup_disposition_missing"
            else:
                safe, disposition_reason = self._disposition_safety(disposition)
                if not safe:
                    reason = f"cleanup_disposition_{disposition_reason}"
                else:
                    if isinstance(
                        getattr(
                            type(service),
                            "last_cleanup_disposition",
                            None,
                        ),
                        property,
                    ):
                        stored = service.last_cleanup_disposition
                        if stored is None:
                            reason = "cleanup_disposition_stored_missing"
                        else:
                            stored_safe, stored_reason = self._disposition_safety(
                                stored
                            )
                            if not stored_safe:
                                reason = (
                                    f"cleanup_disposition_stored_{stored_reason}"
                                )
                            elif (
                                self._disposition_signature(stored)
                                != self._disposition_signature(disposition)
                            ):
                                reason = "cleanup_disposition_inconsistent"
                    if reason is None:
                        liveness = self._heartbeat_liveness(service)
                        if liveness == "live":
                            reason = "heartbeat_live"
                        elif liveness != "clear":
                            reason = "heartbeat_liveness_unknown"
        except BaseException:
            reason = "cleanup_state_unknown"
        if reason is not None:
            self._mark_failed_closed(reason)

    @staticmethod
    def _disposition_safety(disposition: object) -> tuple[bool, str]:
        state = getattr(disposition, "state", None)
        safe = getattr(disposition, "safe_to_dispose", None)
        blocked = getattr(disposition, "disposal_blocked", None)
        if type(safe) is not bool or type(blocked) is not bool:
            return False, "malformed"
        if state not in (
            "safe_to_dispose",
            "disposal_blocked",
            "unknown",
        ):
            return False, "malformed"
        if safe is True and blocked is True:
            return False, "inconsistent"
        if state == "safe_to_dispose":
            if safe is not True or blocked is not False:
                return False, "inconsistent"
            heartbeat_started = getattr(
                disposition, "heartbeat_started", None
            )
            heartbeat_alive = getattr(disposition, "heartbeat_alive", None)
            service_alive = getattr(
                disposition, "service_heartbeats_alive", None
            )
            if type(heartbeat_started) is not bool:
                return False, "malformed"
            if type(heartbeat_alive) is not bool:
                return False, "inconsistent"
            if type(service_alive) is not bool:
                return False, "malformed"
            if heartbeat_alive is not False or service_alive is not False:
                return False, "inconsistent"
            return True, "safe"
        if state == "disposal_blocked":
            if blocked is not True or safe is not False:
                return False, "inconsistent"
            return False, "blocked"
        if safe is not False or blocked is not False:
            return False, "inconsistent"
        return False, "unknown"

    @staticmethod
    def _disposition_signature(disposition: object) -> tuple[Any, ...]:
        return tuple(
            getattr(disposition, field, None)
            for field in (
                "state",
                "heartbeat_started",
                "heartbeat_alive",
                "service_heartbeats_alive",
                "release_attempted",
                "release_completed",
                "issues",
                "source_id",
                "run_id",
            )
        )

    @staticmethod
    def _heartbeat_liveness(service: Any) -> str:
        if service is None:
            return "unknown"
        try:
            checker = getattr(service, "has_live_heartbeats", None)
            if not callable(checker):
                return "unknown"
            live = checker()
        except Exception:
            return "unknown"
        if live is False:
            return "clear"
        if live is True:
            return "live"
        return "unknown"

    def _mark_failed_closed(self, reason: str) -> None:
        try:
            with self._state_lock:
                if self._fail_closed_reason is None:
                    self._fail_closed_reason = reason
            return
        except BaseException:
            # Cleanup bookkeeping must never replace the propagating exception.
            # Fall back to a best-effort direct assignment if the normal
            # locking path is interrupted; otherwise reuse could be allowed.
            try:
                if self._fail_closed_reason is None:
                    self._fail_closed_reason = reason
            except BaseException:
                pass


_DEFAULT_BOUNDARY = DiscoveryWorkerBoundary()


def execute_discovery_source(source_id: object) -> DiscoveryExecutionSummary:
    """Process-wide boundary entry point for one source discovery attempt."""
    return _DEFAULT_BOUNDARY.execute_source(source_id)


def execute_discovery_dispatch(
    source_id: object,
    claim_token: object,
    dispatch_version: int,
    dispatch_service: Any = None,
) -> DiscoveryExecutionSummary:
    """Process-wide boundary entry point for one claimed dispatch attempt."""
    return _DEFAULT_BOUNDARY.execute_dispatch(
        source_id,
        claim_token,
        dispatch_version,
        dispatch_service=dispatch_service,
    )


# Concise alias retained for symmetry with ``execute_source``.
execute_dispatch_source = execute_discovery_dispatch


__all__ = [
    "CLEANUP_DISPOSITION_ATTRIBUTE",
    "DiscoveryExecutionSummary",
    "DiscoveryWorkerBoundary",
    "DiscoveryWorkerBusyError",
    "DiscoveryWorkerUnavailableError",
    "InvalidDiscoverySourceIdError",
    "execute_discovery_dispatch",
    "execute_discovery_source",
    "execute_dispatch_source",
    "normalize_source_id",
]
