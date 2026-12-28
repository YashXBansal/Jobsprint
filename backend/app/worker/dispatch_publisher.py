"""Celery publisher adapter for dispatch claims.

This module implements the existing broker-independent ``DispatchPublisher``
protocol.  It imports Celery/service/database modules lazily so producer
processes do not import the worker task implementation or construct a
database engine merely by importing the publisher.  No database session or
transaction is open across publisher I/O, and the adapter never marks or
releases claims itself; ``SourceDispatchService`` owns those transitions.
"""

from __future__ import annotations

from typing import Any, Optional, TYPE_CHECKING
import uuid

from app.core.config import settings


if TYPE_CHECKING:  # pragma: no cover - typing only
    from sqlalchemy.orm import Session

    from app.services.source_dispatch_service import (
        DispatchClaim,
        PublishOutcome,
        SourceDispatchService,
    )


# Keep this constant lightweight and aligned with the worker task name without
# importing ``celery_app`` (and therefore creating/initializing a Celery app)
# in producer processes.
DISCOVERY_DISPATCH_TASK_NAME = "discovery.execute_claimed_source"

REDACTED_ARGS_REPR = "<redacted>"
SAFE_KWARGS_REPR = "{}"


def _publish_outcome(kind: str, reason: Optional[str] = None) -> "PublishOutcome":
    from app.services.source_dispatch_service import PublishOutcome

    if kind == "accepted":
        return PublishOutcome.accepted()
    if kind == "definite_rejection":
        return PublishOutcome.definite_rejection(reason)
    return PublishOutcome.ambiguous(reason)


def _is_serialization_error(exc: BaseException) -> bool:
    try:
        from kombu import exceptions as kombu_exceptions

        encode_error = getattr(kombu_exceptions, "EncodeError", None)
        serializer_error = getattr(
            kombu_exceptions, "SerializerNotInstalled", None
        )
        error_types = tuple(
            error_type
            for error_type in (encode_error, serializer_error)
            if isinstance(error_type, type)
            and issubclass(error_type, BaseException)
        )
        return bool(error_types) and isinstance(exc, error_types)
    except Exception:
        return False


def _is_accepted_result(result: object) -> bool:
    """Recognize a normal Celery send result without trusting arbitrary returns.

    ``send_task`` returns an ``AsyncResult`` carrying a non-empty ``id``.
    Anything else is an unrecognized return and is classified as ambiguous,
    consistent with ``SourceDispatchService._normalize_publish_result``.
    """
    if result is None or result is False:
        return False
    try:
        task_id = getattr(result, "id", None)
        if task_id is None:
            return False
        return bool(task_id)
    except Exception:
        return False


def _validate_and_build_args(claim: object) -> tuple[str, str, int]:
    """Validate the claim and produce the exact three positional task args."""
    raw_source_id = getattr(claim, "source_id", None)
    if isinstance(raw_source_id, uuid.UUID):
        normalized_source_id = raw_source_id
    elif isinstance(raw_source_id, str) and raw_source_id.strip():
        try:
            normalized_source_id = uuid.UUID(raw_source_id.strip())
        except (TypeError, ValueError, AttributeError) as exc:
            raise ValueError("source_id must be a valid UUID.") from exc
    else:
        raise ValueError("source_id must be a valid UUID.")

    claim_token = getattr(claim, "claim_token", None)
    if not isinstance(claim_token, str) or not claim_token.strip():
        raise ValueError("claim_token must be a non-empty string.")

    dispatch_version = getattr(claim, "dispatch_version", None)
    if (
        isinstance(dispatch_version, bool)
        or not isinstance(dispatch_version, int)
        or dispatch_version < 1
    ):
        raise ValueError("dispatch_version must be a positive integer.")

    return str(normalized_source_id), claim_token, int(dispatch_version)


class CeleryDispatchPublisher:
    """Single-attempt Celery publisher implementing ``DispatchPublisher``."""

    def __init__(
        self,
        celery_app: Any,
        queue_name: Optional[str] = None,
        *,
        task_name: str = DISCOVERY_DISPATCH_TASK_NAME,
    ) -> None:
        resolved_queue = (
            queue_name
            if queue_name is not None
            else settings.CELERY_DISCOVERY_QUEUE
        )
        if not isinstance(resolved_queue, str) or not resolved_queue.strip():
            raise ValueError("queue_name must be a non-empty string.")
        if not isinstance(task_name, str) or not task_name.strip():
            raise ValueError("task_name must be a non-empty string.")
        self._celery_app = celery_app
        self._queue_name = resolved_queue
        self._task_name = task_name

    @property
    def queue_name(self) -> str:
        return self._queue_name

    @property
    def task_name(self) -> str:
        return self._task_name

    def publish(self, claim: "DispatchClaim") -> "PublishOutcome":
        """Publish one claim with exactly one attempt and classify outcome."""
        try:
            task_args = _validate_and_build_args(claim)
        except Exception:
            return _publish_outcome("definite_rejection", "InvalidDispatchPayload")

        try:
            result = self._celery_app.send_task(
                self._task_name,
                args=task_args,
                kwargs={},
                queue=self._queue_name,
                serializer="json",
                retry=False,
                ignore_result=True,
                argsrepr=REDACTED_ARGS_REPR,
                kwargsrepr=SAFE_KWARGS_REPR,
            )
        except Exception as exc:
            if _is_serialization_error(exc):
                return _publish_outcome(
                    "definite_rejection", "PublishSerializationRejected"
                )
            # Connection, timeout, transport, and unclassified exceptions are
            # ambiguous: the broker may have accepted the message.
            return _publish_outcome("ambiguous", "PublisherAmbiguous")

        if not _is_accepted_result(result):
            return _publish_outcome("ambiguous", "PublisherAmbiguous")
        return _publish_outcome("accepted")


def build_source_dispatch_service(
    session_factory: Optional[Any] = None,
    *,
    dispatcher_id: Optional[str] = None,
) -> "SourceDispatchService":
    """Build a configured ``SourceDispatchService`` from current settings.

    ``SessionLocal`` and the service class are imported lazily only when this
    factory is called so importing the worker modules in a parent process does
    not initialize the SQLAlchemy engine.
    """
    if session_factory is None:
        from app.core.database import SessionLocal

        session_factory = SessionLocal

    from app.services.source_dispatch_service import SourceDispatchService

    return SourceDispatchService(
        session_factory,
        reservation_ttl_seconds=settings.DISCOVERY_DISPATCH_RESERVATION_TTL_SECONDS,
        delivery_ttl_seconds=settings.DISCOVERY_DISPATCH_DELIVERY_TTL_SECONDS,
        publish_attempt_budget_seconds=(
            settings.DISCOVERY_DISPATCH_PUBLISH_ATTEMPT_BUDGET_SECONDS
        ),
        max_dispatch_limit=settings.DISCOVERY_DISPATCH_MAX_LIMIT,
        statement_timeout_ms=settings.DISCOVERY_DISPATCH_STATEMENT_TIMEOUT_MS,
        lock_timeout_ms=settings.DISCOVERY_DISPATCH_LOCK_TIMEOUT_MS,
        dispatcher_id=dispatcher_id,
    )


__all__ = [
    "CeleryDispatchPublisher",
    "DISCOVERY_DISPATCH_TASK_NAME",
    "REDACTED_ARGS_REPR",
    "SAFE_KWARGS_REPR",
    "build_source_dispatch_service",
]
