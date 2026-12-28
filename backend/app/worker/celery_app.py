"""Celery application factory for source discovery dispatch tasks.

This module is intentionally lightweight in the Celery parent process: it
imports Celery, settings, and the signal registration module only.  It never
imports the database module, domain services, or process-local runtime
objects.  All database and runtime imports happen lazily inside worker child
processes.
"""

from __future__ import annotations

from celery import Celery

from app.core.config import settings
from app.worker.signals import register_signal_handlers


DISCOVERY_DISPATCH_TASK_NAME = "discovery.execute_claimed_source"


def _resolve_broker_url() -> str:
    """Resolve the broker URL with the documented Redis fallback."""
    configured = (settings.CELERY_BROKER_URL or "").strip()
    return configured or settings.REDIS_URL


def create_celery_app() -> Celery:
    """Create and configure the discovery worker Celery application.

    Signal handlers are registered synchronously here (and idempotently in
    ``register_signal_handlers``) so they are connected before the worker
    spawns any prefork child.  The task module is listed in ``include`` and is
    imported with the same lightweight module-level discipline.
    """
    queue_name = settings.CELERY_DISCOVERY_QUEUE
    broker_url = _resolve_broker_url()
    app = Celery(
        "jobsprint.discovery_worker",
        broker=broker_url,
        include=["app.worker.discovery_tasks"],
    )
    app.conf.update(
        broker_url=broker_url,
        result_backend=None,
        task_ignore_result=True,
        task_serializer="json",
        accept_content=["json"],
        result_serializer="json",
        event_serializer="json",
        task_default_queue=queue_name,
        task_routes={
            DISCOVERY_DISPATCH_TASK_NAME: {"queue": queue_name},
        },
        task_always_eager=False,
        task_acks_late=False,
        task_reject_on_worker_lost=False,
        task_acks_on_failure_or_timeout=True,
        task_publish_retry=False,
        task_time_limit=None,
        task_soft_time_limit=None,
        beat_schedule={},
        broker_connection_retry_on_startup=True,
        worker_prefetch_multiplier=1,
        worker_concurrency=settings.CELERY_WORKER_CONCURRENCY,
    )
    register_signal_handlers()
    return app


celery_app = create_celery_app()


__all__ = [
    "DISCOVERY_DISPATCH_TASK_NAME",
    "create_celery_app",
    "celery_app",
]
