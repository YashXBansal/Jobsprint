"""Focused tests for the Celery dispatch publisher adapter."""

from __future__ import annotations

from datetime import datetime, timezone
import itertools
import json
import logging
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import uuid

from kombu.exceptions import EncodeError
from kombu.exceptions import OperationalError as KombuOperationalError
import pytest
from sqlalchemy.orm import sessionmaker

from app.core.config import settings
from app.models.job import JobSource, SourceDispatchClaim
import app.worker.dispatch_publisher as publisher_module
from app.worker.dispatch_publisher import (
    CeleryDispatchPublisher,
    DISCOVERY_DISPATCH_TASK_NAME,
    REDACTED_ARGS_REPR,
    SAFE_KWARGS_REPR,
    build_source_dispatch_service,
)
from app.services.source_dispatch_service import (
    DispatchClaim,
    MarkPublishedOutcome,
    PublishOutcomeStatus,
    SourceDispatchService,
)


BASE_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)
TOKEN = "super-secret-claim-token-value-1234567890"
_SEED_COUNTER = itertools.count(1)


def _sqlite_safe_uuid() -> uuid.UUID:
    # Leading letter keeps the stored value TEXT under SQLite type affinity.
    return uuid.UUID(
        f"b0000000-0000-4000-8000-{next(_SEED_COUNTER):012x}"
    )


_DEFAULT_RESULT = object()


class _FakeCeleryApp:
    def __init__(self, *, result=_DEFAULT_RESULT, error=None, results=None):
        self.calls: list[tuple[str, dict]] = []
        self._result = (
            SimpleNamespace(id="task-id-1")
            if result is _DEFAULT_RESULT
            else result
        )
        self._error = error
        self._results = list(results) if results is not None else None

    def send_task(self, name, **kwargs):
        self.calls.append((name, kwargs))
        if self._results is not None:
            item = self._results.pop(0)
        else:
            item = self._result
        if isinstance(item, BaseException):
            raise item
        if self._error is not None and self._results is None:
            raise self._error
        return item


def _claim(
    *,
    source_id=None,
    claim_token=TOKEN,
    dispatch_version=1,
) -> DispatchClaim:
    source_id = source_id or uuid.uuid4()
    return DispatchClaim(
        source_id=source_id,
        dispatcher_id="test-dispatcher",
        claim_token=claim_token,
        batch_id=uuid.uuid4(),
        dispatch_version=dispatch_version,
        state="active",
        claimed_at=BASE_TIME,
        reservation_expires_at=BASE_TIME,
        authorization_expires_at=BASE_TIME,
        published_at=None,
        consumed_at=None,
        released_at=None,
        ats_provider="greenhouse",
        api_region="global",
        board_identifier="acme",
        company_name="Acme Corp",
    )


def _seed_source(db_session) -> JobSource:
    source = JobSource(
        id=_sqlite_safe_uuid(),
        ats_provider="greenhouse",
        api_region="global",
        board_identifier=f"board-{uuid.uuid4().hex[:8]}",
        company_name="Acme Corp",
        is_active=True,
        failure_count=0,
        dispatch_eligible_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    db_session.add(source)
    db_session.commit()
    return source


def _service(session_factory, **overrides) -> SourceDispatchService:
    params = dict(
        reservation_ttl_seconds=300.0,
        delivery_ttl_seconds=600.0,
        publish_attempt_budget_seconds=30.0,
        max_dispatch_limit=10,
        statement_timeout_ms=5000,
        lock_timeout_ms=5000,
        dispatcher_id="test-dispatcher",
    )
    params.update(overrides)
    return SourceDispatchService(session_factory, **params)


@pytest.fixture
def session_factory(db_session):
    return sessionmaker(
        bind=db_session.get_bind(),
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        future=True,
    )


# ---------------------------------------------------------------------------
# Payload, redaction, and single-attempt publication
# ---------------------------------------------------------------------------


def test_publish_sends_exact_three_field_payload_with_redacted_reprs():
    fake_app = _FakeCeleryApp()
    publisher = CeleryDispatchPublisher(fake_app, queue_name="custom.dispatch")
    claim = _claim()

    outcome = publisher.publish(claim)

    assert outcome.status is PublishOutcomeStatus.ACCEPTED
    assert len(fake_app.calls) == 1
    name, call_kwargs = fake_app.calls[0]
    assert name == DISCOVERY_DISPATCH_TASK_NAME == "discovery.execute_claimed_source"
    assert call_kwargs["args"] == (
        str(claim.source_id),
        claim.claim_token,
        claim.dispatch_version,
    )
    assert call_kwargs["kwargs"] == {}
    assert call_kwargs["queue"] == "custom.dispatch"
    assert call_kwargs["serializer"] == "json"
    assert call_kwargs["retry"] is False
    assert call_kwargs["ignore_result"] is True
    assert call_kwargs["argsrepr"] == REDACTED_ARGS_REPR
    assert claim.claim_token not in call_kwargs["argsrepr"]
    assert call_kwargs["kwargsrepr"] == SAFE_KWARGS_REPR == "{}"
    assert claim.claim_token not in call_kwargs["kwargsrepr"]
    # The real token remains available only in actual task args.
    assert claim.claim_token in call_kwargs["args"]
    assert len(call_kwargs["args"]) == 3
    payload_text = json.dumps(list(call_kwargs["args"]))
    assert str(claim.source_id) in payload_text
    assert str(claim.batch_id) not in payload_text
    assert claim.company_name not in payload_text
    assert claim.claim_token in payload_text


def test_publisher_uses_configured_queue_default(monkeypatch):
    monkeypatch.setattr(settings, "CELERY_DISCOVERY_QUEUE", "configured.queue")
    publisher = CeleryDispatchPublisher(_FakeCeleryApp())

    assert publisher.queue_name == "configured.queue"
    assert publisher.task_name == DISCOVERY_DISPATCH_TASK_NAME


def test_publish_makes_one_attempt_even_when_app_retry_config_is_enabled():
    fake_app = _FakeCeleryApp()
    fake_app.conf = SimpleNamespace(task_publish_retry=True)
    publisher = CeleryDispatchPublisher(fake_app)

    outcome = publisher.publish(_claim())

    assert outcome.status is PublishOutcomeStatus.ACCEPTED
    assert len(fake_app.calls) == 1
    assert fake_app.calls[0][1]["retry"] is False


@pytest.mark.parametrize("invalid_claim", [
    SimpleNamespace(source_id="not-a-uuid", claim_token=TOKEN, dispatch_version=1),
    SimpleNamespace(source_id=uuid.uuid4(), claim_token="   ", dispatch_version=1),
    SimpleNamespace(source_id=uuid.uuid4(), claim_token=TOKEN, dispatch_version=0),
    SimpleNamespace(source_id=uuid.uuid4(), claim_token=TOKEN, dispatch_version=True),
    SimpleNamespace(source_id=uuid.uuid4(), claim_token=TOKEN, dispatch_version="1"),
])
def test_local_validation_failure_is_definite_rejection_without_transport(
    invalid_claim, caplog
):
    fake_app = _FakeCeleryApp()
    publisher = CeleryDispatchPublisher(fake_app)
    caplog.set_level(logging.DEBUG)

    outcome = publisher.publish(invalid_claim)

    assert outcome.status is PublishOutcomeStatus.DEFINITE_REJECTION
    assert fake_app.calls == []
    assert TOKEN not in caplog.text


def test_serialization_error_is_definite_rejection_and_not_logged(caplog):
    from kombu.exceptions import SerializerNotInstalled

    for error in (
        EncodeError(f"secret-serialization-detail {TOKEN}"),
        SerializerNotInstalled(f"secret-serializer-detail {TOKEN}"),
    ):
        fake_app = _FakeCeleryApp(error=error)
        publisher = CeleryDispatchPublisher(fake_app)
        caplog.clear()
        caplog.set_level(logging.DEBUG)

        outcome = publisher.publish(_claim())

        assert outcome.status is PublishOutcomeStatus.DEFINITE_REJECTION
        assert len(fake_app.calls) == 1
        assert fake_app.calls[0][1]["retry"] is False
        assert TOKEN not in repr(outcome)
        assert "secret-" not in repr(outcome)
        assert TOKEN not in caplog.text
        assert "secret-" not in caplog.text


@pytest.mark.parametrize(
    "error",
    [
        ConnectionError(f"secret-connection-detail {TOKEN}"),
        TimeoutError(f"secret-timeout-detail {TOKEN}"),
        KombuOperationalError(f"secret-transport-detail {TOKEN}"),
        RuntimeError(f"secret-unclassified-detail {TOKEN}"),
    ],
)
def test_transport_and_unclassified_errors_are_ambiguous(error, caplog):
    fake_app = _FakeCeleryApp(error=error)
    publisher = CeleryDispatchPublisher(fake_app)
    caplog.set_level(logging.DEBUG)

    outcome = publisher.publish(_claim())

    assert outcome.status is PublishOutcomeStatus.AMBIGUOUS
    assert len(fake_app.calls) == 1
    assert fake_app.calls[0][1]["retry"] is False
    assert TOKEN not in repr(outcome)
    assert "secret-" not in repr(outcome)
    assert TOKEN not in caplog.text
    assert "secret-" not in caplog.text


@pytest.mark.parametrize(
    "unrecognized_result",
    [
        None,
        False,
        True,
        "unexpected-string",
        123,
        {},
        object(),
        SimpleNamespace(id=""),
        SimpleNamespace(id=None),
    ],
)
def test_unrecognized_send_result_is_ambiguous(unrecognized_result):
    fake_app = _FakeCeleryApp(result=unrecognized_result)
    publisher = CeleryDispatchPublisher(fake_app)

    outcome = publisher.publish(_claim())

    assert outcome.status is PublishOutcomeStatus.AMBIGUOUS
    assert len(fake_app.calls) == 1


# ---------------------------------------------------------------------------
# Built-in Celery message/request/log-redaction test
# ---------------------------------------------------------------------------


def test_builtin_celery_request_and_worker_log_context_redact_token():
    from celery import Celery
    from celery.app.trace import LOG_FAILURE, LOG_RECEIVED
    from celery.worker.request import Request

    fake_app = _FakeCeleryApp()
    publisher = CeleryDispatchPublisher(fake_app)
    claim = _claim()
    assert publisher.publish(claim).status is PublishOutcomeStatus.ACCEPTED
    _, kwargs = fake_app.calls[0]

    celery_test_app = Celery("wp1-log-redaction-test", broker="memory://")
    celery_test_app.conf.update(
        task_serializer="json",
        accept_content=["json"],
        result_serializer="json",
    )
    headers, properties, body, _ = celery_test_app.amqp.create_task_message(
        "task-log-redaction-1",
        "discovery.execute_claimed_source",
        kwargs["args"],
        kwargs["kwargs"],
        countdown=None,
        eta=None,
        group_id=None,
        group_index=None,
        expires=None,
        retries=0,
        chord=None,
        callbacks=None,
        errbacks=None,
        reply_to="",
        time_limit=None,
        soft_time_limit=None,
        create_sent_event=False,
        root_id=None,
        parent_id=None,
        shadow=None,
        chain=None,
        ignore_result=kwargs["ignore_result"],
        argsrepr=kwargs["argsrepr"],
        kwargsrepr=kwargs["kwargsrepr"],
    )
    message = SimpleNamespace(
        headers=headers,
        properties=properties,
        body=body,
        content_type="application/json",
        content_encoding="utf-8",
        payload=body,
        delivery_info={},
    )
    request = Request(
        message,
        app=celery_test_app,
        task=SimpleNamespace(name="discovery.execute_claimed_source"),
        body=body,
        headers=headers,
        decoded=True,
    )

    assert request.argsrepr == REDACTED_ARGS_REPR
    assert request.kwargsrepr == SAFE_KWARGS_REPR
    assert claim.claim_token in request.args
    assert claim.claim_token not in request.argsrepr
    assert claim.claim_token not in request.kwargsrepr
    assert claim.claim_token not in repr(request)
    safe_info = request.info(safe=True)
    assert claim.claim_token not in repr(safe_info)
    assert safe_info["args"] == REDACTED_ARGS_REPR
    assert safe_info["kwargs"] == SAFE_KWARGS_REPR

    received_context = {
        "id": request.id,
        "name": request.name,
        "args": request.argsrepr,
        "kwargs": request.kwargsrepr,
        "eta": request.eta,
    }
    rendered_received = LOG_RECEIVED.strip() % received_context
    assert claim.claim_token not in rendered_received
    assert claim.claim_token not in repr(received_context)
    assert received_context["args"] == REDACTED_ARGS_REPR

    failure_context = {
        "hostname": "worker@example",
        "id": request.id,
        "name": request.name,
        "exc": "RuntimeError('safe-failure')",
        "traceback": "Traceback (most recent call last): ...",
        "args": headers.get("argsrepr"),
        "kwargs": headers.get("kwargsrepr"),
        "description": "raised unexpected",
        "internal": False,
    }
    rendered_failure = LOG_FAILURE.strip() % failure_context
    assert claim.claim_token not in rendered_failure
    assert claim.claim_token not in repr(failure_context)
    assert failure_context["args"] == REDACTED_ARGS_REPR


def test_builtin_celery_trace_task_logs_redacted_args_without_token(caplog):
    from celery import Celery
    from celery.app.trace import trace_task

    fake_app = _FakeCeleryApp()
    publisher = CeleryDispatchPublisher(fake_app)
    claim = _claim()
    assert publisher.publish(claim).status is PublishOutcomeStatus.ACCEPTED
    _, publish_kwargs = fake_app.calls[0]

    trace_app = Celery("wp1-trace-redaction-test", broker="memory://")
    trace_app.conf.update(
        task_serializer="json",
        accept_content=["json"],
        result_serializer="json",
        task_ignore_result=True,
        result_backend=None,
    )

    @trace_app.task(name="wp1.trace_success", ignore_result=True)
    def trace_success(source_id, claim_token, dispatch_version):
        return {"status": "completed"}

    @trace_app.task(name="wp1.trace_failure", ignore_result=True)
    def trace_failure(source_id, claim_token, dispatch_version):
        raise RuntimeError("safe-failure-message")

    trace_app.finalize()
    for task_name in ("wp1.trace_success", "wp1.trace_failure"):
        task = trace_app.tasks[task_name]
        headers, properties, body, _ = trace_app.amqp.create_task_message(
            f"trace-task-{task_name}",
            task_name,
            publish_kwargs["args"],
            publish_kwargs["kwargs"],
            countdown=None,
            eta=None,
            group_id=None,
            group_index=None,
            expires=None,
            retries=0,
            chord=None,
            callbacks=None,
            errbacks=None,
            reply_to="",
            time_limit=None,
            soft_time_limit=None,
            create_sent_event=False,
            root_id=None,
            parent_id=None,
            shadow=None,
            chain=None,
            ignore_result=publish_kwargs["ignore_result"],
            argsrepr=publish_kwargs["argsrepr"],
            kwargsrepr=publish_kwargs["kwargsrepr"],
        )
        request = headers.copy()
        request.update(properties)
        request.update(body[2] or {})
        request["properties"] = properties
        request["delivery_info"] = {}
        request["hostname"] = "worker@example"
        request["args"] = publish_kwargs["args"]
        request["kwargs"] = publish_kwargs["kwargs"]
        request["is_eager"] = False
        caplog.clear()
        with caplog.at_level(logging.INFO):
            trace_task(
                task,
                headers["id"],
                publish_kwargs["args"],
                publish_kwargs["kwargs"],
                request,
                app=trace_app,
            )
        trace_records = [
            record
            for record in caplog.records
            if isinstance(getattr(record, "data", None), dict)
        ]
        assert trace_records, caplog.text
        assert claim.claim_token not in caplog.text
        assert any(
            record.data.get("args") == REDACTED_ARGS_REPR
            for record in trace_records
        )
        assert all(
            record.data.get("kwargs") == SAFE_KWARGS_REPR
            for record in trace_records
        )


# ---------------------------------------------------------------------------
# End-to-end dispatch_batch with SQLite fixture and configured service
# ---------------------------------------------------------------------------


def test_dispatch_batch_accepted_marks_published_and_keeps_real_args(
    db_session, session_factory
):
    source = _seed_source(db_session)
    service = _service(session_factory)
    fake_app = _FakeCeleryApp()

    summary = service.dispatch_batch(
        1, CeleryDispatchPublisher(fake_app, queue_name="discovery.dispatch")
    )

    assert len(summary.items) == 1
    item = summary.items[0]
    assert item.status == "published"
    assert item.mark_status == "published"
    assert len(fake_app.calls) == 1
    _, call_kwargs = fake_app.calls[0]
    assert TOKEN not in repr(call_kwargs["argsrepr"])
    db_session.expire_all()
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None
    assert row.state == "active"
    assert row.published_at is not None
    token = row.claim_token
    assert token in call_kwargs["args"]
    assert token not in call_kwargs["argsrepr"]
    assert token not in repr(summary)


@pytest.mark.parametrize(
    ("mark_status", "expected_error"),
    [
        ("failed", "MarkPublishedFailed"),
        ("timeout", "MarkPublishedTimeout"),
        ("expired", "PublishAckNotRecorded"),
        ("superseded", "PublishAckNotRecorded"),
        ("not_found", "PublishAckNotRecorded"),
    ],
)
def test_dispatch_batch_accepted_but_mark_failure_reports_record_failure(
    db_session, session_factory, monkeypatch, mark_status, expected_error
):
    source = _seed_source(db_session)
    service = _service(session_factory)
    monkeypatch.setattr(
        service,
        "mark_published",
        lambda *args, **kwargs: MarkPublishedOutcome(
            status=mark_status, error=expected_error
        ),
    )

    summary = service.dispatch_batch(1, CeleryDispatchPublisher(_FakeCeleryApp()))

    item = summary.items[0]
    assert item.status == "publish_record_failed"
    assert item.mark_status == mark_status
    assert item.error == expected_error
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "active"


def test_dispatch_batch_definite_rejection_releases_claim(
    db_session, session_factory
):
    source = _seed_source(db_session)
    service = _service(session_factory)
    fake_app = _FakeCeleryApp(error=EncodeError("local serialization failure"))

    summary = service.dispatch_batch(1, CeleryDispatchPublisher(fake_app))

    assert len(summary.items) == 1
    item = summary.items[0]
    assert item.status == "rejected"
    assert item.release_status == "released"
    assert len(fake_app.calls) == 1
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "released"


def test_dispatch_batch_ambiguous_leaves_claim_active_and_consumable(
    db_session, session_factory
):
    source = _seed_source(db_session)
    service = _service(session_factory)
    fake_app = _FakeCeleryApp(error=ConnectionError("broker disconnected"))

    summary = service.dispatch_batch(1, CeleryDispatchPublisher(fake_app))

    item = summary.items[0]
    assert item.status == "ambiguous"
    assert item.release_status is None
    assert item.mark_status is None
    assert len(fake_app.calls) == 1
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None
    assert row.state == "active"
    assert row.published_at is None
    consumed = service.consume_claim_for_run(
        source.id, row.claim_token, row.dispatch_version, fencing_version=1
    )
    assert consumed.status == "consumed"


def test_dispatch_batch_continues_after_item_failure(db_session, session_factory):
    first = _seed_source(db_session)
    second = _seed_source(db_session)
    service = _service(session_factory)
    fake_app = _FakeCeleryApp(
        results=[EncodeError("rejected"), SimpleNamespace(id="accepted")]
    )

    summary = service.dispatch_batch(2, CeleryDispatchPublisher(fake_app))

    assert len(summary.items) == 2
    assert summary.items[0].status == "rejected"
    assert summary.items[1].status == "published"
    assert len(fake_app.calls) == 2
    seen = {first.id, second.id}
    for item in summary.items:
        assert item.source_id in seen


def test_dispatch_batch_guard_releases_without_publisher_call(
    db_session, session_factory
):
    source = _seed_source(db_session)
    service = _service(
        session_factory,
        reservation_ttl_seconds=10.0,
        publish_attempt_budget_seconds=30.0,
    )
    fake_app = _FakeCeleryApp()

    summary = service.dispatch_batch(1, CeleryDispatchPublisher(fake_app))

    item = summary.items[0]
    assert item.status == "not_published"
    assert item.release_status == "released"
    assert item.error == "PublishGuard_insufficient_window_released"
    assert fake_app.calls == []
    row = db_session.get(SourceDispatchClaim, source.id)
    assert row is not None and row.state == "released"


# ---------------------------------------------------------------------------
# Shared SourceDispatchService factory
# ---------------------------------------------------------------------------


def test_build_source_dispatch_service_supplies_all_settings(monkeypatch):
    monkeypatch.setattr(
        settings, "DISCOVERY_DISPATCH_RESERVATION_TTL_SECONDS", 111.0
    )
    monkeypatch.setattr(settings, "DISCOVERY_DISPATCH_DELIVERY_TTL_SECONDS", 222.0)
    monkeypatch.setattr(
        settings, "DISCOVERY_DISPATCH_PUBLISH_ATTEMPT_BUDGET_SECONDS", 33.0
    )
    monkeypatch.setattr(settings, "DISCOVERY_DISPATCH_MAX_LIMIT", 7)
    monkeypatch.setattr(settings, "DISCOVERY_DISPATCH_STATEMENT_TIMEOUT_MS", 4321)
    monkeypatch.setattr(settings, "DISCOVERY_DISPATCH_LOCK_TIMEOUT_MS", 1234)

    def unused_session_factory():
        raise AssertionError("session factory must not be called during construction")

    service = build_source_dispatch_service(
        unused_session_factory, dispatcher_id="custom-dispatcher"
    )

    assert service._session_factory is unused_session_factory
    assert service.reservation_ttl_seconds == 111.0
    assert service.delivery_ttl_seconds == 222.0
    assert service.publish_attempt_budget_seconds == 33.0
    assert service.max_dispatch_limit == 7
    assert service.statement_timeout_ms == 4321
    assert service.lock_timeout_ms == 1234
    assert service.dispatcher_id == "custom-dispatcher"


def test_build_source_dispatch_service_resolves_session_local_lazily(monkeypatch):
    import app.core.database as database_module

    def sentinel_session_factory():
        raise AssertionError("sentinel must not be called during construction")

    monkeypatch.setattr(database_module, "SessionLocal", sentinel_session_factory)
    assert not hasattr(publisher_module, "SessionLocal")

    service = build_source_dispatch_service()

    assert service._session_factory is sentinel_session_factory


def test_build_source_dispatch_service_propagates_invalid_settings(monkeypatch):
    monkeypatch.setattr(
        settings, "DISCOVERY_DISPATCH_RESERVATION_TTL_SECONDS", 0.0
    )

    with pytest.raises(ValueError, match="reservation_ttl_seconds"):
        build_source_dispatch_service(lambda: None)


def test_importing_publisher_is_lazy_on_database_and_service_modules():
    backend_dir = Path(__file__).resolve().parents[1]
    script = (
        "import sys\n"
        "import app.worker.dispatch_publisher as publisher\n"
        "assert 'app.core.database' not in sys.modules\n"
        "assert 'app.services.source_dispatch_service' not in sys.modules\n"
        "assert not hasattr(publisher, 'SessionLocal')\n"
        "print('ok')\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=backend_dir,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "ok"
