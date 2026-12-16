"""CLI-level tests for app.cli.sync_sources.

Uses only fixtures that exist in backend/tests/conftest.py (``db_session``).
The ``patched_session_local`` fixture is defined locally in this module; it
binds sync_sources.SessionLocal to the test SQLite engine.

Manifest-read failure tests do not use the DB fixture at all: they fail in
_load_manifest() before SessionLocal() is constructed.
"""

from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from app.cli import sync_sources
from app.models.job import JobSource
from app.services.source_registry import SourceRegistryError


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def patched_session_local(db_session, monkeypatch):
    """Bind sync_sources.SessionLocal to the test SQLite engine.

    Yields the sessionmaker so tests can open an independent verification
    session against the same in-memory database.
    """
    factory = sessionmaker(
        bind=db_session.get_bind(),
        autocommit=False,
        autoflush=False,
        expire_on_commit=False,
        future=True,
    )
    monkeypatch.setattr(sync_sources, "SessionLocal", factory)
    return factory


def _write_manifest(tmp_path: Path, data) -> Path:
    p = tmp_path / "manifest.json"
    p.write_text(json.dumps(data), encoding="utf-8")
    return p


# ---------------------------------------------------------------------------
# Successful sync / idempotency / dry-run (DB-backed)
# ---------------------------------------------------------------------------


def test_cli_creates_sources_and_is_idempotent(tmp_path, patched_session_local):
    manifest = _write_manifest(
        tmp_path,
        {
            "sources": [
                {
                    "ats_provider": "greenhouse",
                    "company_name": "Acme",
                    "board_identifier": "acme",
                }
            ]
        },
    )
    rc1 = sync_sources.main(["--manifest", str(manifest)])
    assert rc1 == 0

    rc2 = sync_sources.main(["--manifest", str(manifest)])
    assert rc2 == 0

    session = patched_session_local()
    try:
        rows = session.execute(select(JobSource)).scalars().all()
        assert len(rows) == 1
        assert rows[0].board_identifier == "acme"
        assert rows[0].company_name == "Acme"
        assert rows[0].is_active is True
    finally:
        session.close()


def test_cli_dry_run_does_not_write(tmp_path, patched_session_local):
    manifest = _write_manifest(
        tmp_path,
        {
            "sources": [
                {
                    "ats_provider": "ashby",
                    "company_name": "AshCo",
                    "board_identifier": "ashco",
                }
            ]
        },
    )
    rc = sync_sources.main(["--manifest", str(manifest), "--dry-run"])
    assert rc == 0

    session = patched_session_local()
    try:
        assert session.execute(select(JobSource)).scalars().all() == []
    finally:
        session.close()


def test_cli_mixed_manifest_updates_and_creates(tmp_path, patched_session_local):
    # Seed one source via a first sync
    seed_manifest = _write_manifest(
        tmp_path,
        {
            "sources": [
                {
                    "ats_provider": "greenhouse",
                    "company_name": "Old Name",
                    "board_identifier": "acme",
                }
            ]
        },
    )
    assert sync_sources.main(["--manifest", str(seed_manifest)]) == 0

    # Now sync a mixed manifest: update acme, create ashby
    mixed = _write_manifest(
        tmp_path,
        {
            "sources": [
                {
                    "ats_provider": "greenhouse",
                    "company_name": "New Name",
                    "board_identifier": "acme",
                },
                {
                    "ats_provider": "ashby",
                    "company_name": "AshCo",
                    "board_identifier": "ashco",
                },
            ]
        },
    )
    rc = sync_sources.main(["--manifest", str(mixed)])
    assert rc == 0

    session = patched_session_local()
    try:
        rows = {s.board_identifier: s for s in session.execute(select(JobSource)).scalars().all()}
        assert set(rows.keys()) == {"acme", "ashco"}
        assert rows["acme"].company_name == "New Name"
    finally:
        session.close()


# ---------------------------------------------------------------------------
# Manifest validation failures (no DB fixture required)
# ---------------------------------------------------------------------------


def test_cli_invalid_json_returns_error(tmp_path):
    p = tmp_path / "bad.json"
    p.write_text("{not valid json", encoding="utf-8")
    rc = sync_sources.main(["--manifest", str(p)])
    assert rc == 1


def test_cli_invalid_encoding_returns_error(tmp_path):
    p = tmp_path / "bad_utf8.json"
    p.write_bytes(b"\xff\xfe invalid utf8")
    rc = sync_sources.main(["--manifest", str(p)])
    assert rc == 1


def test_cli_missing_manifest_returns_error(tmp_path):
    rc = sync_sources.main(["--manifest", str(tmp_path / "missing.json")])
    assert rc == 1


def test_cli_directory_as_manifest_returns_error(tmp_path):
    d = tmp_path / "adir"
    d.mkdir()
    rc = sync_sources.main(["--manifest", str(d)])
    assert rc == 1


def test_cli_malformed_entry_returns_error(tmp_path, patched_session_local):
    manifest = _write_manifest(tmp_path, {"sources": [{"ats_provider": "greenhouse"}]})
    rc = sync_sources.main(["--manifest", str(manifest)])
    assert rc == 1

    session = patched_session_local()
    try:
        assert session.execute(select(JobSource)).scalars().all() == []
    finally:
        session.close()


def test_cli_duplicate_identities_returns_error(tmp_path, patched_session_local):
    manifest = _write_manifest(
        tmp_path,
        {
            "sources": [
                {
                    "ats_provider": "greenhouse",
                    "company_name": "Acme 1",
                    "board_identifier": "acme",
                },
                {
                    "ats_provider": "greenhouse",
                    "company_name": "Acme 2",
                    "board_identifier": "acme",
                },
            ]
        },
    )
    rc = sync_sources.main(["--manifest", str(manifest)])
    assert rc == 1

    session = patched_session_local()
    try:
        assert session.execute(select(JobSource)).scalars().all() == []
    finally:
        session.close()


# ---------------------------------------------------------------------------
# Manifest read failure: PermissionError, sanitized output
# ---------------------------------------------------------------------------


def test_cli_permission_error_on_read_is_sanitized(tmp_path, monkeypatch):
    """Manifest read_text() raising PermissionError must exit 1 with a clean
    message, no traceback, and no sensitive path/credential text."""
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"sources": []}', encoding="utf-8")

    original_read_text = Path.read_text

    def raising_read_text(self, *args, **kwargs):
        if self == manifest:
            raise PermissionError(
                13,
                "Permission denied",
                "/secret/path/on/server/with/credentials",
            )
        return original_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", raising_read_text)

    captured_err = io.StringIO()
    with contextlib.redirect_stderr(captured_err):
        rc = sync_sources.main(["--manifest", str(manifest)])

    assert rc == 1
    err_text = captured_err.getvalue()
    assert "Traceback" not in err_text
    assert "PermissionError" not in err_text
    assert "credentials" not in err_text
    assert "secret/path" not in err_text
    assert "manifest could not be read" in err_text.lower()


# ---------------------------------------------------------------------------
# Database failure: sanitized output
# ---------------------------------------------------------------------------


def test_cli_database_failure_is_sanitized(tmp_path, patched_session_local, monkeypatch):
    manifest = _write_manifest(
        tmp_path,
        {
            "sources": [
                {
                    "ats_provider": "greenhouse",
                    "company_name": "Acme",
                    "board_identifier": "acme",
                }
            ]
        },
    )

    def boom(self, entries, dry_run=False):
        raise RuntimeError(
            "psycopg2.OperationalError: FATAL password authentication failed "
            "for user secret_db_user on postgresql://user:secret@db/app"
        )

    monkeypatch.setattr(
        "app.services.source_registry.SourceRegistryService.sync_manifest",
        boom,
        raising=True,
    )

    captured_err = io.StringIO()
    with contextlib.redirect_stderr(captured_err):
        rc = sync_sources.main(["--manifest", str(manifest)])

    assert rc == 1
    err_text = captured_err.getvalue()
    assert "secret_db_user" not in err_text
    assert "postgresql://" not in err_text
    assert "password" not in err_text.lower()
    assert "synchronization failed" in err_text.lower()
