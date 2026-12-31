"""Controlled source-registry service for known ATS boards.

Phase 2.5.2 — additive to the existing JobSource storage. No schema change.

Canonical identity: (ats_provider, api_region, board_identifier).
Health fields (last_checked_at, last_success_at, failure_count) are never
modified by registry operations.
"""

from __future__ import annotations

from dataclasses import dataclass
import ipaddress
import re
from typing import Iterable, Optional
from urllib.parse import urlsplit

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.models.job import JobSource
from app.services.source_eligibility import snapshot_from_source_row

SUPPORTED_PROVIDERS = frozenset({"greenhouse", "lever", "ashby"})
ALLOWED_API_REGIONS: dict[str, frozenset[str]] = {
    "greenhouse": frozenset({"global"}),
    "lever": frozenset({"global", "eu"}),
    "ashby": frozenset({"global"}),
}
DEFAULT_API_REGION = "global"

_BOARD_TOKEN_RE = re.compile(r"^[a-zA-Z0-9_-]+$")
_DNS_LABEL_RE = re.compile(r"^[A-Za-z0-9-]+$")
_MAX_COMPANY_NAME_LEN = 255
_MAX_BOARD_IDENTIFIER_LEN = 120
_MAX_CAREERS_URL_LEN = 512
_MAX_HOSTNAME_LEN = 253
_MAX_DNS_LABEL_LEN = 63


class SourceRegistryError(ValueError):
    """Raised when registry input violates provider/identity rules."""


@dataclass(frozen=True)
class SourceRegistration:
    ats_provider: str
    company_name: str
    board_identifier: str
    api_region: str = DEFAULT_API_REGION
    careers_url: Optional[str] = None
    is_active: Optional[bool] = None  # None = leave unchanged on update


@dataclass(frozen=True)
class SyncResult:
    dry_run: bool
    created: int
    updated: int
    unchanged: int
    entries: tuple[str, ...]


def _require_str(value: object, field: str) -> str:
    if not isinstance(value, str):
        raise SourceRegistryError(
            f"{field} must be a string (got {type(value).__name__})."
        )
    return value


def _require_optional_str(value: object, field: str) -> Optional[str]:
    if value is None:
        return None
    if not isinstance(value, str):
        raise SourceRegistryError(
            f"{field} must be a string or null (got {type(value).__name__})."
        )
    return value


def _clean(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def _validate_provider(raw: object) -> str:
    provider = _require_str(raw, "ats_provider").strip().lower()
    if provider not in SUPPORTED_PROVIDERS:
        raise SourceRegistryError(
            f"Unsupported ats_provider={raw!r}; expected one of {sorted(SUPPORTED_PROVIDERS)}."
        )
    return provider


def _validate_region(provider: str, raw: object) -> str:
    if raw is None:
        return DEFAULT_API_REGION
    region_str = _require_str(raw, "api_region")
    region = region_str.strip().lower()
    if not region:
        raise SourceRegistryError(
            "api_region was provided but is empty; omit it or use 'global'."
        )
    if region not in ALLOWED_API_REGIONS[provider]:
        raise SourceRegistryError(
            f"Invalid api_region={raw!r} for provider {provider!r}; "
            f"allowed: {sorted(ALLOWED_API_REGIONS[provider])}."
        )
    return region


def _validate_board_identifier(raw: object) -> str:
    board_identifier = _clean(_require_str(raw, "board_identifier"))
    if not board_identifier:
        raise SourceRegistryError("board_identifier is required and must be non-empty.")
    if len(board_identifier) > _MAX_BOARD_IDENTIFIER_LEN:
        raise SourceRegistryError(
            f"board_identifier exceeds {_MAX_BOARD_IDENTIFIER_LEN} characters."
        )
    if not _BOARD_TOKEN_RE.match(board_identifier):
        raise SourceRegistryError(
            f"board_identifier {board_identifier!r} must match {_BOARD_TOKEN_RE.pattern}."
        )
    return board_identifier


def _validate_company_name(raw: object) -> str:
    company_name = _clean(_require_str(raw, "company_name"))
    if not company_name:
        raise SourceRegistryError("company_name is required and must be non-empty.")
    if len(company_name) > _MAX_COMPANY_NAME_LEN:
        raise SourceRegistryError(
            f"company_name exceeds {_MAX_COMPANY_NAME_LEN} characters."
        )
    return company_name


def _validate_hostname(hostname: str) -> None:
    """Validate a hostname as an IP literal or syntactically valid DNS name.

    No DNS resolution or network I/O is performed.
    """
    # IPv4 / IPv6 literal
    try:
        ipaddress.ip_address(hostname)
        return
    except ValueError:
        # Reject four-part numeric strings that look like IPv4 but failed
        # ipaddress validation (e.g. 256.256.256.256, 192.168.001.001).
        # They must not fall through to DNS-label validation.
        if re.fullmatch(r"\d+(?:\.\d+){3}", hostname):
            raise SourceRegistryError(
                "careers_url hostname is not a valid IPv4 address."
            )

    if len(hostname) > _MAX_HOSTNAME_LEN:
        raise SourceRegistryError("careers_url hostname exceeds 253 characters.")
    if hostname.startswith(".") or hostname.endswith("."):
        raise SourceRegistryError("careers_url hostname has an empty label.")
    labels = hostname.split(".")
    for label in labels:
        if not label:
            raise SourceRegistryError("careers_url hostname has an empty label.")
        if len(label) > _MAX_DNS_LABEL_LEN:
            raise SourceRegistryError(
                f"careers_url hostname label exceeds {_MAX_DNS_LABEL_LEN} characters."
            )
        if not _DNS_LABEL_RE.match(label):
            raise SourceRegistryError(
                f"careers_url hostname contains invalid characters: {label!r}."
            )
        if label.startswith("-") or label.endswith("-"):
            raise SourceRegistryError(
                f"careers_url hostname label cannot start or end with a hyphen: {label!r}."
            )


def _validate_careers_url(raw: object) -> Optional[str]:
    url = _clean(_require_optional_str(raw, "careers_url"))
    if url is None:
        return None
    if len(url) > _MAX_CAREERS_URL_LEN:
        raise SourceRegistryError(
            f"careers_url exceeds {_MAX_CAREERS_URL_LEN} characters."
        )
    if any(ch.isspace() for ch in url):
        raise SourceRegistryError("careers_url must not contain whitespace.")
    try:
        parsed = urlsplit(url)
    except ValueError as exc:
        raise SourceRegistryError(f"careers_url is malformed: {exc}") from exc
    if parsed.scheme.lower() not in ("http", "https"):
        raise SourceRegistryError("careers_url must use http or https.")
    if parsed.username is not None or parsed.password is not None:
        raise SourceRegistryError("careers_url must not contain credentials.")
    hostname = parsed.hostname
    if not hostname:
        raise SourceRegistryError("careers_url must contain a valid hostname.")
    # Reject malformed/out-of-range ports.
    try:
        _ = parsed.port
    except ValueError as exc:
        raise SourceRegistryError(f"careers_url has an invalid port: {exc}") from exc
    _validate_hostname(hostname)
    return url


def _validate_is_active(raw: object) -> Optional[bool]:
    if raw is None:
        return None
    if not isinstance(raw, bool):
        raise SourceRegistryError(
            f"is_active must be a boolean or null (got {type(raw).__name__})."
        )
    return raw


def validate_registration(reg: "SourceRegistration") -> "SourceRegistration":
    if not isinstance(reg, SourceRegistration):
        raise SourceRegistryError("Expected a SourceRegistration instance.")
    provider = _validate_provider(reg.ats_provider)
    region = _validate_region(provider, reg.api_region)
    company_name = _validate_company_name(reg.company_name)
    board_identifier = _validate_board_identifier(reg.board_identifier)
    careers_url = _validate_careers_url(reg.careers_url)
    is_active = _validate_is_active(reg.is_active)
    return SourceRegistration(
        ats_provider=provider,
        company_name=company_name,
        board_identifier=board_identifier,  # casing preserved
        api_region=region,
        careers_url=careers_url,
        is_active=is_active,
    )


def validate_identity(
    ats_provider: object, api_region: object, board_identifier: object
) -> tuple[str, str, str]:
    """Validate and normalize a canonical identity triple."""
    provider = _validate_provider(ats_provider)
    region = _validate_region(provider, api_region)
    board = _validate_board_identifier(board_identifier)
    return provider, region, board


class SourceRegistryService:
    """Idempotent registry operations over the existing JobSource model."""

    def __init__(self, session: Session) -> None:
        self._session = session

    # --- lookups ---------------------------------------------------------

    def get_source(
        self,
        ats_provider: object,
        api_region: object,
        board_identifier: object,
    ) -> Optional[JobSource]:
        provider, region, board = validate_identity(
            ats_provider, api_region, board_identifier
        )
        stmt = select(JobSource).where(
            JobSource.ats_provider == provider,
            JobSource.api_region == region,
            JobSource.board_identifier == board,
        )
        return self._session.execute(stmt).scalar_one_or_none()

    def list_sources(self, *, active_only: bool = False) -> list[JobSource]:
        stmt = select(JobSource).order_by(
            JobSource.ats_provider.asc(),
            JobSource.api_region.asc(),
            JobSource.company_name.asc(),
        )
        if active_only:
            stmt = stmt.where(JobSource.is_active.is_(True))
        return list(self._session.execute(stmt).scalars().all())

    # --- mutations -------------------------------------------------------

    def _db_now_expression(self):
        bind = self._session.get_bind()
        if bind.dialect.name == "postgresql":
            return func.clock_timestamp()
        return func.now()

    def _refresh_dispatch_eligible_at(
        self, source: JobSource, *, initialize_schedule: bool = False
    ) -> None:
        """Set activation timestamps from the database clock.

        Writes the timestamp with an explicit SQL update so the value is
        produced by the database clock (never an application-clock Python
        default), then refreshes the ORM attribute to observe the persisted
        value. Pending source metadata changes are flushed first so the
        activation/repair transition and timestamp land in the same
        transaction/savepoint and remain rollback-safe.
        """
        self._session.flush()
        values = {"dispatch_eligible_at": self._db_now_expression()}
        refresh_fields = ["dispatch_eligible_at"]
        if initialize_schedule:
            values["next_discovery_at"] = self._db_now_expression()
            refresh_fields.append("next_discovery_at")
        self._session.execute(
            update(JobSource)
            .where(JobSource.id == source.id)
            .values(**values)
            .execution_options(synchronize_session=False)
        )
        self._session.refresh(source, attribute_names=refresh_fields)

    def _get_source_locked(
        self, provider: str, region: str, board: str
    ) -> Optional[JobSource]:
        return self._session.execute(
            select(JobSource)
            .where(
                JobSource.ats_provider == provider,
                JobSource.api_region == region,
                JobSource.board_identifier == board,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        ).scalar_one_or_none()

    def register_source(self, reg: SourceRegistration) -> tuple[JobSource, str]:
        """Idempotent upsert by canonical identity.

        Returns (source, outcome) where outcome is one of
        'created' | 'updated' | 'unchanged'.
        """
        valid = validate_registration(reg)
        source = self._get_source_locked(
            valid.ats_provider, valid.api_region, valid.board_identifier
        )
        if source is None:
            source = JobSource(
                ats_provider=valid.ats_provider,
                api_region=valid.api_region,
                board_identifier=valid.board_identifier,
                company_name=valid.company_name,
                careers_url=valid.careers_url,
                is_active=True if valid.is_active is None else valid.is_active,
                failure_count=0,
            )
            self._session.add(source)
            self._session.flush()
            # The database server default covers direct inserts. Use an
            # explicit database wall-clock update here so PostgreSQL gets
            # clock_timestamp() rather than transaction-start now().
            self._refresh_dispatch_eligible_at(source, initialize_schedule=True)
            return source, "created"

        changed = self._apply_updates(source, valid)
        self._session.flush()
        return source, ("updated" if changed else "unchanged")

    def set_active(
        self,
        ats_provider: object,
        api_region: object,
        board_identifier: object,
        is_active: object,
    ) -> JobSource:
        if not isinstance(is_active, bool):
            raise SourceRegistryError(
                f"is_active must be a boolean (got {type(is_active).__name__})."
            )
        provider, region, board = validate_identity(
            ats_provider, api_region, board_identifier
        )
        source = self._get_source_locked(provider, region, board)
        if source is None:
            raise SourceRegistryError(
                f"Source not found for ({provider}, {region}, {board})."
            )
        was_active = bool(source.is_active)
        source.is_active = is_active
        if not was_active and is_active:
            self._refresh_dispatch_eligible_at(source, initialize_schedule=True)
        else:
            self._session.flush()
        return source

    def sync_manifest(
        self,
        entries: Iterable[SourceRegistration],
        *,
        dry_run: bool = False,
    ) -> SyncResult:
        """Validate all entries, then apply atomically in one transaction."""
        validated: list[SourceRegistration] = []
        seen: set[tuple[str, str, str]] = set()
        for entry in entries:
            v = validate_registration(entry)
            key = (v.ats_provider, v.api_region, v.board_identifier)
            if key in seen:
                raise SourceRegistryError(
                    f"Duplicate source identity in manifest: {key}."
                )
            seen.add(key)
            validated.append(v)

        if dry_run:
            outcomes = self._plan_outcomes(validated)
            return self._summarize(outcomes, dry_run=True)

        if not validated:
            return SyncResult(dry_run=False, created=0, updated=0, unchanged=0, entries=())

        try:
            with self._session.begin():
                outcomes: list[tuple[SourceRegistration, str]] = []
                for v in validated:
                    _, outcome = self.register_source(v)
                    outcomes.append((v, outcome))
            return self._summarize(outcomes, dry_run=False)
        except SourceRegistryError:
            raise
        except (IntegrityError, SQLAlchemyError) as exc:
            raise SourceRegistryError(
                "Manifest synchronization failed and was rolled back."
            ) from exc

    # --- internals -------------------------------------------------------

    def _apply_updates(self, source: JobSource, valid: SourceRegistration) -> bool:
        """Apply permitted metadata updates. Returns True if anything changed."""
        was_active = bool(source.is_active)
        was_discoverable = snapshot_from_source_row(source) is not None
        changed = False
        if source.company_name != valid.company_name:
            source.company_name = valid.company_name
            changed = True
        if valid.careers_url is not None and source.careers_url != valid.careers_url:
            source.careers_url = valid.careers_url
            changed = True
        if valid.is_active is not None and source.is_active != valid.is_active:
            source.is_active = valid.is_active
            changed = True

        if changed and source.is_active is True:
            became_active = not was_active
            repaired_active = (
                was_active
                and not was_discoverable
                and snapshot_from_source_row(source) is not None
            )
            if became_active:
                self._refresh_dispatch_eligible_at(
                    source,
                    initialize_schedule=True,
                )
            elif repaired_active:
                self._refresh_dispatch_eligible_at(
                    source,
                    initialize_schedule=True,
                )
        return changed

    def _plan_outcomes(
        self, validated: list[SourceRegistration]
    ) -> list[tuple[SourceRegistration, str]]:
        outcomes: list[tuple[SourceRegistration, str]] = []
        for v in validated:
            existing = self.get_source(v.ats_provider, v.api_region, v.board_identifier)
            if existing is None:
                outcomes.append((v, "would-create"))
                continue
            would_change = (
                existing.company_name != v.company_name
                or (
                    v.careers_url is not None
                    and existing.careers_url != v.careers_url
                )
                or (
                    v.is_active is not None
                    and existing.is_active != v.is_active
                )
            )
            outcomes.append((v, "would-update" if would_change else "would-unchanged"))
        return outcomes

    @staticmethod
    def _summarize(
        outcomes: list[tuple[SourceRegistration, str]], *, dry_run: bool
    ) -> SyncResult:
        created = sum(
            1 for _, label in outcomes if label in ("created", "would-create")
        )
        updated = sum(
            1 for _, label in outcomes if label in ("updated", "would-update")
        )
        unchanged = sum(
            1 for _, label in outcomes if label in ("unchanged", "would-unchanged")
        )
        entry_labels = tuple(
            f"{v.ats_provider}/{v.api_region}/{v.board_identifier}: {label}"
            for v, label in outcomes
        )
        return SyncResult(
            dry_run=dry_run,
            created=created,
            updated=updated,
            unchanged=unchanged,
            entries=entry_labels,
        )
