from __future__ import annotations

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

AtsProvider = Literal["greenhouse", "lever", "ashby"]
EntryLevelClassification = Literal[
    "likely_entry_level",
    "not_entry_level",
    "unknown",
    "needs_review",
]


class JobIngestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    url: str = Field(
        ...,
        min_length=1,
        max_length=2048,
        description="Raw submitted ATS job posting URL.",
    )
    company_name: str | None = Field(
        default=None,
        max_length=255,
        description=(
            "Optional company name fallback used only when a new source lacks "
            "verified company metadata; never overrides an existing verified name."
        ),
    )

    @field_validator("url")
    @classmethod
    def _reject_whitespace_only_url(cls, value: str) -> str:
        if value.strip() == "":
            raise ValueError("url must not be blank or whitespace-only.")
        return value

    @field_validator("company_name")
    @classmethod
    def _reject_whitespace_only_company_name(cls, value: str | None) -> str | None:
        if value is not None and value.strip() == "":
            raise ValueError("company_name must not be blank or whitespace-only when supplied.")
        return value


class JobSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    title: str
    normalized_title: str
    company_name: str
    description_html: str | None = None
    description_text: str | None = None
    location_raw: str | None = None
    location_normalized: str | None = None
    entry_level_classification: str
    created_at: datetime
    updated_at: datetime


class JobSourcePostingSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    job_id: UUID
    source_id: UUID
    external_job_id: str | None = None
    requisition_id: str | None = None
    source_url: str
    apply_url: str | None = None
    canonical_url: str
    published_at: datetime | None = None
    first_seen_at: datetime
    last_seen_at: datetime
    last_verified_at: datetime | None = None
    closed_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


class JobSourceSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    company_name: str
    ats_provider: AtsProvider
    board_identifier: str | None = None
    api_region: str
    careers_url: str | None = None
    is_active: bool
    failure_count: int
    created_at: datetime
    updated_at: datetime


class JobIngestResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    created: bool
    job: JobSummary
    posting: JobSourcePostingSummary
    source: JobSourceSummary


class PaginatedJobsResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[JobSummary]
    total: int
    page: int
    page_size: int
    has_next: bool


class JobPostingDetail(BaseModel):
    model_config = ConfigDict(extra="forbid")

    posting: JobSourcePostingSummary
    source: JobSourceSummary


class JobDetailResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job: JobSummary
    postings: list[JobPostingDetail]