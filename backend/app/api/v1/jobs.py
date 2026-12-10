from __future__ import annotations

import logging
from typing import Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session, selectinload

from app.api.deps import get_current_user
from app.core.database import SessionLocal, get_db
from app.core.exceptions import NotFoundError
from app.models.job import Job, JobSource, JobSourcePosting
from app.models.user import User
from app.schemas.job import (
    AtsProvider,
    EntryLevelClassification,
    JobDetailResponse,
    JobIngestRequest,
    JobIngestResponse,
    JobPostingDetail,
    JobSourcePostingSummary,
    JobSourceSummary,
    JobSummary,
    PaginatedJobsResponse,
)
from app.services.job_ingestion_service import (
    AtsRetrievalError,
    IngestionPersistenceError,
    JobIngestionError,
    JobIngestionService,
    MissingCompanyNameError,
    PostingIdentityConflictError,
    PostingNormalizationError,
    UnsupportedOrInvalidJobUrlError,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/jobs", tags=["Jobs"])


def get_job_ingestion_service() -> JobIngestionService:
    return JobIngestionService(session_factory=SessionLocal)


@router.post(
    "/manual",
    response_model=JobIngestResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        status.HTTP_200_OK: {
            "model": JobIngestResponse,
            "description": "Posting already persisted; idempotent ingestion result returned.",
        },
        status.HTTP_201_CREATED: {
            "model": JobIngestResponse,
            "description": "New job posting ingested and persisted.",
        },
        status.HTTP_400_BAD_REQUEST: {
            "description": "Invalid or unsupported ATS posting URL.",
        },
        status.HTTP_401_UNAUTHORIZED: {
            "description": "Missing, invalid, expired, or inactive user authentication.",
        },
        status.HTTP_409_CONFLICT: {
            "description": "Incoming posting conflicts with existing source identity.",
        },
        status.HTTP_422_UNPROCESSABLE_ENTITY: {
            "description": "Request validation failed, company identity could not be established, or posting could not be normalized.",
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Internal persistence or server failure.",
        },
        status.HTTP_502_BAD_GATEWAY: {
            "description": "ATS provider failed to supply a valid posting.",
        },
    },
)
def ingest_manual_job(
    payload: JobIngestRequest,
    response: Response,
    current_user: User = Depends(get_current_user),
    ingestion_service: JobIngestionService = Depends(get_job_ingestion_service),
) -> JobIngestResponse:
    try:
        result = ingestion_service.ingest(payload)
    except UnsupportedOrInvalidJobUrlError as exc:
        logger.warning(
            "Manual job ingestion rejected due to unsupported or invalid URL (user_id=%s).",
            current_user.id,
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid or unsupported ATS posting URL.",
        ) from exc
    except MissingCompanyNameError as exc:
        logger.warning(
            "Manual job ingestion failed due to missing company identity (user_id=%s).",
            current_user.id,
        )
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Required company identity could not be established.",
        ) from exc
    except PostingNormalizationError as exc:
        logger.warning(
            "Manual job ingestion failed during posting normalization (user_id=%s).",
            current_user.id,
        )
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Posting could not be normalized.",
        ) from exc
    except PostingIdentityConflictError as exc:
        logger.warning(
            "Manual job ingestion failed due to posting identity conflict (user_id=%s).",
            current_user.id,
        )
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Incoming posting conflicts with existing source identity.",
        ) from exc
    except AtsRetrievalError as exc:
        logger.warning(
            "Manual job ingestion failed during upstream ATS retrieval (user_id=%s).",
            current_user.id,
        )
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="ATS provider failed to supply a valid posting.",
        ) from exc
    except IngestionPersistenceError as exc:
        logger.error(
            "Manual job ingestion failed during database persistence (user_id=%s).",
            current_user.id,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal persistence failure.",
        ) from exc
    except JobIngestionError as exc:
        logger.error(
            "Manual job ingestion failed with domain ingestion error (user_id=%s).",
            current_user.id,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal persistence failure.",
        ) from exc
    except Exception as exc:
        logger.error(
            "Manual job ingestion encountered an unexpected error (user_id=%s).",
            current_user.id,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error.",
        ) from exc

    response.status_code = status.HTTP_201_CREATED if result.created else status.HTTP_200_OK
    return result


@router.get(
    "",
    response_model=PaginatedJobsResponse,
    status_code=status.HTTP_200_OK,
    responses={
        status.HTTP_401_UNAUTHORIZED: {
            "description": "Missing, invalid, expired, or inactive user authentication.",
        },
    },
)
def list_jobs(
    page: int = Query(default=1, ge=1, description="1-based page number."),
    page_size: int = Query(default=20, ge=1, le=100, description="Number of jobs per page (1-100)."),
    entry_level_classification: Optional[EntryLevelClassification] = Query(
        default=None,
        description="Optional exact-match filter on entry-level classification.",
    ),
    ats_provider: Optional[AtsProvider] = Query(
        default=None,
        description="Optional exact-match filter on associated ATS provider.",
    ),
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> PaginatedJobsResponse:
    filters = []
    if entry_level_classification is not None:
        filters.append(Job.entry_level_classification == entry_level_classification)
    if ats_provider is not None:
        filters.append(
            Job.postings.any(
                JobSourcePosting.source.has(JobSource.ats_provider == ats_provider)
            )
        )

    total_stmt = select(func.count(Job.id))
    if filters:
        total_stmt = total_stmt.where(*filters)
    total = int(db.execute(total_stmt).scalar_one())

    offset = (page - 1) * page_size
    jobs_stmt = (
        select(Job)
        .where(*filters)
        .order_by(Job.created_at.desc(), Job.id.desc())
        .offset(offset)
        .limit(page_size)
    )
    jobs = list(db.execute(jobs_stmt).scalars().all())

    items = [JobSummary.model_validate(job, from_attributes=True) for job in jobs]
    has_next = (page * page_size) < total

    return PaginatedJobsResponse(
        items=items,
        total=total,
        page=page,
        page_size=page_size,
        has_next=has_next,
    )


@router.get(
    "/{job_id}",
    response_model=JobDetailResponse,
    status_code=status.HTTP_200_OK,
    responses={
        status.HTTP_401_UNAUTHORIZED: {
            "description": "Missing, invalid, expired, or inactive user authentication.",
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "Job not found.",
        },
    },
)
def get_job_detail(
    job_id: UUID,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> JobDetailResponse:
    stmt = (
        select(Job)
        .options(
            selectinload(Job.postings).selectinload(JobSourcePosting.source)
        )
        .where(Job.id == job_id)
    )
    job = db.execute(stmt).scalar_one_or_none()
    if job is None:
        raise NotFoundError("Job not found.")

    ordered_postings = sorted(
        job.postings,
        key=lambda p: (p.first_seen_at, p.id),
        reverse=True,
    )

    posting_details = [
        JobPostingDetail(
            posting=JobSourcePostingSummary.model_validate(posting, from_attributes=True),
            source=JobSourceSummary.model_validate(posting.source, from_attributes=True),
        )
        for posting in ordered_postings
    ]

    return JobDetailResponse(
        job=JobSummary.model_validate(job, from_attributes=True),
        postings=posting_details,
    )