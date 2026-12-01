import uuid
from typing import Dict, Any
from datetime import datetime, timezone
from sqlalchemy import String, Text, Integer, Boolean, ForeignKey, UniqueConstraint, DateTime
from app.models.types import JSONType
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship
from app.models.base import Base, UUIDMixin, TimestampMixin


class Resume(Base, UUIDMixin, TimestampMixin):
    __tablename__ = "resumes"

    profile_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("candidate_profiles.id", ondelete="CASCADE"), nullable=False
    )
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    track: Mapped[str] = mapped_column(String(80), default="master", nullable=False)
    is_master: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    active_version_number: Mapped[int] = mapped_column(Integer, default=1, nullable=False)

    profile = relationship("CandidateProfile", back_populates="resumes")
    versions = relationship(
        "ResumeVersion", back_populates="resume", cascade="all, delete-orphan", order_by="ResumeVersion.version_number.desc()"
    )


class ResumeVersion(Base, UUIDMixin):
    __tablename__ = "resume_versions"
    __table_args__ = (UniqueConstraint("resume_id", "version_number", name="uq_resume_version_number"),)

    resume_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("resumes.id", ondelete="CASCADE"), nullable=False
    )
    version_number: Mapped[int] = mapped_column(Integer, nullable=False)
    original_filename: Mapped[str] = mapped_column(String(255), nullable=False)
    file_path: Mapped[str] = mapped_column(String(512), nullable=False)
    file_mime_type: Mapped[str] = mapped_column(String(100), nullable=False)
    file_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    raw_extracted_text: Mapped[str] = mapped_column(Text, nullable=False)
    structured_data: Mapped[Dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    parser_mode: Mapped[str] = mapped_column(String(50), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc), nullable=False)

    resume = relationship("Resume", back_populates="versions")