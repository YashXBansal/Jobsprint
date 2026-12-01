import uuid
from typing import Optional, List, Dict, Any
from app.models.types import JSONType
from sqlalchemy import (
    String, Text, Integer, Float, Boolean,
    ForeignKey, UniqueConstraint, DateTime
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship
from datetime import datetime, timezone
from app.models.base import Base, UUIDMixin, TimestampMixin


class CandidateProfile(Base, UUIDMixin, TimestampMixin):
    __tablename__ = "candidate_profiles"

    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), unique=True, nullable=False
    )
    full_name: Mapped[str] = mapped_column(String(255), nullable=False)
    email: Mapped[str] = mapped_column(String(255), nullable=False)
    phone: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    location_city: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    location_country: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    headline: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    summary: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    github_url: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    linkedin_url: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    portfolio_url: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    leetcode_url: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)

    graduation_status: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    work_authorization_india: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    requires_sponsorship: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    willing_to_relocate: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    notice_period_days: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    earliest_joining_date: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    min_salary_lpa: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    preferred_salary_lpa: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    preferred_locations: Mapped[List[str]] = mapped_column(JSONType, default=list, nullable=False)
    workplace_preferences: Mapped[List[str]] = mapped_column(JSONType, default=list, nullable=False)
    target_roles: Mapped[List[str]] = mapped_column(JSONType, default=list, nullable=False)
    employment_types: Mapped[List[str]] = mapped_column(JSONType, default=list, nullable=False)
    approved_answers: Mapped[Dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    verification_metadata: Mapped[Dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)

    user = relationship("User", back_populates="profile")
    educations = relationship("Education", back_populates="profile", cascade="all, delete-orphan")
    skills = relationship("CandidateSkill", back_populates="profile", cascade="all, delete-orphan")
    projects = relationship("Project", back_populates="profile", cascade="all, delete-orphan", order_by="Project.display_order")
    certifications = relationship("Certification", back_populates="profile", cascade="all, delete-orphan")
    resumes = relationship("Resume", back_populates="profile", cascade="all, delete-orphan")
    location_preferences = relationship(
        "CandidateLocationPreference", back_populates="profile", cascade="all, delete-orphan"
    )


class Education(Base, UUIDMixin):
    __tablename__ = "educations"

    profile_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("candidate_profiles.id", ondelete="CASCADE"), nullable=False
    )
    institution: Mapped[str] = mapped_column(String(255), nullable=False)
    university: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    degree: Mapped[str] = mapped_column(String(255), nullable=False)
    field_of_study: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    cgpa: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    cgpa_scale: Mapped[Optional[float]] = mapped_column(Float, default=10.0, nullable=True)
    start_date: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    end_date: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    graduation_year: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    location: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    is_verified: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc), nullable=False)

    profile = relationship("CandidateProfile", back_populates="educations")


class Skill(Base, UUIDMixin):
    __tablename__ = "skills"

    name: Mapped[str] = mapped_column(String(120), unique=True, nullable=False)
    normalized_name: Mapped[str] = mapped_column(String(120), unique=True, nullable=False)
    category: Mapped[str] = mapped_column(String(80), default="General", nullable=False)


class CandidateSkill(Base, UUIDMixin):
    __tablename__ = "candidate_skills"
    __table_args__ = (UniqueConstraint("profile_id", "skill_id", name="uq_profile_skill"),)

    profile_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("candidate_profiles.id", ondelete="CASCADE"), nullable=False
    )
    skill_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("skills.id", ondelete="CASCADE"), nullable=False
    )
    category: Mapped[str] = mapped_column(String(80), default="General", nullable=False)
    proficiency: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    is_verified: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)

    profile = relationship("CandidateProfile", back_populates="skills")
    skill = relationship("Skill")


class Project(Base, UUIDMixin):
    __tablename__ = "projects"

    profile_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("candidate_profiles.id", ondelete="CASCADE"), nullable=False
    )
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    subtitle: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    start_date: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    end_date: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    tech_stack: Mapped[List[str]] = mapped_column(JSONType, default=list, nullable=False)
    metrics: Mapped[List[str]] = mapped_column(JSONType, default=list, nullable=False)
    bullets: Mapped[List[str]] = mapped_column(JSONType, default=list, nullable=False)
    repo_url: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    live_url: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    is_verified: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    display_order: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc), nullable=False)

    profile = relationship("CandidateProfile", back_populates="projects")


class Certification(Base, UUIDMixin):
    __tablename__ = "certifications"

    profile_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("candidate_profiles.id", ondelete="CASCADE"), nullable=False
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    issuer: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    credential_type: Mapped[str] = mapped_column(String(80), default="certification", nullable=False)
    issue_date: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    credential_url: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    is_verified: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc), nullable=False)

    profile = relationship("CandidateProfile", back_populates="certifications")