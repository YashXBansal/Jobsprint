import uuid
from typing import Optional, List, Dict, Any
from datetime import datetime
from pydantic import BaseModel, Field


class EducationSchema(BaseModel):
    id: Optional[uuid.UUID] = None
    institution: str
    university: Optional[str] = None
    degree: str
    field_of_study: Optional[str] = None
    cgpa: Optional[float] = None
    cgpa_scale: Optional[float] = 10.0
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    graduation_year: Optional[int] = None
    location: Optional[str] = None
    is_verified: bool = False

    model_config = {"from_attributes": True}


class SkillItemSchema(BaseModel):
    name: str
    category: str = "General"
    proficiency: Optional[str] = None
    is_verified: bool = False


class ProjectSchema(BaseModel):
    id: Optional[uuid.UUID] = None
    title: str
    subtitle: Optional[str] = None
    description: Optional[str] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    tech_stack: List[str] = Field(default_factory=list)
    metrics: List[str] = Field(default_factory=list)
    bullets: List[str] = Field(default_factory=list)
    repo_url: Optional[str] = None
    live_url: Optional[str] = None
    is_verified: bool = False
    display_order: int = 0

    model_config = {"from_attributes": True}


class CertificationSchema(BaseModel):
    id: Optional[uuid.UUID] = None
    name: str
    issuer: Optional[str] = None
    credential_type: str = "certification"
    issue_date: Optional[str] = None
    description: Optional[str] = None
    credential_url: Optional[str] = None
    is_verified: bool = False

    model_config = {"from_attributes": True}

class ProfileUpdateRequest(BaseModel):
    full_name: Optional[str] = None
    phone: Optional[str] = None
    location_city: Optional[str] = None
    location_country: Optional[str] = None
    headline: Optional[str] = None
    summary: Optional[str] = None
    github_url: Optional[str] = None
    linkedin_url: Optional[str] = None
    portfolio_url: Optional[str] = None
    leetcode_url: Optional[str] = None

    graduation_status: Optional[str] = None
    work_authorization_india: Optional[bool] = None
    requires_sponsorship: Optional[bool] = None
    willing_to_relocate: Optional[bool] = None
    notice_period_days: Optional[int] = None
    earliest_joining_date: Optional[str] = None
    min_salary_lpa: Optional[float] = None
    preferred_salary_lpa: Optional[float] = None

    preferred_locations: Optional[List[str]] = None
    workplace_preferences: Optional[List[str]] = None
    target_roles: Optional[List[str]] = None
    employment_types: Optional[List[str]] = None
    approved_answers: Optional[Dict[str, Any]] = None

    educations: Optional[List[EducationSchema]] = None
    skills: Optional[List[SkillItemSchema]] = None
    projects: Optional[List[ProjectSchema]] = None
    certifications: Optional[List[CertificationSchema]] = None
    mark_onboarding_complete: Optional[bool] = None


class ProfileResponse(BaseModel):
    id: uuid.UUID
    user_id: uuid.UUID
    full_name: str
    email: str
    phone: Optional[str]
    location_city: Optional[str]
    location_country: Optional[str]
    headline: Optional[str]
    summary: Optional[str]
    github_url: Optional[str]
    linkedin_url: Optional[str]
    portfolio_url: Optional[str]
    leetcode_url: Optional[str]

    graduation_status: Optional[str]
    work_authorization_india: Optional[bool]
    requires_sponsorship: Optional[bool]
    willing_to_relocate: Optional[bool]
    notice_period_days: Optional[int]
    earliest_joining_date: Optional[str]
    min_salary_lpa: Optional[float]
    preferred_salary_lpa: Optional[float]

    preferred_locations: List[str]
    workplace_preferences: List[str]
    target_roles: List[str]
    employment_types: List[str]
    approved_answers: Dict[str, Any]
    verification_metadata: Dict[str, Any]

    educations: List[EducationSchema]
    skills: List[SkillItemSchema]
    projects: List[ProjectSchema]
    certifications: List[CertificationSchema]
    updated_at: datetime