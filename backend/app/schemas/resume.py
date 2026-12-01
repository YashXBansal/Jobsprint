import uuid
from typing import Optional, List, Dict, Any
from datetime import datetime
from pydantic import BaseModel, Field
from app.schemas.profile import EducationSchema, SkillItemSchema, ProjectSchema, CertificationSchema


class ExtractedResumePayload(BaseModel):
    """Strict schema returned by ResumeParser. Never fabricates unknown fields."""
    full_name: Optional[str] = None
    email: Optional[str] = None
    phone: Optional[str] = None
    location_city: Optional[str] = None
    location_country: Optional[str] = None
    headline: Optional[str] = None
    summary: Optional[str] = None
    github_url: Optional[str] = None
    linkedin_url: Optional[str] = None
    portfolio_url: Optional[str] = None
    leetcode_url: Optional[str] = None
    educations: List[EducationSchema] = Field(default_factory=list)
    skills: List[SkillItemSchema] = Field(default_factory=list)
    projects: List[ProjectSchema] = Field(default_factory=list)
    certifications: List[CertificationSchema] = Field(default_factory=list)
    fields_needing_confirmation: List[str] = Field(default_factory=list)


class ResumeVersionResponse(BaseModel):
    id: uuid.UUID
    version_number: int
    original_filename: str
    file_mime_type: str
    file_sha256: str
    parser_mode: str
    structured_data: Dict[str, Any]
    created_at: datetime

    model_config = {"from_attributes": True}


class ResumeResponse(BaseModel):
    id: uuid.UUID
    title: str
    track: str
    is_master: bool
    active_version_number: int
    created_at: datetime
    updated_at: datetime
    versions: List[ResumeVersionResponse]

    model_config = {"from_attributes": True}