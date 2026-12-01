from typing import List
from fastapi import APIRouter, Depends, UploadFile, File, Form
from fastapi.responses import Response
from sqlalchemy.orm import Session
from app.core.database import get_db
from app.api.deps import get_current_user
from app.models.user import User
from app.schemas.profile import ProfileResponse, ProfileUpdateRequest
from app.schemas.resume import ResumeResponse
from app.services.profile_service import ProfileService

router = APIRouter(prefix="/profile", tags=["Candidate Profile & Resumes"])
profile_service = ProfileService()


@router.get("", response_model=ProfileResponse)
def get_profile(current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    profile = profile_service.get_or_create_profile(db, current_user)
    return profile_service.serialize_profile(profile)


@router.patch("", response_model=ProfileResponse)
def update_profile(
    payload: ProfileUpdateRequest,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    return profile_service.update_profile(db, current_user, payload)


@router.post("/resume")
async def upload_resume(
    file: UploadFile = File(...),
    replace_profile_sections: bool = Form(True),
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    file_bytes = await file.read()
    resume, updated_profile = profile_service.ingest_resume(
        db=db,
        user=current_user,
        filename=file.filename or "resume.pdf",
        content_type=file.content_type or "application/pdf",
        file_bytes=file_bytes,
        replace_profile_sections=replace_profile_sections,
    )
    return {
        "resume": ResumeResponse.model_validate(resume),
        "profile": updated_profile,
    }


@router.get("/resumes", response_model=List[ResumeResponse])
def list_resumes(current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    resumes = profile_service.get_resumes(db, current_user)
    return [ResumeResponse.model_validate(r) for r in resumes]


@router.get("/resumes/versions/{version_id}/download")
def download_resume_version(
    version_id: str,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    content, filename, mime_type = profile_service.get_resume_version_file(db, current_user, version_id)
    return Response(
        content=content,
        media_type=mime_type,
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )