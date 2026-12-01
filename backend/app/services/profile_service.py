from sqlalchemy.orm import Session
from app.models.user import User
from app.models.profile import CandidateProfile, Education, Skill, CandidateSkill, Project, Certification
from app.models.resume import Resume, ResumeVersion
from app.models.audit import AuditLog
from app.schemas.profile import ProfileUpdateRequest, ProfileResponse, EducationSchema, SkillItemSchema, ProjectSchema, CertificationSchema
from app.services.storage_service import StorageService
from app.services.resume_parser import ResumeParser
from app.core.exceptions import BadRequestError, NotFoundError


class ProfileService:
    def __init__(self) -> None:
        self.storage = StorageService()
        self.parser = ResumeParser()

    def get_or_create_profile(self, db: Session, user: User) -> CandidateProfile:
        profile = db.query(CandidateProfile).filter(CandidateProfile.user_id == user.id).first()
        if not profile:
            profile = CandidateProfile(user_id=user.id, full_name=user.full_name, email=user.email)
            db.add(profile)
            db.commit()
            db.refresh(profile)
        return profile

    def serialize_profile(self, profile: CandidateProfile) -> ProfileResponse:
        return ProfileResponse(
            id=profile.id,
            user_id=profile.user_id,
            full_name=profile.full_name,
            email=profile.email,
            phone=profile.phone,
            location_city=profile.location_city,
            location_country=profile.location_country,
            headline=profile.headline,
            summary=profile.summary,
            github_url=profile.github_url,
            linkedin_url=profile.linkedin_url,
            portfolio_url=profile.portfolio_url,
            leetcode_url=profile.leetcode_url,
            graduation_status=profile.graduation_status,
            work_authorization_india=profile.work_authorization_india,
            requires_sponsorship=profile.requires_sponsorship,
            willing_to_relocate=profile.willing_to_relocate,
            notice_period_days=profile.notice_period_days,
            earliest_joining_date=profile.earliest_joining_date,
            min_salary_lpa=profile.min_salary_lpa,
            preferred_salary_lpa=profile.preferred_salary_lpa,
            preferred_locations=profile.preferred_locations or [],
            workplace_preferences=profile.workplace_preferences or [],
            target_roles=profile.target_roles or [],
            employment_types=profile.employment_types or [],
            approved_answers=profile.approved_answers or {},
            verification_metadata=profile.verification_metadata or {},
            educations=[EducationSchema.model_validate(e) for e in profile.educations],
            skills=[
                SkillItemSchema(
                    name=cs.skill.name,
                    category=cs.category,
                    proficiency=cs.proficiency,
                    is_verified=cs.is_verified,
                )
                for cs in profile.skills
            ],
            projects=[ProjectSchema.model_validate(p) for p in profile.projects],
            certifications=[CertificationSchema.model_validate(c) for c in profile.certifications],
            updated_at=profile.updated_at,
        )

    def ingest_resume(
        self, db: Session, user: User, filename: str, content_type: str, file_bytes: bytes, replace_profile_sections: bool = True
    ) -> tuple[Resume, ProfileResponse]:
        if not filename.lower().endswith((".pdf", ".docx")):
            raise BadRequestError("Only PDF (.pdf) and Word (.docx) resumes are accepted.")
        if len(file_bytes) == 0:
            raise BadRequestError("Uploaded file is empty.")
        if len(file_bytes) > 10 * 1024 * 1024:
            raise BadRequestError("Resume file exceeds 10MB limit.")

        try:
            raw_text = self.parser.extract_text(filename, file_bytes)
        except Exception as exc:
            raise BadRequestError(f"Failed to read resume file: {str(exc)}")

        if len(raw_text.strip()) < 30:
            raise BadRequestError("Could not extract sufficient text from resume. Ensure it is not a scanned image-only PDF.")

        profile = self.get_or_create_profile(db, user)
        extracted, parser_mode = self.parser.parse_resume(raw_text, profile.full_name, profile.email)
        relative_path, sha256 = self.storage.save_resume_file(user.id, filename, file_bytes)

        # Maintain version history on canonical Master Resume
        master_resume = (
            db.query(Resume)
            .filter(Resume.profile_id == profile.id, Resume.is_master.is_(True))
            .first()
        )
        if not master_resume:
            master_resume = Resume(
                profile_id=profile.id,
                title="Canonical Master Resume",
                track="master",
                is_master=True,
                active_version_number=1,
            )
            db.add(master_resume)
            db.flush()
            next_version = 1
        else:
            next_version = master_resume.active_version_number + 1
            master_resume.active_version_number = next_version

        version = ResumeVersion(
            resume_id=master_resume.id,
            version_number=next_version,
            original_filename=filename,
            file_path=relative_path,
            file_mime_type=content_type or "application/octet-stream",
            file_sha256=sha256,
            raw_extracted_text=raw_text,
            structured_data=extracted.model_dump(),
            parser_mode=parser_mode,
        )
        db.add(version)

        if replace_profile_sections:
            if extracted.full_name:
                profile.full_name = extracted.full_name
            if extracted.phone:
                profile.phone = extracted.phone
            if extracted.location_city:
                profile.location_city = extracted.location_city
            if extracted.location_country:
                profile.location_country = extracted.location_country
            if extracted.headline:
                profile.headline = extracted.headline
            if extracted.summary:
                profile.summary = extracted.summary
            if extracted.github_url:
                profile.github_url = extracted.github_url
            if extracted.linkedin_url:
                profile.linkedin_url = extracted.linkedin_url
            if extracted.portfolio_url:
                profile.portfolio_url = extracted.portfolio_url
            if extracted.leetcode_url:
                profile.leetcode_url = extracted.leetcode_url

            self._replace_educations(db, profile, extracted.educations)
            self._replace_skills(db, profile, extracted.skills)
            self._replace_projects(db, profile, extracted.projects)
            self._replace_certifications(db, profile, extracted.certifications)

            profile.verification_metadata = {
                "last_resume_version": next_version,
                "parser_mode": parser_mode,
                "fields_needing_confirmation": extracted.fields_needing_confirmation,
                "profile_reviewed_by_candidate": False,
            }

        db.add(
            AuditLog(
                user_id=user.id,
                action="resume.uploaded",
                entity_type="resume",
                entity_id=str(master_resume.id),
                details={"version": next_version, "filename": filename, "parser_mode": parser_mode},
            )
        )
        db.commit()
        db.refresh(master_resume)
        db.refresh(profile)
        return master_resume, self.serialize_profile(profile)

    def update_profile(self, db: Session, user: User, payload: ProfileUpdateRequest) -> ProfileResponse:
        profile = self.get_or_create_profile(db, user)
        scalar_fields = [
            "full_name", "phone", "location_city", "location_country", "headline", "summary",
            "github_url", "linkedin_url", "portfolio_url", "leetcode_url",
            "graduation_status", "work_authorization_india", "requires_sponsorship",
            "willing_to_relocate", "notice_period_days", "earliest_joining_date",
            "min_salary_lpa", "preferred_salary_lpa",
            "preferred_locations", "workplace_preferences", "target_roles",
            "employment_types", "approved_answers",
        ]
        for field in scalar_fields:
            val = getattr(payload, field)
            if val is not None:
                setattr(profile, field, val)

        if payload.educations is not None:
            self._replace_educations(db, profile, payload.educations, force_verified=True)
        if payload.skills is not None:
            self._replace_skills(db, profile, payload.skills, force_verified=True)
        if payload.projects is not None:
            self._replace_projects(db, profile, payload.projects, force_verified=True)
        if payload.certifications is not None:
            self._replace_certifications(db, profile, payload.certifications, force_verified=True)

        meta = dict(profile.verification_metadata or {})
        meta["profile_reviewed_by_candidate"] = True
        profile.verification_metadata = meta

        if payload.mark_onboarding_complete:
            user.onboarding_completed = True

        db.add(AuditLog(user_id=user.id, action="profile.updated", entity_type="candidate_profile", entity_id=str(profile.id)))
        db.commit()
        db.refresh(profile)
        return self.serialize_profile(profile)

    def get_resumes(self, db: Session, user: User) -> list[Resume]:
        profile = self.get_or_create_profile(db, user)
        return db.query(Resume).filter(Resume.profile_id == profile.id).all()

    def get_resume_version_file(self, db: Session, user: User, version_id: str) -> tuple[bytes, str, str]:
        profile = self.get_or_create_profile(db, user)
        version = (
            db.query(ResumeVersion)
            .join(Resume)
            .filter(ResumeVersion.id == version_id, Resume.profile_id == profile.id)
            .first()
        )
        if not version:
            raise NotFoundError("Resume version not found.")
        content = self.storage.read_file(version.file_path)
        return content, version.original_filename, version.file_mime_type

    def _replace_educations(self, db: Session, profile: CandidateProfile, items: list[EducationSchema], force_verified: bool = False) -> None:
        db.query(Education).filter(Education.profile_id == profile.id).delete()
        for item in items:
            db.add(
                Education(
                    profile_id=profile.id,
                    institution=item.institution,
                    university=item.university,
                    degree=item.degree,
                    field_of_study=item.field_of_study,
                    cgpa=item.cgpa,
                    cgpa_scale=item.cgpa_scale,
                    start_date=item.start_date,
                    end_date=item.end_date,
                    graduation_year=item.graduation_year,
                    location=item.location,
                    is_verified=True if force_verified else item.is_verified,
                )
            )

    def _replace_skills(self, db: Session, profile: CandidateProfile, items: list[SkillItemSchema], force_verified: bool = False) -> None:
        db.query(CandidateSkill).filter(CandidateSkill.profile_id == profile.id).delete()
        seen = set()
        for item in items:
            norm = item.name.strip().lower()
            if not norm or norm in seen:
                continue
            seen.add(norm)
            skill = db.query(Skill).filter(Skill.normalized_name == norm).first()
            if not skill:
                skill = Skill(name=item.name.strip(), normalized_name=norm, category=item.category or "General")
                db.add(skill)
                db.flush()
            db.add(
                CandidateSkill(
                    profile_id=profile.id,
                    skill_id=skill.id,
                    category=item.category or skill.category,
                    proficiency=item.proficiency,
                    is_verified=True if force_verified else item.is_verified,
                )
            )

    def _replace_projects(self, db: Session, profile: CandidateProfile, items: list[ProjectSchema], force_verified: bool = False) -> None:
        db.query(Project).filter(Project.profile_id == profile.id).delete()
        for idx, item in enumerate(items):
            db.add(
                Project(
                    profile_id=profile.id,
                    title=item.title,
                    subtitle=item.subtitle,
                    description=item.description,
                    tech_stack=item.tech_stack,
                    metrics=item.metrics,
                    bullets=item.bullets,
                    repo_url=item.repo_url,
                    live_url=item.live_url,
                    is_verified=True if force_verified else item.is_verified,
                    display_order=idx,
                )
            )

    def _replace_certifications(self, db: Session, profile: CandidateProfile, items: list[CertificationSchema], force_verified: bool = False) -> None:
        db.query(Certification).filter(Certification.profile_id == profile.id).delete()
        for item in items:
            db.add(
                Certification(
                    profile_id=profile.id,
                    name=item.name,
                    issuer=item.issuer,
                    credential_type=item.credential_type,
                    issue_date=item.issue_date,
                    credential_url=item.credential_url,
                    is_verified=True if force_verified else item.is_verified,
                )
            )