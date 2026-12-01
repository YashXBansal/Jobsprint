from sqlalchemy.orm import Session
from app.models.user import User
from app.models.profile import CandidateProfile
from app.models.audit import AuditLog
from app.schemas.auth import UserRegister, UserLogin
from app.core.security import get_password_hash, verify_password, create_access_token
from app.core.exceptions import BadRequestError, UnauthorizedError

DEFAULT_TARGET_ROLES = [
    "Graduate Software Engineer",
    "Software Engineer Fresher",
    "Software Development Engineer I",
    "Associate Software Engineer",
    "SDE-1",
    "Graduate Engineer Trainee",
    "Backend Developer",
    "Full Stack Developer",
]

DEFAULT_LOCATIONS = [
    "Noida",
    "Gurgaon",
    "Delhi NCR",
    "Bangalore",
    "Hyderabad",
    "Pune",
    "Chennai",
    "Remote India",
]


class AuthService:
    @staticmethod
    def register_user(db: Session, payload: UserRegister) -> tuple[User, str]:
        existing = db.query(User).filter(User.email == payload.email.lower()).first()
        if existing:
            raise BadRequestError("An account with this email already exists.")

        user = User(
            email=payload.email.lower(),
            hashed_password=get_password_hash(payload.password),
            full_name=payload.full_name.strip(),
        )
        db.add(user)
        db.flush()

        profile = CandidateProfile(
            user_id=user.id,
            full_name=user.full_name,
            email=user.email,
            preferred_locations=DEFAULT_LOCATIONS,
            workplace_preferences=["onsite", "hybrid", "remote"],
            target_roles=DEFAULT_TARGET_ROLES,
            employment_types=["full_time", "graduate_trainee"],
            verification_metadata={"source": "registration", "needs_resume_upload": True},
        )
        db.add(profile)
        db.add(AuditLog(user_id=user.id, action="user.registered", entity_type="user", entity_id=str(user.id)))
        db.commit()
        db.refresh(user)

        token = create_access_token(subject=str(user.id))
        return user, token

    @staticmethod
    def authenticate_user(db: Session, payload: UserLogin) -> tuple[User, str]:
        user = db.query(User).filter(User.email == payload.email.lower()).first()
        if not user or not verify_password(payload.password, user.hashed_password):
            raise UnauthorizedError("Invalid email or password.")
        if not user.is_active:
            raise UnauthorizedError("Account is disabled.")

        token = create_access_token(subject=str(user.id))
        return user, token