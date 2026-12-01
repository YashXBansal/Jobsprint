import uuid
from typing import Optional
from fastapi import Depends, Request
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from sqlalchemy.orm import Session
from app.core.database import get_db
from app.core.security import decode_access_token
from app.core.exceptions import UnauthorizedError
from app.models.user import User

bearer_scheme = HTTPBearer(auto_error=False)


def get_current_user(
    request: Request,
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
    db: Session = Depends(get_db),
) -> User:
    token: Optional[str] = None
    if credentials and credentials.credentials:
        token = credentials.credentials
    elif "jobsprint_token" in request.cookies:
        token = request.cookies.get("jobsprint_token")

    if not token:
        raise UnauthorizedError("Authentication token missing.")

    user_id_str = decode_access_token(token)
    if not user_id_str:
        raise UnauthorizedError("Invalid or expired authentication token.")

    try:
        user_uuid = uuid.UUID(user_id_str)
    except ValueError:
        raise UnauthorizedError("Malformed user identifier in token.")

    user = db.query(User).filter(User.id == user_uuid).first()
    if not user or not user.is_active:
        raise UnauthorizedError("User not found or inactive.")
    return user