import io
from docx import Document


def _create_docx_bytes(name: str = "Yash Bansal") -> bytes:
    doc = Document()
    doc.add_paragraph(name)
    doc.add_paragraph("B.Tech Computer Science Engineering | CGPA: 9.0/10 | 2026")
    doc.add_paragraph("Skills: Python, TypeScript, FastAPI, Next.js, PostgreSQL, Docker")
    doc.add_paragraph("Projects")
    doc.add_paragraph("AI-Powered PDF Summarization SaaS")
    doc.add_paragraph("- Processed 50+ PDFs daily for 200+ users; reduced SQL query time by 30%")
    buf = io.BytesIO()
    doc.save(buf)
    return buf.getvalue()


def test_resume_upload_versioning_and_profile_verification(client):
    reg = client.post(
        "/api/v1/auth/register",
        json={"email": "yash.dev@example.com", "password": "Password123!", "full_name": "Yash Bansal"},
    )
    headers = {"Authorization": f"Bearer {reg.json()['access_token']}"}

    # Upload Version 1
    up1 = client.post(
        "/api/v1/profile/resume",
        headers=headers,
        files={"file": ("resume_v1.docx", _create_docx_bytes(), "application/vnd.openxmlformats-officedocument.wordprocessingml.document")},
    )
    assert up1.status_code == 200
    assert up1.json()["resume"]["active_version_number"] == 1
    assert up1.json()["profile"]["educations"][0]["is_verified"] is False

    # Upload Version 2 -> preserves version history
    up2 = client.post(
        "/api/v1/profile/resume",
        headers=headers,
        files={"file": ("resume_v2.docx", _create_docx_bytes(), "application/vnd.openxmlformats-officedocument.wordprocessingml.document")},
    )
    assert up2.status_code == 200
    assert up2.json()["resume"]["active_version_number"] == 2
    assert len(up2.json()["resume"]["versions"]) == 2

    # Candidate verifies and confirms eligibility
    patch_resp = client.patch(
        "/api/v1/profile",
        headers=headers,
        json={
            "location_city": "Delhi",
            "location_country": "India",
            "graduation_status": "Graduated (August 2026)",
            "work_authorization_india": True,
            "requires_sponsorship": False,
            "willing_to_relocate": True,
            "mark_onboarding_complete": True,
        },
    )
    assert patch_resp.status_code == 200
    profile_data = patch_resp.json()
    assert profile_data["work_authorization_india"] is True
    assert profile_data["verification_metadata"]["profile_reviewed_by_candidate"] is True