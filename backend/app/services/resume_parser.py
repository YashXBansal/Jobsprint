import io
import re
from typing import Tuple, List, Dict, Any
import fitz  # PyMuPDF
from docx import Document
from app.schemas.resume import ExtractedResumePayload
from app.schemas.profile import EducationSchema, SkillItemSchema, ProjectSchema, CertificationSchema
from app.services.llm_provider import LLMProvider

SKILL_TAXONOMY = {
    "Languages": ["TypeScript", "JavaScript", "Python", "Java", "C++", "C", "Solidity", "SQL", "Go", "Rust"],
    "Frontend": ["React", "Next.js", "Redux", "Tailwind CSS", "HTML", "CSS"],
    "Backend & Cloud": [
        "Node.js", "Express.js", "FastAPI", "Django", "Spring Boot", "REST APIs", "GraphQL",
        "Apache Kafka", "Docker", "Kubernetes", "AWS", "GCP", "Azure", "CI/CD", "GitHub Actions", "Linux",
        "Database Design", "Query Optimization", "IPFS", "Web3.js", "Razorpay"
    ],
    "Databases": ["PostgreSQL", "MongoDB", "MySQL", "Redis", "Elasticsearch", "DynamoDB"],
    "Concepts": ["Distributed Systems", "Microservices", "System Design", "Data Structures", "Algorithms", "Agile"],
}

SKILL_ALIASES = {
    "html5": "HTML",
    "css3": "CSS",
    "google cloud platform": "GCP",
    "gcp": "GCP",
}


class ResumeParser:
    def __init__(self) -> None:
        self.llm = LLMProvider()

    def extract_text(self, filename: str, content: bytes) -> str:
        lower = filename.lower()
        if lower.endswith(".pdf"):
            return self._extract_pdf_text(content)
        elif lower.endswith(".docx"):
            return self._extract_docx_text(content)
        raise ValueError("Unsupported file format. Only PDF and DOCX are supported.")

    def _extract_pdf_text(self, content: bytes) -> str:
        text_chunks: List[str] = []
        with fitz.open(stream=content, filetype="pdf") as doc:
            for page in doc:
                text_chunks.append(page.get_text("text"))
        return "\n".join(text_chunks).strip()

    def _extract_docx_text(self, content: bytes) -> str:
        doc = Document(io.BytesIO(content))
        lines = [p.text.strip() for p in doc.paragraphs if p.text.strip()]
        for table in doc.tables:
            for row in table.rows:
                row_text = " | ".join(cell.text.strip() for cell in row.cells if cell.text.strip())
                if row_text:
                    lines.append(row_text)
        return "\n".join(lines).strip()

    def parse_resume(self, raw_text: str, default_name: str, default_email: str) -> Tuple[ExtractedResumePayload, str]:
        if self.llm.is_configured():
            try:
                system_prompt = "You are an exact, zero-hallucination resume parser. Extract only facts explicitly present in the resume text."
                parsed = self.llm.generate_structured(system_prompt, f"RESUME TEXT:\n{raw_text}", ExtractedResumePayload)
                parsed.fields_needing_confirmation = self._compute_confirmation_fields(parsed)
                return parsed, f"llm:{self.llm.provider}"
            except Exception:
                pass

        parsed = self._deterministic_parse(raw_text, default_name, default_email)
        return parsed, "deterministic_parser_v2"

    def _deterministic_parse(self, raw_text: str, default_name: str, default_email: str) -> ExtractedResumePayload:
        lines = [line.strip() for line in raw_text.splitlines() if line.strip()]

        full_name = lines[0] if lines and len(lines[0]) < 60 and "@" not in lines[0] else default_name
        email_match = re.search(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", raw_text)
        extracted_email = email_match.group(0) if email_match else default_email
        phone_match = re.search(r"(\+?\d{1,3}[\s-]?)?\(?\d{3,5}\)?[\s.-]?\d{3,5}[\s.-]?\d{4,5}", raw_text)

        header_blob = " ".join(lines[:15])
        if extracted_email:
            header_blob = header_blob.replace(extracted_email, "")

        github_match = re.search(r"(?:https?://)?(?:www\.)?github\.com/[A-Za-z0-9_-]+", header_blob, re.I)
        linkedin_match = re.search(r"(?:https?://)?(?:www\.)?linkedin\.com/in/[A-Za-z0-9_-]+/?", header_blob, re.I)

        portfolio_url = None
        for match in re.finditer(r"(?:https?://)?(?:www\.)?([A-Za-z0-9.-]+\.[A-Za-z]{2,}(?:/[^\s]*)?)", header_blob):
            url_str = match.group(1) if match.lastindex else match.group(0)
            low_url = url_str.lower()
            if "github.com" not in low_url and "linkedin.com" not in low_url and "@" not in url_str and "example.com" not in low_url:
                if not url_str.startswith("http"):
                    portfolio_url = f"https://{url_str}"
                else:
                    portfolio_url = url_str
                break

        norm_github = f"https://{github_match.group(0).replace('https://', '').replace('http://', '').replace('www.', '')}" if github_match else None
        norm_linkedin = f"https://{linkedin_match.group(0).replace('https://', '').replace('http://', '').replace('www.', '')}" if linkedin_match else None
        if norm_linkedin and not norm_linkedin.endswith("/"):
            norm_linkedin += "/"

        sections = self._parse_sections_state_machine(lines)

        # Issue 4: Technical skills originate strictly from Technical Skills section
        found_skills = self._parse_skills_section(sections.get("skills", []))
        educations = self._parse_education_section(sections.get("education", []) + lines)
        projects = self._parse_projects_section(sections.get("projects", []) + sections.get("experience", []))
        certifications = self._parse_certifications_section(sections.get("certifications", []))

        payload = ExtractedResumePayload(
            full_name=full_name,
            email=extracted_email,
            phone=phone_match.group(0).strip() if phone_match else None,
            github_url=norm_github,
            linkedin_url=norm_linkedin,
            portfolio_url=portfolio_url,
            educations=educations,
            skills=found_skills,
            projects=projects,
            certifications=certifications,
        )
        payload.fields_needing_confirmation = self._compute_confirmation_fields(payload)
        return payload

    def _parse_sections_state_machine(self, lines: List[str]) -> Dict[str, List[str]]:
        sections: Dict[str, List[str]] = {
            "summary": [],
            "education": [],
            "skills": [],
            "projects": [],
            "certifications": [],
            "experience": [],
        }
        current_section = "summary"

        for line in lines:
            low = line.lower().strip(" :-|*#")
            if any(k in low for k in ["technical skill", "skills", "technologies"]):
                current_section = "skills"
                continue
            elif any(k in low for k in ["education", "academic background"]):
                current_section = "education"
                continue
            elif any(k in low for k in ["project", "key projects", "academic projects", "personal projects"]):
                current_section = "projects"
                continue
            elif any(k in low for k in ["certification", "certificates", "programs", "achievements"]):
                current_section = "certifications"
                continue
            elif any(k in low for k in ["experience", "work experience"]):
                current_section = "experience"
                continue

            sections[current_section].append(line) if current_section in sections else None

        return sections

    def _parse_skills_section(self, lines: List[str]) -> List[SkillItemSchema]:
        found: List[SkillItemSchema] = []
        seen = set()
        text_blob = " ".join(lines)
        for category, skill_list in SKILL_TAXONOMY.items():
            for skill in skill_list:
                pattern = r"(?<![A-Za-z0-9])" + re.escape(skill) + r"(?![A-Za-z0-9])"
                if re.search(pattern, text_blob, re.IGNORECASE):
                    norm = skill.lower()
                    if norm not in seen:
                        seen.add(norm)
                        found.append(SkillItemSchema(name=skill, category=category, is_verified=False))

        for alias, canonical in SKILL_ALIASES.items():
            pattern = r"(?<![A-Za-z0-9])" + re.escape(alias) + r"(?![A-Za-z0-9])"
            if re.search(pattern, text_blob, re.IGNORECASE):
                norm = canonical.lower()
                if norm not in seen:
                    seen.add(norm)
                    cat = "General"
                    for c, lst in SKILL_TAXONOMY.items():
                        if canonical in lst:
                            cat = c
                            break
                    found.append(SkillItemSchema(name=canonical, category=cat, is_verified=False))
        return found

    def _parse_education_section(self, lines: List[str]) -> List[EducationSchema]:
        joined = " ".join(lines)
        degree_match = re.search(r"(B\.?Tech|Bachelor of Technology|B\.?E\.?|M\.?Tech|Master of Technology|B\.?Sc|M\.?Sc)[^\n|]*", joined, re.I)
        if not degree_match:
            return []

        institution = None
        for line in lines:
            if any(k in line.lower() for k in ["institute", "university", "college", "ggsipu", "iit", "nit", "technological"]):
                institution = line.split(",")[0].strip()
                break
        if not institution:
            institution = "Institution (From Resume)"

        raw_degree = degree_match.group(0).strip()
        # Issue 3: Stop degree extraction at CGPA, date, or pipe delimiters
        clean_degree = re.split(r"(?:CGPA|GPA|20\d{2}|\|)", raw_degree, flags=re.I)[0].strip()

        field_match = re.search(r"(Computer Science(?: Engineering)?|Information Technology|Electronics[^\n|]*)", clean_degree, re.I)
        field_of_study = field_match.group(0).strip() if field_match else None

        cgpa_match = re.search(r"CGPA[:\s]*(\d+(?:\.\d+)?)\s*(?:/\s*(\d+(?:\.\d+)?))?", joined, re.I)
        cgpa = float(cgpa_match.group(1)) if cgpa_match else None
        cgpa_scale = float(cgpa_match.group(2)) if (cgpa_match and cgpa_match.group(2)) else 10.0

        year_match = re.search(r"20(2[4-9]|3[0-2])", joined)
        grad_year = int(year_match.group(0)) if year_match else None

        date_range_match = re.search(r"([A-Za-z]+\s+20\d{2})\s*[-–]\s*([A-Za-z]+\s+20\d{2})", joined)
        start_date = date_range_match.group(1) if date_range_match else None
        end_date = date_range_match.group(2) if date_range_match else None

        return [
            EducationSchema(
                institution=institution,
                degree=clean_degree,
                field_of_study=field_of_study,
                cgpa=cgpa,
                cgpa_scale=cgpa_scale,
                start_date=start_date,
                end_date=end_date,
                graduation_year=grad_year,
                is_verified=False,
            )
        ]

    def _parse_projects_section(self, lines: List[str]) -> List[ProjectSchema]:
        projects: List[ProjectSchema] = []
        current_proj: Dict[str, Any] | None = None

        for idx, line in enumerate(lines):
            is_bullet = line.startswith(("•", "-", "*", "▪"))
            date_match = re.search(r"([A-Za-z]{3,9}\s+20\d{2})\s*[-–]\s*([A-Za-z]{3,9}\s+20\d{2})", line)
            is_metadata = bool(date_match) or any(t.lower() in line.lower() for t in ["typescript", "node.js", "next.js", "solidity", "python", "docker", "react", "postgresql", "razorpay", "ipfs"])

            is_actual_title = False
            if not is_bullet and not is_metadata and len(line) < 85:
                if idx + 1 < len(lines):
                    nxt = lines[idx + 1]
                    if bool(re.search(r"([A-Za-z]{3,9}\s+20\d{2})\s*[-–]", nxt)) or any(t.lower() in nxt.lower() for t in ["typescript", "node.js", "next.js", "solidity", "python", "docker", "react", "postgresql"]):
                        is_actual_title = True
                if not is_actual_title and len(projects) < 3 and not any(k in line.lower() for k in ["projects", "certifications", "skills"]):
                    if not line.endswith((".", ")", "faster.")) and len(line.split()) <= 8:
                        is_actual_title = True

            if is_actual_title:
                if current_proj:
                    projects.append(self._build_project_schema(current_proj, len(projects)))
                
                parts = [p.strip() for p in re.split(r"\s+[—–]\s+|\s+-\s+", line, maxsplit=1)]
                current_proj = {
                    "title": parts[0],
                    "subtitle": parts[1] if len(parts) > 1 else None,
                    "bullets": [],
                    "tech_stack": [],
                    "metrics": [],
                }
            elif current_proj:
                if is_bullet:
                    clean_b = line.lstrip("•-*▪ ").strip()
                    current_proj["bullets"].append(clean_b)
                    if re.search(r"\d+%|\d+x|\d+k|\$\d+|\d+\+\s*users|ops/sec|uptime|seconds|mins|hours|cost", clean_b, re.I):
                        current_proj["metrics"].append(clean_b)
                else:
                    if date_match:
                        current_proj["start_date"] = date_match.group(1)
                        current_proj["end_date"] = date_match.group(2)
                    
                    for cat, techs in SKILL_TAXONOMY.items():
                        for t in techs:
                            if re.search(r"(?<![A-Za-z0-9])" + re.escape(t) + r"(?![A-Za-z0-9])", line, re.I):
                                if t not in current_proj["tech_stack"]:
                                    current_proj["tech_stack"].append(t)

                    if current_proj["bullets"] and not date_match and not is_metadata:
                        current_proj["bullets"][-1] += " " + line

        if current_proj:
            projects.append(self._build_project_schema(current_proj, len(projects)))

        return projects

    def _build_project_schema(self, data: Dict[str, Any], order: int) -> ProjectSchema:
        return ProjectSchema(
            title=data["title"],
            subtitle=data.get("subtitle"),
            description=data.get("subtitle"),
            start_date=data.get("start_date"),
            end_date=data.get("end_date"),
            tech_stack=data.get("tech_stack", []),
            metrics=data.get("metrics", []),
            bullets=data.get("bullets", []),
            is_verified=False,
            display_order=order,
        )

    
    def _parse_certifications_section(self, lines: List[str]) -> List[CertificationSchema]:
        certs: List[CertificationSchema] = []
        current_cert: Dict[str, Any] | None = None

        # Comprehensive regex for matching standalone month/year or year date lines
        date_line_pattern = re.compile(
            r"^(?:(January|February|March|April|May|June|July|August|September|October|November|December|Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\.?\s+)?(20\d{2})$",
            re.I
        )

        for line in lines:
            clean = line.lstrip("•-*▪ ").strip()
            if not clean:
                continue

            is_bullet = line.startswith(("•", "-", "*", "▪"))
            has_issuer = any(k in clean.lower() for k in ["jpmorgan", "ey", "microsoft", "aws", "cisco"])
            has_separator = "—" in clean or "-" in clean
            
            # Check if this line is a date-only line
            date_match = date_line_pattern.match(clean)

            if date_match and current_cert and not current_cert["issue_date"]:
                current_cert["issue_date"] = clean
                continue

            # A new credential title must have an issuer, a separator, or be the very first non-bullet line when no cert exists yet
            is_title = (not is_bullet) and (has_issuer or has_separator or len(certs) == 0)

            if is_title and not is_bullet:
                if current_cert:
                    certs.append(self._build_certification_schema(current_cert))

                issuer = None
                if "jpmorgan" in clean.lower():
                    issuer = "JPMorgan Chase & Co."
                elif "ey" in clean.lower() or "microsoft" in clean.lower():
                    issuer = "EY and Microsoft"
                elif "aws" in clean.lower():
                    issuer = "Amazon Web Services"

                cred_type = "job_simulation" if "simulation" in clean.lower() else "certification"
                name_clean = re.sub(r"\s*[—–-]\s*(JPMorgan.*|EY.*|Microsoft.*|AWS.*)", "", clean, flags=re.I).strip()

                current_cert = {
                    "name": name_clean or clean,
                    "issuer": issuer,
                    "credential_type": cred_type,
                    "issue_date": None,
                    "description": clean,
                }
            elif current_cert:
                # Check for inline date if not already set
                inline_year_match = re.search(
                    r"(?:(January|February|March|April|May|June|July|August|September|October|November|December|Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\.?\s+)?(20\d{2})",
                    clean,
                    re.I
                )
                if inline_year_match and not current_cert["issue_date"] and len(clean) < 30:
                    current_cert["issue_date"] = clean
                
                current_cert["description"] += " " + clean

        if current_cert:
            certs.append(self._build_certification_schema(current_cert))

        return certs

    def _build_certification_schema(self, data: Dict[str, Any]) -> CertificationSchema:
        return CertificationSchema(
            name=data["name"],
            issuer=data.get("issuer"),
            credential_type=data.get("credential_type", "certification"),
            issue_date=data.get("issue_date"),
            description=data.get("description"),
            is_verified=False,
        )

    def _compute_confirmation_fields(self, payload: ExtractedResumePayload) -> List[str]:
        missing = [
            "graduation_status",
            "work_authorization_india",
            "requires_sponsorship",
            "willing_to_relocate",
            "earliest_joining_date",
        ]
        if not payload.phone:
            missing.append("phone")
        if not payload.location_city:
            missing.append("location_city")
        if not payload.github_url:
            missing.append("github_url")
        if not payload.linkedin_url:
            missing.append("linkedin_url")
        return missing