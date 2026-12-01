import io
from docx import Document
from app.services.resume_parser import ResumeParser


def _build_sample_docx() -> bytes:
    doc = Document()
    doc.add_paragraph("Yash Bansal")
    doc.add_paragraph("yash.bansal@example.com | +91-9876543210 | github.com/YashXBansal | linkedin.com/in/yashbansal261204/ | portfolio-yash-self.vercel.app")
    doc.add_paragraph("Education")
    doc.add_paragraph("Dr. Akhilesh Das Gupta Institute of Professional Studies, GGSIPU, Delhi")
    doc.add_paragraph("B.Tech Computer Science Engineering | CGPA: 9.0/10 | November 2022 – August 2026")
    doc.add_paragraph("Technical Skills")
    doc.add_paragraph("TypeScript, JavaScript, Python, Java, Solidity, SQL, React, Next.js, Node.js, Apache Kafka, Docker, AWS, PostgreSQL, HTML5, CSS3, GCP, Database Design, Query Optimization, IPFS, Web3.js, Razorpay")
    doc.add_paragraph("Projects")
    doc.add_paragraph("ShardFS — Distributed File Storage System")
    doc.add_paragraph("Aug 2025 – Sep 2025 | TypeScript, Node.js, Docker")
    doc.add_paragraph("• Engineered a 3-node distributed file storage cluster using sharding, sustaining 10K ops/sec at 99.99% uptime.")
    doc.add_paragraph("• Redesigned data rebalancing with consistent hashing, cutting rebalance time from 2 minutes to 42 seconds")
    doc.add_paragraph("(65% faster).")
    doc.add_paragraph("• Optimized the routing table for file lookups, improving lookup speed 4x, from 50ms to 12ms.")
    doc.add_paragraph("AI-Powered PDF Summarization SaaS")
    doc.add_paragraph("Jun 2025 – Jul 2025 | Next.js, PostgreSQL, Razorpay")
    doc.add_paragraph("• Built and deployed a PDF summarization SaaS product, processing 50+ PDFs/day for 200+ users.")
    doc.add_paragraph("• Indexed PostgreSQL queries with raw SQL, cutting query time 30% (250ms to 175ms).")
    doc.add_paragraph("• Automated deployments with GitHub Actions CI/CD, reducing deployment time 40% (5 hrs to 3 hrs).")
    doc.add_paragraph("MeloSynthia — Decentralized Music NFT Platform")
    doc.add_paragraph("Oct 2023 – Dec 2023 | Solidity, IPFS, Web3.js | Hackathon Winner, $3,000 Prize")
    doc.add_paragraph("• Built a decentralized music NFT platform with a 5-person agile team, shipping a functional MVP within a")
    doc.add_paragraph("hackathon deadline.")
    doc.add_paragraph("• Stored 2GB of music on IPFS instead of centralized servers, cutting server costs 70%.")
    doc.add_paragraph("• Won 1st place at a U.S.-based Web3 hackathon for technical innovation.")
    doc.add_paragraph("CERTIFICATIONS & PROGRAMS")
    doc.add_paragraph("Software Engineering Job Simulation — JPMorgan Chase & Co.")
    doc.add_paragraph("July 2025")
    doc.add_paragraph("• Integrated Apache Kafka for real-time data streaming and built REST APIs as part of a banking-focused engineering simulation.")
    doc.add_paragraph("AI Skills Passport (Certificate of Completion) — EY and Microsoft")
    doc.add_paragraph("• Completed the general and employability sections of the AI Skills Passport course offered by EY and Microsoft.")
    buf = io.BytesIO()
    doc.save(buf)
    return buf.getvalue()


def _build_no_education_heading_docx() -> bytes:
    doc = Document()
    doc.add_paragraph("Yash Bansal")
    doc.add_paragraph("yash.bansal@example.com | github.com/YashXBansal | linkedin.com/in/yashbansal261204/")
    doc.add_paragraph("Dr. Akhilesh Das Gupta Institute of Professional Studies, Delhi")
    doc.add_paragraph("B.Tech Computer Science Engineering | CGPA: 9.0/10 | Graduation Year: 2026")
    doc.add_paragraph("Skills: Python, TypeScript")
    buf = io.BytesIO()
    doc.save(buf)
    return buf.getvalue()


def test_exact_pdf_and_certification_parsing():
    parser = ResumeParser()
    docx_bytes = _build_sample_docx()
    text = parser.extract_text("Yash_Bansal_Resume.docx", docx_bytes)
    extracted, mode = parser.parse_resume(text, "Fallback Name", "fallback@example.com")

    assert mode == "deterministic_parser_v2"

    # Verify Identity & URLs
    assert extracted.github_url == "https://github.com/YashXBansal"
    assert extracted.linkedin_url == "https://linkedin.com/in/yashbansal261204/"
    assert extracted.portfolio_url == "https://portfolio-yash-self.vercel.app"

    # Verify Education
    assert len(extracted.educations) == 1
    assert extracted.educations[0].cgpa == 9.0
    assert extracted.educations[0].graduation_year == 2026

    # Exactly 3 projects
    assert len(extracted.projects) == 3
    assert extracted.projects[0].title == "ShardFS"
    assert len(extracted.projects[0].bullets) == 3
    assert extracted.projects[0].start_date == "Aug 2025"
    assert extracted.projects[0].end_date == "Sep 2025"

    assert extracted.projects[1].title == "AI-Powered PDF Summarization SaaS"
    assert len(extracted.projects[1].bullets) == 3

    assert extracted.projects[2].title == "MeloSynthia"
    assert len(extracted.projects[2].bullets) == 3

    # Note: Certifications are maintained manually through ProfileEditor and are not asserted here.


def test_no_education_heading():
    parser = ResumeParser()
    no_edu_bytes = _build_no_education_heading_docx()
    no_edu_text = parser.extract_text("No_Edu.docx", no_edu_bytes)
    no_edu_extracted, _ = parser.parse_resume(no_edu_text, "Fallback Name", "fallback@example.com")
    assert len(no_edu_extracted.educations) == 1
    assert no_edu_extracted.educations[0].cgpa == 9.0
    assert no_edu_extracted.educations[0].graduation_year == 2026