import pytest
from app.services.job_normalizer import NormalizedJob
from app.services.entry_level_classifier import EntryLevelClassifier, EntryLevelResult


def make_job(title: str, desc: str = "", employment_type: str = "full_time", workplace_type: str = "remote", location: str = "Delhi") -> NormalizedJob:
    return NormalizedJob(
        company_name="TestCo",
        title=title,
        normalized_title=title.lower(),
        source_url="https://example.com/job",
        canonical_url="https://example.com/job",
        description_text=desc,
        employment_type=employment_type,
        workplace_type=workplace_type,
        location_raw=location,
        location_normalized=location.lower()
    )


def test_graduate_engineer_trainee():
    job = make_job("Graduate Engineer Trainee", "Welcome new grads to join our engineering program.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "likely_entry_level"
    assert res.confidence >= 0.8


def test_new_graduate_software_engineer():
    job = make_job("New Graduate Software Engineer", "Open for recent graduates.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "likely_entry_level"


def test_fresher_software_developer():
    job = make_job("Software Developer", "Looking for freshers and fresher candidates to join our team.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "likely_entry_level"


def test_entry_level_software_engineer():
    job = make_job("Entry-Level Software Engineer", "Entry level role for developers.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "likely_entry_level"


def test_associate_software_engineer():
    job = make_job("Associate Software Engineer", "Join our engineering team as an associate.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "likely_entry_level"


def test_junior_developer():
    job = make_job("Junior Developer", "Junior developer position available.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "likely_entry_level"


def test_sde_i():
    job = make_job("SDE-I", "Software Development Engineer I role.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "likely_entry_level"


def test_intern_job_title():
    job = make_job("Software Engineering Intern", "Summer internship program.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "likely_entry_level"


def test_senior_software_engineer():
    job = make_job("Senior Software Engineer", "Requires significant senior experience.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "not_entry_level"


def test_staff_engineer():
    job = make_job("Staff Engineer", "Lead architectural projects as staff engineer.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "not_entry_level"


def test_principal_engineer():
    job = make_job("Principal Engineer", "Principal level engineering role.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "not_entry_level"


def test_technical_lead():
    job = make_job("Technical Lead", "Lead the engineering team.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "not_entry_level"


def test_engineering_manager():
    job = make_job("Engineering Manager", "Manage a team of software engineers.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "not_entry_level"


def test_associate_director():
    job = make_job("Associate Director", "Associate Director of Engineering.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "not_entry_level"


@pytest.mark.parametrize(
    "title,desc,expected_class",
    [
        ("Junior Developer", "Requires 5 years of experience.", "needs_review"),
        ("Associate Software Engineer", "Minimum 5 years of relevant experience.", "needs_review"),
        ("Software Engineer", "Requires 5 years of experience.", "not_entry_level"),
        ("New Graduate Engineer", "Requires 5 years of professional experience.", "needs_review"),
        ("Senior Engineer", "Requires 5 years of experience.", "not_entry_level"),
    ],
)
def test_specific_conflict_matrix(title, desc, expected_class):
    job = make_job(title, desc)
    res = EntryLevelClassifier.classify(job)
    assert res.classification == expected_class


@pytest.mark.parametrize(
    "desc",
    [
        "Our company has been in business for 10+ years.",
        "Our team brings 8+ years of industry experience.",
        "The platform has served customers for 5+ years.",
        "We have operated for 3 to 5 years.",
    ],
)
def test_company_history_and_tenure_false_positive_prevention(desc: str):
    job = make_job("Software Engineer", desc)
    res = EntryLevelClassifier.classify(job)
    assert res.classification != "not_entry_level"


@pytest.mark.parametrize(
    "desc",
    [
        "Requires 5 years of professional experience.",
        "3+ years of relevant experience required.",
        "Minimum 5 years of software development experience.",
        "Candidates must have 4 years of relevant experience.",
        "3 to 5 years of professional experience required.",
    ],
)
def test_legitimate_experience_requirements_preserved(desc: str):
    job = make_job("Software Engineer", desc)
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "not_entry_level"


def test_ambiguous_2_plus_years():
    job = make_job("Software Engineer", "Requirements: 2+ years of experience.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "needs_review"


def test_missing_description():
    job = make_job("Software Engineer", desc="")
    res = EntryLevelClassifier.classify(job)
    assert res.classification in ("unknown", "likely_entry_level")


def test_html_only_description():
    job = NormalizedJob(
        company_name="Test",
        title="Software Engineer",
        normalized_title="software engineer",
        source_url="https://example.com/job",
        canonical_url="https://example.com/job",
        description_html="<p>Entry-level position for new grads.</p>"
    )
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "likely_entry_level"


def test_no_meaningful_evidence():
    job = make_job("Software Engineer", "We build great web applications.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "unknown"


def test_unknown_job_types():
    job = make_job("Widget Maker", "Making widgets.")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "unknown"


def test_deterministic_confidence():
    job1 = make_job("New Graduate", "Welcome new grads.")
    job2 = make_job("New Graduate", "Welcome new grads.")
    res1 = EntryLevelClassifier.classify(job1)
    res2 = EntryLevelClassifier.classify(job2)
    assert res1.confidence == res2.confidence
    assert res1.classification == res2.classification


def test_confidence_bounds():
    job = make_job("Junior Dev", "0-1 years")
    res = EntryLevelClassifier.classify(job)
    assert 0.0 <= res.confidence <= 1.0


def test_employment_type_independence():
    job = make_job("Software Engineer", "General job description.", employment_type="internship")
    res = EntryLevelClassifier.classify(job)
    assert res.classification != "likely_entry_level" or "intern" in job.title.lower()


def test_workplace_type_and_location_independence():
    job = make_job("Software Engineer", "General job description.", workplace_type="remote", location="Bengaluru")
    res = EntryLevelClassifier.classify(job)
    assert res.classification == "unknown"


def test_evidence_and_reason_generation():
    job = make_job("Senior Engineer", "10 years experience")
    res = EntryLevelClassifier.classify(job)
    assert isinstance(res.reason, str)
    assert len(res.reason) > 0
    assert isinstance(res.matched_signals, list)