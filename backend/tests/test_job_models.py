import uuid
import pytest
from decimal import Decimal
from sqlalchemy.exc import IntegrityError
from app.models.job import JobSource, Job, JobSourcePosting, JobSkill, DiscoveryRun
from app.models.profile import Skill


def test_job_models_registration(db_session):
    table_names = db_session.bind.dialect.get_table_names(db_session.connection())
    assert "job_sources" in table_names
    assert "jobs" in table_names
    assert "job_source_postings" in table_names
    assert "job_skills" in table_names
    assert "discovery_runs" in table_names


def test_successful_creation_of_all_five_models(db_session):
    source = JobSource(company_name="Stripe", ats_provider="greenhouse", board_identifier="stripe", careers_url="https://stripe.com/jobs")
    db_session.add(source)
    db_session.commit()
    db_session.refresh(source)

    job = Job(
        company_name="Stripe", title="Backend Engineer", normalized_title="backend engineer",
        description_text="Build high scale APIs.", location_raw="Remote", location_normalized="Remote",
        employment_type="full_time", workplace_type="remote", dedupe_key="stripe-backend-engineer-remote",
        entry_level_classification="likely_entry_level", min_experience_years=Decimal("0.0"), salary_min=Decimal("120000.00")
    )
    db_session.add(job)
    db_session.commit()
    db_session.refresh(job)

    posting = JobSourcePosting(
        job_id=job.id, source_id=source.id, external_job_id="123456",
        source_url="https://boards.greenhouse.io/stripe/jobs/123456", canonical_url="https://boards.greenhouse.io/stripe/jobs/123456",
        content_hash="abc123hash", raw_payload={"foo": "bar"}
    )
    db_session.add(posting)
    db_session.commit()
    db_session.refresh(posting)

    skill = Skill(name="Python", normalized_name="python", category="Languages")
    db_session.add(skill)
    db_session.commit()
    db_session.refresh(skill)

    job_skill = JobSkill(job_id=job.id, skill_id=skill.id, requirement_type="required", confidence=Decimal("0.95"))
    db_session.add(job_skill)
    db_session.commit()
    db_session.refresh(job_skill)

    run = DiscoveryRun(batch_id=uuid.uuid4(), source_id=source.id, status="completed", fetched_count=10, inserted_count=1)
    db_session.add(run)
    db_session.commit()
    db_session.refresh(run)


def test_job_source_uniqueness(db_session):
    s1 = JobSource(company_name="Stripe", ats_provider="greenhouse", board_identifier="stripe")
    db_session.add(s1)
    db_session.commit()

    s2 = JobSource(company_name="Stripe Duplicate", ats_provider="greenhouse", board_identifier="stripe")
    db_session.add(s2)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_posting_uniqueness_by_source_and_external_id(db_session):
    source = JobSource(company_name="Notion", ats_provider="lever", board_identifier="notion")
    db_session.add(source)
    db_session.commit()

    job1 = Job(company_name="Notion", title="Dev", normalized_title="dev", dedupe_key="a")
    db_session.add(job1)
    db_session.commit()

    p1 = JobSourcePosting(job_id=job1.id, source_id=source.id, external_job_id="ext-1", source_url="url1", canonical_url="can1", content_hash="h1")
    db_session.add(p1)
    db_session.commit()

    job2 = Job(company_name="Notion", title="Dev2", normalized_title="dev2", dedupe_key="b")
    db_session.add(job2)
    db_session.commit()

    p2 = JobSourcePosting(job_id=job2.id, source_id=source.id, external_job_id="ext-1", source_url="url2", canonical_url="can2", content_hash="h2")
    db_session.add(p2)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_posting_uniqueness_by_source_and_canonical_url(db_session):
    source = JobSource(company_name="Linear", ats_provider="ashby", board_identifier="linear")
    db_session.add(source)
    db_session.commit()

    job1 = Job(company_name="Linear", title="Eng", normalized_title="eng", dedupe_key="c")
    db_session.add(job1)
    db_session.commit()

    p1 = JobSourcePosting(job_id=job1.id, source_id=source.id, external_job_id="ext-A", source_url="urlA", canonical_url="https://linear.app/jobs/1", content_hash="h1")
    db_session.add(p1)
    db_session.commit()

    job2 = Job(company_name="Linear", title="Eng2", normalized_title="eng2", dedupe_key="d")
    db_session.add(job2)
    db_session.commit()

    p2 = JobSourcePosting(job_id=job2.id, source_id=source.id, external_job_id="ext-B", source_url="urlB", canonical_url="https://linear.app/jobs/1", content_hash="h2")
    db_session.add(p2)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_job_skill_uniqueness(db_session):
    job = Job(company_name="A", title="B", normalized_title="b", dedupe_key="e")
    skill = Skill(name="Go", normalized_name="go", category="Languages")
    db_session.add_all([job, skill])
    db_session.commit()

    js1 = JobSkill(job_id=job.id, skill_id=skill.id, requirement_type="required")
    js2 = JobSkill(job_id=job.id, skill_id=skill.id, requirement_type="preferred")
    db_session.add_all([js1, js2])
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_job_skill_reference_to_existing_skill_table(db_session):
    job = Job(company_name="A", title="B", normalized_title="b", dedupe_key="f")
    skill = Skill(name="Rust", normalized_name="rust", category="Languages")
    db_session.add_all([job, skill])
    db_session.commit()

    js = JobSkill(job_id=job.id, skill_id=skill.id)
    db_session.add(js)
    db_session.commit()

    db_session.delete(skill)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_valid_and_invalid_confidence_values(db_session):
    job = Job(company_name="A", title="B", normalized_title="b", dedupe_key="g")
    skill = Skill(name="Java", normalized_name="java", category="Languages")
    db_session.add_all([job, skill])
    db_session.commit()

    # Invalid: > 1.0
    js_invalid_high = JobSkill(job_id=job.id, skill_id=skill.id, confidence=Decimal("1.5"))
    db_session.add(js_invalid_high)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()

    # Invalid: < 0.0 (Negative confidence)
    js_invalid_neg = JobSkill(job_id=job.id, skill_id=skill.id, confidence=Decimal("-0.1"))
    db_session.add(js_invalid_neg)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_experience_and_salary_range_constraints(db_session):
    # Invalid experience (min > max)
    job_bad_exp = Job(company_name="A", title="B", normalized_title="b", dedupe_key="h", min_experience_years=Decimal("3.0"), max_experience_years=Decimal("1.0"))
    db_session.add(job_bad_exp)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()

    # Invalid experience (Negative minimum experience)
    job_neg_min_exp = Job(company_name="A", title="B", normalized_title="b", dedupe_key="h2", min_experience_years=Decimal("-1.0"))
    db_session.add(job_neg_min_exp)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()

    # Invalid experience (Negative maximum experience)
    job_neg_max_exp = Job(company_name="A", title="B", normalized_title="b", dedupe_key="h3", max_experience_years=Decimal("-2.0"))
    db_session.add(job_neg_max_exp)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()

    # Invalid salary (min > max)
    job_bad_sal = Job(company_name="A", title="B", normalized_title="b", dedupe_key="i", salary_min=Decimal("100000.00"), salary_max=Decimal("50000.00"))
    db_session.add(job_bad_sal)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()

    # Invalid salary (Negative minimum salary)
    job_neg_min_sal = Job(company_name="A", title="B", normalized_title="b", dedupe_key="i2", salary_min=Decimal("-500.00"))
    db_session.add(job_neg_min_sal)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()

    # Invalid salary (Negative maximum salary)
    job_neg_max_sal = Job(company_name="A", title="B", normalized_title="b", dedupe_key="i3", salary_max=Decimal("-1000.00"))
    db_session.add(job_neg_max_sal)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_invalid_employment_and_workplace_types(db_session):
    job_bad_emp = Job(company_name="A", title="B", normalized_title="b", dedupe_key="j", employment_type="invalid_type")
    db_session.add(job_bad_emp)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()

    job_bad_work = Job(company_name="A", title="B", normalized_title="b", dedupe_key="j2", workplace_type="invalid_workplace")
    db_session.add(job_bad_work)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_invalid_requirement_types(db_session):
    job = Job(company_name="A", title="B", normalized_title="b", dedupe_key="k")
    skill = Skill(name="Ruby", normalized_name="ruby", category="Languages")
    db_session.add_all([job, skill])
    db_session.commit()

    js_bad = JobSkill(job_id=job.id, skill_id=skill.id, requirement_type="maybe")
    db_session.add(js_bad)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_discovery_run_status_constraints(db_session):
    source = JobSource(company_name="TestCo", ats_provider="custom", board_identifier="test")
    db_session.add(source)
    db_session.commit()

    run_bad = DiscoveryRun(batch_id=uuid.uuid4(), source_id=source.id, status="unknown_status")
    db_session.add(run_bad)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_foreign_key_deletion_behavior(db_session):
    source = JobSource(company_name="RestrictedCo", ats_provider="greenhouse", board_identifier="restricted")
    db_session.add(source)
    db_session.commit()

    run = DiscoveryRun(batch_id=uuid.uuid4(), source_id=source.id, status="completed")
    db_session.add(run)
    db_session.commit()

    db_session.delete(source)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_job_source_posting_deletion_restriction(db_session):
    """Verify that JobSource cannot be deleted if referenced by a JobSourcePosting (ON DELETE RESTRICT)."""
    source = JobSource(company_name="PostingCo", ats_provider="greenhouse", board_identifier="postingco")
    db_session.add(source)
    db_session.commit()

    job = Job(company_name="PostingCo", title="Eng", normalized_title="eng", dedupe_key="posting-dedupe")
    db_session.add(job)
    db_session.commit()

    posting = JobSourcePosting(
        job_id=job.id, source_id=source.id, external_job_id="ext-99",
        source_url="https://example.com/job", canonical_url="https://example.com/job",
        content_hash="hash99"
    )
    db_session.add(posting)
    db_session.commit()

    db_session.delete(source)
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()