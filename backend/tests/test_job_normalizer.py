import pytest
import unicodedata
from datetime import datetime, timezone
from decimal import Decimal
from app.services.connectors.base import RawJobPosting, ConnectorSourceConfig
from app.services.job_normalizer import JobNormalizer, NormalizationError


def test_greenhouse_normalization():
    raw = RawJobPosting(
        external_job_id="GH-123",
        title="  Software   Engineer  ",
        source_url="https://boards.greenhouse.io/stripe/jobs/12345?gh_jid=12345#fragment",
        apply_url="https://boards.greenhouse.io/stripe/jobs/12345/apply",
        location_raw="  Bengaluru,   India ",
        description_html="<p>Job</p>",
        employment_type_raw="Full-time",
        workplace_type_raw="Remote",
        raw_payload={"id": 12345}
    )
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Stripe", board_identifier="stripe")
    normalized = JobNormalizer.normalize(raw, config)

    assert normalized.company_name == "Stripe"
    assert normalized.title == "Software Engineer"
    assert normalized.normalized_title == "software engineer"
    assert normalized.external_job_id == "GH-123"
    assert normalized.canonical_url == "https://boards.greenhouse.io/stripe/jobs/12345?gh_jid=12345"
    assert normalized.apply_url == "https://boards.greenhouse.io/stripe/jobs/12345/apply"
    assert normalized.location_raw == "Bengaluru,   India"
    assert normalized.location_normalized == "bengaluru, india"
    assert normalized.employment_type == "full_time"
    assert normalized.workplace_type == "remote"
    assert normalized.raw_payload == {"id": 12345}


def test_lever_normalization():
    raw = RawJobPosting(
        external_job_id="LEV-999",
        title="Backend Developer",
        source_url="https://jobs.lever.co/company/job-guid",
        salary_min=Decimal("120000"),
        salary_max=Decimal("160000"),
        salary_currency="usd",
        salary_period="per-year",
        employment_type_raw="Contract",
        workplace_type_raw="Hybrid"
    )
    config = ConnectorSourceConfig(ats_provider="lever", company_name="Acme Corp", board_identifier="company")
    normalized = JobNormalizer.normalize(raw, config)

    assert normalized.company_name == "Acme Corp"
    assert normalized.employment_type == "contract"
    assert normalized.workplace_type == "hybrid"
    assert normalized.salary_min == Decimal("120000")
    assert normalized.salary_max == Decimal("160000")
    assert normalized.salary_currency == "USD"
    assert normalized.salary_period == "per-year"


def test_ashby_normalization_with_null_external_id():
    raw = RawJobPosting(
        external_job_id=None,
        title="Product Manager",
        source_url="https://jobs.ashbyhq.com/company/guid-pm",
        published_at=datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc),
        raw_payload={"isListed": True}
    )
    config = ConnectorSourceConfig(ats_provider="ashby", company_name="Startup", board_identifier="company")
    normalized = JobNormalizer.normalize(raw, config)

    assert normalized.external_job_id is None
    assert normalized.company_name == "Startup"
    assert normalized.published_at == datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc)
    assert normalized.published_at.tzinfo is not None


def test_company_name_validation():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1")
    config_empty = ConnectorSourceConfig(ats_provider="greenhouse", company_name="   ", board_identifier="co")
    with pytest.raises(NormalizationError):
        JobNormalizer.normalize(raw, config_empty)


def test_title_whitespace_normalization():
    raw = RawJobPosting(external_job_id="1", title="   Senior   Staff   Engineer   ", source_url="https://example.com/1")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.title == "Senior Staff Engineer"
    assert norm.normalized_title == "senior staff engineer"


def test_unicode_title_normalization():
    raw = RawJobPosting(external_job_id="1", title="SÉNIOR  DEVEĻÓPĒR", source_url="https://example.com/1")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.normalized_title == unicodedata.normalize("NFKC", "SÉNIOR DEVEĻÓPĒR").casefold()


def test_url_casing_and_default_port_normalization():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="HTTPS://EXAMPLE.COM:443/Path/")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.canonical_url == "https://example.com/Path"


def test_url_fragment_removal():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/job#section")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert "#section" not in norm.canonical_url


def test_trailing_slash_normalization():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/jobs/")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.canonical_url == "https://example.com/jobs"


def test_query_string_and_duplicate_parameters_preservation():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/jobs?gh_jid=123&gh_jid=123&a=1")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert "gh_jid=123&gh_jid=123&a=1" in norm.canonical_url


def test_invalid_and_relative_urls():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="/relative/path/to/job")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    with pytest.raises(NormalizationError):
        JobNormalizer.normalize(raw, config)


def test_apply_url_separation():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/job", apply_url="https://example.com/apply")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.source_url != norm.apply_url
    assert norm.apply_url == "https://example.com/apply"


def test_missing_and_unknown_locations():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", location_raw=None)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.location_raw is None
    assert norm.location_normalized is None


def test_supported_employment_mappings():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", employment_type_raw="Full-Time")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.employment_type == "full_time"


def test_supported_workplace_mappings():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", workplace_type_raw="Remote")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.workplace_type == "remote"


def test_salary_min_max_preservation():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", salary_min=Decimal("80000"), salary_max=Decimal("120000"))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.salary_min == Decimal("80000")
    assert norm.salary_max == Decimal("120000")


def test_zero_valued_salary():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", salary_min=Decimal("0"), salary_max=Decimal("0"))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.salary_min == Decimal("0")
    assert norm.salary_max == Decimal("0")


def test_invalid_negative_non_finite_salary_values():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", salary_min=Decimal("-1000"))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.salary_min is None


def test_invalid_min_max_ranges():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", salary_min=Decimal("150000"), salary_max=Decimal("100000"))
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.salary_min is None
    assert norm.salary_max is None


def test_partial_but_valid_salary_bounds():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", salary_min=Decimal("90000"), salary_max=None)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.salary_min == Decimal("90000")
    assert norm.salary_max is None


def test_currency_and_period_normalization():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", salary_currency="eur", salary_period="per-year")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.salary_currency == "EUR"
    assert norm.salary_period == "per-year"


def test_missing_publication_date():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", published_at=None)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.published_at is None


def test_naive_timestamp_conversion_to_utc():
    naive = datetime(2026, 11, 15, 12, 0, 0)
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", published_at=naive)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.published_at.tzinfo == timezone.utc


def test_aware_timestamp_conversion_to_utc():
    aware = datetime(2026, 11, 15, 17, 30, 0, tzinfo=timezone.utc)
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", published_at=aware)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.published_at.tzinfo == timezone.utc


def test_missing_descriptions():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", description_html=None, description_text=None)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.description_html is None
    assert norm.description_text is None


def test_nested_raw_payload_deep_copy():
    payload = {"meta": {"id": 123}, "tags": ["backend", "python"]}
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1", raw_payload=payload)
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    
    # Mutate normalized payload
    norm.raw_payload["meta"]["id"] = 999
    norm.raw_payload["tags"].append("rust")
    
    # Verify original raw payload is untouched
    assert raw.raw_payload["meta"]["id"] == 123
    assert raw.raw_payload["tags"] == ["backend", "python"]


def test_input_immutability():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    norm1 = JobNormalizer.normalize(raw, config)
    norm2 = JobNormalizer.normalize(raw, config)
    assert norm1.title == raw.title


def test_deterministic_output():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Co", board_identifier="co")
    assert JobNormalizer.normalize(raw, config) == JobNormalizer.normalize(raw, config)


def test_dedupe_key_generation():
    raw = RawJobPosting(external_job_id="1", title="Software Engineer", source_url="https://example.com/1", location_raw="Delhi")
    config = ConnectorSourceConfig(ats_provider="greenhouse", company_name="Acme", board_identifier="co")
    norm = JobNormalizer.normalize(raw, config)
    assert norm.dedupe_key == "acme|software engineer|delhi"


def test_invalid_connector_configuration():
    raw = RawJobPosting(external_job_id="1", title="Dev", source_url="https://example.com/1")
    with pytest.raises(NormalizationError):
        JobNormalizer.normalize(raw, None)