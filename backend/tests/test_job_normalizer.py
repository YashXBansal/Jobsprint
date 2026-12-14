import pytest
import unicodedata
from datetime import datetime, timezone
from decimal import Decimal
from app.services.connectors.base import RawJobPosting, ConnectorSourceConfig
from app.services.job_normalizer import JobNormalizer, NormalizationError, html_to_plain_text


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


def test_html_to_plain_text_paragraphs():
    markup = "<p>First paragraph about the team.</p><p>Second paragraph about the role.</p>"
    assert (
        html_to_plain_text(markup)
        == "First paragraph about the team.\n\nSecond paragraph about the role."
    )


def test_html_to_plain_text_headings_and_paragraphs_without_adjacent_whitespace():
    markup = (
        "<h2>About the Role</h2><p>Build distributed services.</p>"
        "<h3>Qualifications</h3><p>Strong Python fundamentals.</p>"
    )
    assert html_to_plain_text(markup) == (
        "About the Role\n\nBuild distributed services.\n\n"
        "Qualifications\n\nStrong Python fundamentals."
    )


def test_html_to_plain_text_lists_and_nested_lists():
    markup = (
        "<p>Responsibilities:</p>"
        "<ul><li>Design REST APIs</li><li>Write automated tests</li></ul>"
        "<p>Interview Steps:</p>"
        "<ol><li>Recruiter screen</li><li>Technical deep dive</li></ol>"
    )
    assert html_to_plain_text(markup) == (
        "Responsibilities:\n\n"
        "- Design REST APIs\n"
        "- Write automated tests\n\n"
        "Interview Steps:\n\n"
        "1. Recruiter screen\n"
        "2. Technical deep dive"
    )

    nested = "<ul><li>Core stack<ul><li>Python</li><li>PostgreSQL</li></ul></li><li>Cloud</li></ul>"
    assert html_to_plain_text(nested) == "- Core stack\n  - Python\n  - PostgreSQL\n- Cloud"


def test_html_to_plain_text_list_paragraph_boundaries_and_implicit_closing():
    same_item_paragraphs = (
        "<ul><li><p>First paragraph.</p><p>Second paragraph.</p></li></ul>"
    )
    assert html_to_plain_text(same_item_paragraphs) == (
        "- First paragraph.\n\nSecond paragraph."
    )

    sibling_items_with_paragraphs = (
        "<ul><li><p>First item.</p></li><li><p>Second item.</p></li></ul>"
    )
    assert html_to_plain_text(sibling_items_with_paragraphs) == (
        "- First item.\n- Second item."
    )

    implicit_sibling_close = (
        "<ul><li>First item<li>Second item</ul><p>After the list.</p>"
    )
    assert html_to_plain_text(implicit_sibling_close) == (
        "- First item\n- Second item\n\nAfter the list."
    )

    implicit_nested_close = "<ul><li>Outer<ul><li>Inner</ul><li>Next</ul>"
    assert html_to_plain_text(implicit_nested_close) == (
        "- Outer\n  - Inner\n- Next"
    )


def test_html_to_plain_text_br_and_tables():
    assert (
        html_to_plain_text("<p>Line one<br>Line two<br/>Line three</p>")
        == "Line one\nLine two\nLine three"
    )
    assert (
        html_to_plain_text("<p>First line<br><br>Second line</p>")
        == "First line\n\nSecond line"
    )

    table_markup = (
        "<table>"
        "<tr><th>Level</th><th>Location</th><th>Schedule</th></tr>"
        "<tr><td>Entry Level</td><td>Remote</td><td>Full-time</td></tr>"
        "</table>"
    )
    assert html_to_plain_text(table_markup) == "Level | Location | Schedule\nEntry Level | Remote | Full-time"


def test_html_to_plain_text_ordinary_entities_and_whitespace():
    markup = "<p>R&amp;D &mdash; Compensation &amp; Benefits&nbsp;&nbsp;(100%&nbsp;remote)</p>"
    assert html_to_plain_text(markup) == "R&D — Compensation & Benefits (100% remote)"


def test_html_to_plain_text_single_encoded_greenhouse_html():
    escaped_markup = (
        "&lt;div class=&quot;content-intro&quot;&gt;"
        "&lt;h3&gt;Overview&lt;/h3&gt;"
        "&lt;p&gt;Join our &amp;ldquo;Platform&amp;rdquo; team.&lt;/p&gt;"
        "&lt;ul&gt;&lt;li&gt;Python 3.11&lt;/li&gt;&lt;li&gt;SQL&lt;/li&gt;&lt;/ul&gt;"
        "&lt;/div&gt;"
    )
    assert html_to_plain_text(escaped_markup) == (
        "Overview\n\n"
        "Join our “Platform” team.\n\n"
        "- Python 3.11\n"
        "- SQL"
    )


def test_html_to_plain_text_double_encoded_and_numeric_hex_encodings():
    assert (
        html_to_plain_text("&amp;lt;p&amp;gt;Readable description&amp;lt;/p&amp;gt;")
        == "Readable description"
    )
    assert (
        html_to_plain_text("&#38;lt;p&#38;gt;Readable description&#38;lt;/p&#38;gt;")
        == "Readable description"
    )
    assert (
        html_to_plain_text("&#x26;lt;p&#x26;gt;Readable description&#x26;lt;/p&#x26;gt;")
        == "Readable description"
    )

    double_encoded_greenhouse = (
        "&amp;lt;div class=&amp;quot;content-intro&amp;quot;&amp;gt;"
        "&amp;lt;h3&amp;gt;Overview&amp;lt;/h3&amp;gt;"
        "&amp;lt;p&amp;gt;Build scalable APIs.&amp;lt;/p&amp;gt;"
        "&amp;lt;ul&amp;gt;&amp;lt;li&amp;gt;Python&amp;lt;/li&amp;gt;&amp;lt;li&amp;gt;PostgreSQL&amp;lt;/li&amp;gt;&amp;lt;/ul&amp;gt;"
        "&amp;lt;/div&amp;gt;"
    )
    assert html_to_plain_text(double_encoded_greenhouse) == (
        "Overview\n\nBuild scalable APIs.\n\n- Python\n- PostgreSQL"
    )


def test_html_to_plain_text_triple_encoded_bounded_decoding():
    triple_encoded = "&amp;amp;lt;p&amp;amp;gt;Hello&amp;amp;lt;/p&amp;amp;gt;"
    assert html_to_plain_text(triple_encoded) == "<p>Hello</p>"


def test_html_to_plain_text_preserves_literal_escaped_tags_inside_actual_html():
    markup = "<p>Use the &lt;script&gt; element as an example.</p>"
    assert html_to_plain_text(markup) == "Use the <script> element as an example."


def test_html_to_plain_text_suppresses_non_content_tags_including_double_encoded():
    direct_markup = (
        "<style>.job-body { color: red; }</style>"
        "<script>window.__DATA__ = { secret: 1 };</script>"
        "<noscript>Please enable JavaScript.</noscript>"
        "<template><p>Hidden template placeholder</p></template>"
        "<p>Visible job description content.</p>"
    )
    assert html_to_plain_text(direct_markup) == "Visible job description content."

    double_encoded_hidden = (
        "&amp;lt;script&amp;gt;window.__SECRET__ = 1;&amp;lt;/script&amp;gt;"
        "&amp;lt;style&amp;gt;.secret { display: none; }&amp;lt;/style&amp;gt;"
        "&amp;lt;p&amp;gt;Visible double-encoded content.&amp;lt;/p&amp;gt;"
    )
    assert html_to_plain_text(double_encoded_hidden) == "Visible double-encoded content."

    malformed_unclosed_script = "<p>Visible intro.</p><script>var secretToken = 'abc123';"
    assert html_to_plain_text(malformed_unclosed_script) == "Visible intro."


def test_html_to_plain_text_malformed_and_empty_inputs():
    malformed = "<div><p>Unclosed paragraph<h3>Heading without close<ul><li>Item one<li>Item two"
    extracted = html_to_plain_text(malformed)
    assert extracted is not None
    assert "Unclosed paragraph" in extracted
    assert "Heading without close" in extracted
    assert "- Item one" in extracted
    assert "- Item two" in extracted

    assert html_to_plain_text(None) is None
    assert html_to_plain_text("") is None
    assert html_to_plain_text("   \n\t  ") is None
    assert html_to_plain_text("<div><p><br>&nbsp;&nbsp;</p><span></span></div>") is None
    assert html_to_plain_text("<script>console.log('ignored')</script><style>body{}</style>") is None


def test_normalizer_description_fallback_and_provider_precedence():
    gh_config = ConnectorSourceConfig(
        ats_provider="greenhouse",
        company_name="Acme Corp",
        board_identifier="acme",
    )
    gh_html = (
        "&lt;div class=&quot;content-intro&quot;&gt;"
        "&lt;p&gt;We are hiring a Junior Backend Engineer.&lt;/p&gt;"
        "&lt;ul&gt;&lt;li&gt;0-2 years of experience&lt;/li&gt;&lt;/ul&gt;"
        "&lt;/div&gt;"
    )
    gh_raw = RawJobPosting(
        external_job_id="98765",
        title="Junior Backend Engineer",
        source_url="https://boards.greenhouse.io/acme/jobs/98765",
        apply_url=None,
        description_html=gh_html,
        description_text=None,
    )
    gh_norm = JobNormalizer.normalize(gh_raw, gh_config)
    assert gh_norm.description_html == gh_html
    assert gh_norm.description_text == (
        "We are hiring a Junior Backend Engineer.\n\n- 0-2 years of experience"
    )
    assert gh_norm.apply_url is None

    # Whitespace-only description_text falls back to HTML extraction
    gh_ws_raw = RawJobPosting(
        external_job_id="98766",
        title="Data Analyst",
        source_url="https://boards.greenhouse.io/acme/jobs/98766",
        description_html="<h3>Role</h3><p>Analyze product metrics.</p>",
        description_text="   \n\t  ",
    )
    gh_ws_norm = JobNormalizer.normalize(gh_ws_raw, gh_config)
    assert gh_ws_norm.description_text == "Role\n\nAnalyze product metrics."

    # Whitespace-only HTML and missing description_text remain None
    gh_empty_html_raw = RawJobPosting(
        external_job_id="98767",
        title="QA Engineer",
        source_url="https://boards.greenhouse.io/acme/jobs/98767",
        description_html="<div>&nbsp;<br></div>",
        description_text=None,
    )
    gh_empty_html_norm = JobNormalizer.normalize(gh_empty_html_raw, gh_config)
    assert gh_empty_html_norm.description_html == "<div>&nbsp;<br></div>"
    assert gh_empty_html_norm.description_text is None

    # Lever and Ashby provider-supplied descriptionPlain strings take precedence unchanged
    lever_config = ConnectorSourceConfig(
        ats_provider="lever",
        company_name="Acme Corp",
        board_identifier="acme",
    )
    lever_raw = RawJobPosting(
        external_job_id="lever-99",
        title="Platform Engineer",
        source_url="https://jobs.lever.co/acme/lever-99",
        apply_url="https://jobs.lever.co/acme/lever-99/apply",
        description_html="<div>HTML body</div>",
        description_text="Lever native descriptionPlain text.",
    )
    lever_norm = JobNormalizer.normalize(lever_raw, lever_config)
    assert lever_norm.description_text == "Lever native descriptionPlain text."

    ashby_config = ConnectorSourceConfig(
        ats_provider="ashby",
        company_name="Acme Corp",
        board_identifier="acme",
    )
    ashby_raw = RawJobPosting(
        external_job_id=None,
        title="Product Engineer",
        source_url="https://jobs.ashbyhq.com/acme/ashby-99",
        apply_url="https://jobs.ashbyhq.com/acme/ashby-99/application",
        description_html="<div>Ashby HTML body</div>",
        description_text="Ashby native descriptionPlain text.",
    )
    ashby_norm = JobNormalizer.normalize(ashby_raw, ashby_config)
    assert ashby_norm.description_text == "Ashby native descriptionPlain text."
