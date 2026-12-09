from __future__ import annotations

from dataclasses import dataclass, field
import re
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

MAX_URL_LENGTH: int = 2048
MAX_QUERY_PARAMS: int = 64
MAX_QUERY_PARAM_LENGTH: int = 512


class JobUrlResolutionError(ValueError):
    """Raised when a submitted job posting URL is invalid, unsupported, or ambiguous."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")


# Explicit user-submitted hostname allowlists (strictly separated from outbound API hosts)
GREENHOUSE_USER_HOSTS: frozenset[str] = frozenset({
    "boards.greenhouse.io",
    "job-boards.greenhouse.io",
    "job-boards.eu.greenhouse.io",
})
GREENHOUSE_CANONICAL_HOST_MAP: dict[str, str] = {
    "boards.greenhouse.io": "job-boards.greenhouse.io",
    "job-boards.greenhouse.io": "job-boards.greenhouse.io",
    "job-boards.eu.greenhouse.io": "job-boards.eu.greenhouse.io",
}
GREENHOUSE_API_HOSTS: frozenset[str] = frozenset({
    "boards-api.greenhouse.io",
})

LEVER_USER_HOSTS: frozenset[str] = frozenset({
    "jobs.lever.co",
    "jobs.eu.lever.co",
})
LEVER_CANONICAL_HOST_MAP: dict[str, str] = {
    "jobs.lever.co": "jobs.lever.co",
    "jobs.eu.lever.co": "jobs.eu.lever.co",
}
LEVER_API_HOSTS: frozenset[str] = frozenset({
    "api.lever.co",
    "api.eu.lever.co",
})

ASHBY_USER_HOSTS: frozenset[str] = frozenset({
    "jobs.ashbyhq.com",
})
ASHBY_CANONICAL_HOST_MAP: dict[str, str] = {
    "jobs.ashbyhq.com": "jobs.ashbyhq.com",
}
ASHBY_API_HOSTS: frozenset[str] = frozenset({
    "api.ashbyhq.com",
})

ALL_API_HOSTS: frozenset[str] = (
    GREENHOUSE_API_HOSTS | LEVER_API_HOSTS | ASHBY_API_HOSTS
)

# Recognized tracking parameters only; preserved in `stripped_tracking_params` and
# removed from query strings while identity-bearing and unknown parameters are kept.
TRACKING_QUERY_EXACT: frozenset[str] = frozenset({
    "fbclid",
    "gclid",
    "dclid",
    "gbraid",
    "wbraid",
    "msclkid",
    "twclid",
    "li_fat_id",
    "mc_cid",
    "mc_eid",
    "_hsenc",
    "_hsmi",
    "mkt_tok",
    "trk",
    "trkinfo",
})
TRACKING_QUERY_PREFIXES: tuple[str, ...] = (
    "utm_",
)

_BOARD_TOKEN_RE = re.compile(r"^[a-zA-Z0-9_-]+$")
_GREENHOUSE_JOB_ID_RE = re.compile(r"^[0-9]+$")
_LEVER_POSTING_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
_ASHBY_PATH_SEGMENT_RE = re.compile(r"^[a-zA-Z0-9-]+$")
_UNENCODED_WHITESPACE_OR_CONTROL_RE = re.compile(r"[\s\x00-\x1f\x7f]")


@dataclass(frozen=True, slots=True)
class ResolvedJobUrl:
    provider: str
    board_token: str
    api_region: str
    external_job_id: str | None
    url_path_identifier: str | None
    original_url: str
    normalized_submitted_url: str
    canonical_posting_url: str
    is_apply_url: bool
    api_endpoint_url: str
    stripped_tracking_params: dict[str, list[str]] = field(default_factory=dict)


def _is_tracking_param(key: str) -> bool:
    lowered = key.strip().lower()
    if lowered in TRACKING_QUERY_EXACT:
        return True
    return any(lowered.startswith(prefix) for prefix in TRACKING_QUERY_PREFIXES)


def _split_and_clean_query(
    raw_query: str,
) -> tuple[list[tuple[str, str]], dict[str, list[str]]]:
    if len(raw_query) > MAX_URL_LENGTH:
        raise JobUrlResolutionError(
            "query_too_long",
            "Query string exceeds maximum allowed length.",
        )

    try:
        pairs = parse_qsl(
            raw_query,
            keep_blank_values=True,
            max_num_fields=MAX_QUERY_PARAMS,
        )
    except ValueError as exc:
        raise JobUrlResolutionError(
            "invalid_query_string",
            f"Unable to parse query parameters or exceeded maximum count ({MAX_QUERY_PARAMS}): {exc}",
        ) from exc

    kept: list[tuple[str, str]] = []
    stripped: dict[str, list[str]] = {}
    for key, value in pairs:
        if len(key) > MAX_QUERY_PARAM_LENGTH or len(value) > MAX_QUERY_PARAM_LENGTH:
            raise JobUrlResolutionError(
                "query_param_too_long",
                "Query parameter name or value exceeds maximum allowed length.",
            )
        if _is_tracking_param(key):
            stripped.setdefault(key, []).append(value)
        else:
            kept.append((key, value))
    return kept, stripped


def _canonical_query_for_provider(
    provider: str,
    kept_query: list[tuple[str, str]],
) -> str:
    """Explicit provider-aware canonical query handling.

    Excludes Greenhouse `gh_jid` (already represented in `/jobs/{job_id}`) and
    `gh_src` (application source-tracking token) from canonical_posting_url,
    while preserving all other non-tracking and unknown query parameters across
    providers.
    """
    if provider == "greenhouse":
        canonical_pairs = [
            (key, value)
            for key, value in kept_query
            if key.lower() not in {"gh_jid", "gh_src"}
        ]
        return urlencode(canonical_pairs, doseq=True)
    if provider == "lever":
        return urlencode(kept_query, doseq=True)
    if provider == "ashby":
        return urlencode(kept_query, doseq=True)
    return urlencode(kept_query, doseq=True)


def _extract_strict_path_segments(raw_path: str) -> list[str]:
    if "//" in raw_path:
        raise JobUrlResolutionError(
            "repeated_path_slashes",
            "Repeated internal slashes in URL path are not allowed.",
        )
    segments = [seg for seg in raw_path.split("/") if seg]
    for seg in segments:
        if seg in {".", ".."}:
            raise JobUrlResolutionError(
                "invalid_path_segment",
                "Relative dot segments are not allowed in job URL paths.",
            )
    return segments


def _validate_board_token(token: str, provider: str) -> str:
    if not token or not _BOARD_TOKEN_RE.match(token):
        raise JobUrlResolutionError(
            "invalid_board_token",
            f"Invalid {provider} board token '{token}'.",
        )
    # Preserve original board token casing for upstream API requests and identifiers.
    return token


def _parse_and_validate_port(raw_url: str) -> tuple[object, int | None]:
    """Parse URL and validate port, catching malformed/out-of-range ports and empty colons."""
    try:
        parsed = urlsplit(raw_url)
    except ValueError as exc:
        raise JobUrlResolutionError(
            "malformed_url",
            f"Unable to parse URL: {exc}",
        ) from exc

    try:
        port = parsed.port
    except ValueError as exc:
        raise JobUrlResolutionError(
            "malformed_port",
            f"Malformed or out-of-range port in URL authority: {exc}",
        ) from exc

    netloc = parsed.netloc
    authority = netloc.rsplit("@", 1)[-1]
    if authority.startswith("["):
        closing_idx = authority.find("]")
        if (
            closing_idx != -1
            and closing_idx + 1 < len(authority)
            and authority[closing_idx + 1] == ":"
        ):
            empty_port_tail = authority[closing_idx + 2 :]
            if empty_port_tail == "" or not empty_port_tail.isdigit():
                raise JobUrlResolutionError(
                    "malformed_port",
                    "Malformed or empty port in URL authority.",
                )
    elif ":" in authority:
        _, port_part = authority.rsplit(":", 1)
        if port_part == "" or not port_part.isdigit():
            raise JobUrlResolutionError(
                "malformed_port",
                "Malformed or empty port in URL authority.",
            )

    if port is not None and port != 443:
        raise JobUrlResolutionError(
            "port_not_allowed",
            f"Port {port} is not allowed; omit port or use standard HTTPS port 443.",
        )

    return parsed, port


def _resolve_greenhouse(
    host: str,
    segments: list[str],
    kept_query: list[tuple[str, str]],
    stripped_tracking: dict[str, list[str]],
    original_url: str,
    clean_query_str: str,
) -> ResolvedJobUrl:
    if host not in GREENHOUSE_USER_HOSTS:
        raise JobUrlResolutionError(
            "unsupported_host",
            f"Host '{host}' is not in the accepted Greenhouse hostname allowlist.",
        )

    explicit_gh_jids = [v for k, v in kept_query if k.lower() == "gh_jid"]
    if any(not v.strip() for v in explicit_gh_jids):
        raise JobUrlResolutionError(
            "blank_posting_id",
            "Explicit gh_jid query parameter must not be blank.",
        )

    unique_gh_jids = list(dict.fromkeys(explicit_gh_jids))
    if len(unique_gh_jids) > 1:
        raise JobUrlResolutionError(
            "conflicting_posting_id",
            f"Multiple conflicting gh_jid values found: {unique_gh_jids}.",
        )
    query_job_id = unique_gh_jids[0] if unique_gh_jids else None
    if query_job_id is not None and not _GREENHOUSE_JOB_ID_RE.match(query_job_id):
        raise JobUrlResolutionError(
            "invalid_posting_id",
            f"Invalid Greenhouse gh_jid '{query_job_id}'.",
        )

    board_token: str | None = None
    path_job_id: str | None = None
    is_apply_url = False

    if len(segments) in {3, 4} and segments[1].lower() == "jobs":
        board_token = _validate_board_token(segments[0], "greenhouse")
        path_job_id = segments[2]
        if not _GREENHOUSE_JOB_ID_RE.match(path_job_id):
            raise JobUrlResolutionError(
                "invalid_posting_id",
                f"Invalid Greenhouse job ID '{path_job_id}'.",
            )
        if len(segments) == 4:
            if segments[3].lower() == "apply":
                is_apply_url = True
            else:
                raise JobUrlResolutionError(
                    "unsupported_path",
                    f"Unsupported trailing Greenhouse path segment '{segments[3]}'.",
                )
    elif len(segments) in {1, 2} and (
        len(segments) == 1 or segments[1].lower() == "jobs"
    ):
        board_token = _validate_board_token(segments[0], "greenhouse")
        if query_job_id is None:
            raise JobUrlResolutionError(
                "missing_posting_id",
                "Greenhouse board URL must specify a job ID in the path or via gh_jid.",
            )
    else:
        raise JobUrlResolutionError(
            "unsupported_path",
            "Unsupported Greenhouse job URL path structure.",
        )

    if (
        path_job_id is not None
        and query_job_id is not None
        and path_job_id != query_job_id
    ):
        raise JobUrlResolutionError(
            "conflicting_posting_id",
            (
                f"Contradictory Greenhouse job IDs: path has '{path_job_id}' "
                f"and gh_jid has '{query_job_id}'."
            ),
        )

    job_id = path_job_id or query_job_id
    assert board_token is not None and job_id is not None

    canonical_host = GREENHOUSE_CANONICAL_HOST_MAP[host]
    canonical_path = f"/{board_token}/jobs/{job_id}"
    canonical_query = _canonical_query_for_provider("greenhouse", kept_query)
    canonical_posting_url = urlunsplit(
        ("https", canonical_host, canonical_path, canonical_query, "")
    )
    normalized_submitted_url = urlunsplit(
        ("https", host, "/" + "/".join(segments), clean_query_str, "")
    )
    api_endpoint_url = (
        f"https://boards-api.greenhouse.io/v1/boards/{board_token}/jobs/{job_id}"
    )

    return ResolvedJobUrl(
        provider="greenhouse",
        board_token=board_token,
        api_region="global",
        external_job_id=job_id,
        url_path_identifier=job_id,
        original_url=original_url,
        normalized_submitted_url=normalized_submitted_url,
        canonical_posting_url=canonical_posting_url,
        is_apply_url=is_apply_url,
        api_endpoint_url=api_endpoint_url,
        stripped_tracking_params=stripped_tracking,
    )


def _resolve_lever(
    host: str,
    segments: list[str],
    kept_query: list[tuple[str, str]],
    stripped_tracking: dict[str, list[str]],
    original_url: str,
    clean_query_str: str,
) -> ResolvedJobUrl:
    if host not in LEVER_USER_HOSTS:
        raise JobUrlResolutionError(
            "unsupported_host",
            f"Host '{host}' is not in the accepted Lever hostname allowlist.",
        )

    if len(segments) not in {2, 3}:
        raise JobUrlResolutionError(
            "unsupported_path",
            "Lever URL must match /<board_token>/<posting_id>[/apply].",
        )
    if len(segments) == 3 and segments[2].lower() != "apply":
        raise JobUrlResolutionError(
            "unsupported_path",
            f"Unsupported trailing Lever path segment '{segments[2]}'.",
        )

    board_token = _validate_board_token(segments[0], "lever")
    posting_id = segments[1].lower()
    if not _LEVER_POSTING_UUID_RE.match(posting_id):
        raise JobUrlResolutionError(
            "invalid_posting_id",
            f"Invalid Lever posting identifier '{segments[1]}'.",
        )

    is_apply_url = len(segments) == 3 and segments[2].lower() == "apply"
    api_region = "eu" if host == "jobs.eu.lever.co" else "global"
    canonical_host = LEVER_CANONICAL_HOST_MAP[host]
    api_host = "api.eu.lever.co" if api_region == "eu" else "api.lever.co"
    canonical_path = f"/{board_token}/{posting_id}"
    canonical_query = _canonical_query_for_provider("lever", kept_query)
    canonical_posting_url = urlunsplit(
        ("https", canonical_host, canonical_path, canonical_query, "")
    )
    normalized_submitted_url = urlunsplit(
        ("https", host, "/" + "/".join(segments), clean_query_str, "")
    )
    api_endpoint_url = f"https://{api_host}/v0/postings/{board_token}/{posting_id}"

    return ResolvedJobUrl(
        provider="lever",
        board_token=board_token,
        api_region=api_region,
        external_job_id=posting_id,
        url_path_identifier=posting_id,
        original_url=original_url,
        normalized_submitted_url=normalized_submitted_url,
        canonical_posting_url=canonical_posting_url,
        is_apply_url=is_apply_url,
        api_endpoint_url=api_endpoint_url,
        stripped_tracking_params=stripped_tracking,
    )


def _resolve_ashby(
    host: str,
    segments: list[str],
    kept_query: list[tuple[str, str]],
    stripped_tracking: dict[str, list[str]],
    original_url: str,
    clean_query_str: str,
) -> ResolvedJobUrl:
    if host not in ASHBY_USER_HOSTS:
        raise JobUrlResolutionError(
            "unsupported_host",
            f"Host '{host}' is not in the accepted Ashby hostname allowlist.",
        )

    if len(segments) != 2:
        raise JobUrlResolutionError(
            "unsupported_path",
            "Ashby posting URL must match /<board_token>/<posting_segment>.",
        )

    board_token = _validate_board_token(segments[0], "ashby")
    path_segment = segments[1]
    if not path_segment or not _ASHBY_PATH_SEGMENT_RE.match(path_segment):
        raise JobUrlResolutionError(
            "invalid_posting_segment",
            f"Invalid Ashby posting path segment '{segments[1]}'.",
        )

    canonical_host = ASHBY_CANONICAL_HOST_MAP[host]
    canonical_path = f"/{board_token}/{path_segment}"
    canonical_query = _canonical_query_for_provider("ashby", kept_query)
    canonical_posting_url = urlunsplit(
        ("https", canonical_host, canonical_path, canonical_query, "")
    )
    normalized_submitted_url = urlunsplit(
        ("https", host, "/" + "/".join(segments), clean_query_str, "")
    )
    api_endpoint_url = f"https://api.ashbyhq.com/posting-api/job-board/{board_token}"

    return ResolvedJobUrl(
        provider="ashby",
        board_token=board_token,
        api_region="global",
        external_job_id=None,
        url_path_identifier=path_segment,
        original_url=original_url,
        normalized_submitted_url=normalized_submitted_url,
        canonical_posting_url=canonical_posting_url,
        is_apply_url=False,
        api_endpoint_url=api_endpoint_url,
        stripped_tracking_params=stripped_tracking,
    )


def resolve_job_url(raw_url: str) -> ResolvedJobUrl:
    """Validate and resolve a user-submitted ATS posting URL (HTTPS only)."""
    if not isinstance(raw_url, str) or raw_url == "":
        raise JobUrlResolutionError(
            "empty_url",
            "Job URL must be a non-empty string.",
        )

    if _UNENCODED_WHITESPACE_OR_CONTROL_RE.search(raw_url):
        raise JobUrlResolutionError(
            "invalid_url_characters",
            "Job URL must not contain leading/trailing whitespace, unencoded whitespace, or ASCII control characters.",
        )

    if len(raw_url) > MAX_URL_LENGTH:
        raise JobUrlResolutionError(
            "url_too_long",
            f"Job URL exceeds maximum allowed length of {MAX_URL_LENGTH} characters.",
        )

    original_url = raw_url
    parsed, _ = _parse_and_validate_port(original_url)

    if parsed.scheme != "https":
        raise JobUrlResolutionError(
            "https_required",
            "Only HTTPS URLs are accepted; HTTP is not allowed.",
        )

    if (
        parsed.username is not None
        or parsed.password is not None
        or "@" in parsed.netloc
    ):
        raise JobUrlResolutionError(
            "credentials_not_allowed",
            "URLs containing user information or credentials are not allowed.",
        )

    host = (parsed.hostname or "").lower().rstrip(".")
    if not host:
        raise JobUrlResolutionError("missing_host", "URL is missing a valid hostname.")

    if host in ALL_API_HOSTS:
        raise JobUrlResolutionError(
            "api_host_not_allowed",
            f"Host '{host}' is an outbound API host and is not allowed as a submitted URL.",
        )

    kept_query, stripped_tracking = _split_and_clean_query(parsed.query)
    clean_query_str = urlencode(kept_query, doseq=True)
    segments = _extract_strict_path_segments(parsed.path)

    if host in GREENHOUSE_USER_HOSTS:
        return _resolve_greenhouse(
            host=host,
            segments=segments,
            kept_query=kept_query,
            stripped_tracking=stripped_tracking,
            original_url=original_url,
            clean_query_str=clean_query_str,
        )

    if host in LEVER_USER_HOSTS:
        return _resolve_lever(
            host=host,
            segments=segments,
            kept_query=kept_query,
            stripped_tracking=stripped_tracking,
            original_url=original_url,
            clean_query_str=clean_query_str,
        )

    if host in ASHBY_USER_HOSTS:
        return _resolve_ashby(
            host=host,
            segments=segments,
            kept_query=kept_query,
            stripped_tracking=stripped_tracking,
            original_url=original_url,
            clean_query_str=clean_query_str,
        )

    raise JobUrlResolutionError(
        "unsupported_host",
        f"Host '{host}' is not in the supported ATS posting hostname allowlist.",
    )