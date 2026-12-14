import copy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
import html
from html.parser import HTMLParser
import re
from typing import Any, Dict, List, Optional, Tuple
import unicodedata
from urllib.parse import urlparse, urlunparse

from app.services.connectors.base import ConnectorSourceConfig, RawJobPosting


_MAX_ENTITY_UNESCAPE_PASSES = 2

_IGNORED_HTML_TAGS = frozenset({"script", "style", "noscript", "template"})
_HEADING_HTML_TAGS = frozenset({"h1", "h2", "h3", "h4", "h5", "h6"})
_BLOCK_HTML_TAGS = frozenset(
    {
        "p",
        "div",
        "section",
        "article",
        "header",
        "footer",
        "aside",
        "main",
        "blockquote",
        "pre",
        "figure",
        "figcaption",
        "address",
        "dl",
        "dt",
        "dd",
        "hr",
        "caption",
    }
)

_REAL_HTML_TAG_RE = re.compile(
    r"<(?:!DOCTYPE|/?[a-zA-Z][a-zA-Z0-9-]*)(?:\s[^<>]*)?/?>",
    re.IGNORECASE,
)
_AMP_LAYER = r"(?:amp;|#0*38;|#x0*26;)"
_ESCAPED_LT = rf"&{_AMP_LAYER}{{0,2}}(?:lt;|#0*60;|#x0*3c;)"
_ESCAPED_GT = rf"&{_AMP_LAYER}{{0,2}}(?:gt;|#0*62;|#x0*3e;)"
_ESCAPED_HTML_TAG_RE = re.compile(
    rf"{_ESCAPED_LT}/?[a-zA-Z][a-zA-Z0-9-]*(?:(?:\s+[^<>]{{0,500}}?)?|/?){_ESCAPED_GT}",
    re.IGNORECASE,
)

_SOURCE_LINE_WS_RE = re.compile(r"[\r\n\t]+")
_ZERO_WIDTH_RE = re.compile(r"[\u200b\u200c\u200d\ufeff]")
_HORIZONTAL_WS_RE = re.compile(r"[ \t\f\v]+")
_EXCESS_NEWLINES_RE = re.compile(r"\n{3,}")


def _decode_entity_escaped_html(raw_html: str) -> str:
    """
    Bounded unescape pass (at most 2 passes) for payloads where HTML markup
    itself is entity-encoded (single, double, numeric, hex, or triple-layered),
    while refusing to decode escaped entities inside strings that already contain
    real HTML tags.
    """
    current = raw_html
    for _ in range(_MAX_ENTITY_UNESCAPE_PASSES):
        if _REAL_HTML_TAG_RE.search(current):
            break
        if not _ESCAPED_HTML_TAG_RE.search(current):
            break
        decoded = html.unescape(current)
        if decoded == current:
            break
        current = decoded
    return current


class _DescriptionHTMLToTextParser(HTMLParser):
    """
    Standard-library HTML-to-plain-text converter that preserves paragraph,
    heading, list, line-break, and table boundaries while ignoring non-content tags.

    Structural newlines are deferred until the next content token is emitted.
    This lets the next element choose the correct boundary: paragraphs need two
    newlines, while adjacent list items and table rows need one.
    """

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: List[str] = []
        self._ignored_stack: List[str] = []
        self._list_stack: List[Dict[str, Any]] = []
        self._orphan_item: Optional[Dict[str, Any]] = None
        self._table_stack: List[bool] = []
        self._pre_depth: int = 0
        self._row_has_cell: bool = False
        self._li_leading: bool = False
        self._pending_newlines: Optional[int] = None
        self._trailing_newlines: int = 0

    def _append_raw(self, chunk: str) -> None:
        if not chunk:
            return
        self._parts.append(chunk)
        if chunk.endswith("\n"):
            self._trailing_newlines = len(chunk) - len(chunk.rstrip("\n"))
        else:
            self._trailing_newlines = 0

    def _flush_pending(self) -> None:
        if self._pending_newlines is None:
            return
        needed = max(0, self._pending_newlines - self._trailing_newlines)
        if needed:
            self._append_raw("\n" * needed)
        self._pending_newlines = None

    def _emit(self, chunk: str) -> None:
        if not chunk:
            return
        if self._pending_newlines is not None:
            # Ignore source-formatting whitespace at a structural boundary.
            # Preserve whitespace inside <pre>, where it is meaningful.
            if chunk.strip() or self._pre_depth > 0:
                self._flush_pending()
            else:
                return
        self._append_raw(chunk)

    def _request_newlines(self, count: int) -> None:
        # Replace an uncommitted structural boundary with the separator required
        # by the next element (e.g. sibling <li> overrides a paragraph's 2).
        self._pending_newlines = max(0, count)

    def _emit_br(self) -> None:
        # Explicit <br> elements are content, not deduplicated structural edges.
        self._flush_pending()
        self._li_leading = False
        self._append_raw("\n")

    def _current_item(self) -> Optional[Dict[str, Any]]:
        for context in reversed(self._list_stack):
            if context["item"] is not None:
                return context["item"]
        return self._orphan_item

    def _new_item_state(self) -> Dict[str, Any]:
        return {
            "block_depth": 0,
            "block_count": 0,
            "has_content": False,
        }

    def _start_block(self) -> None:
        item = self._current_item()
        if item is None:
            if not self._li_leading:
                self._request_newlines(2)
            return

        if item["block_depth"] == 0:
            # The first block follows the list marker. Later top-level blocks
            # inside the same item are separate paragraphs/sections.
            if item["block_count"] > 0 or item["has_content"]:
                self._request_newlines(2)
            item["block_count"] += 1
        item["block_depth"] += 1

    def _end_block(self) -> None:
        item = self._current_item()
        if item is not None and item["block_depth"] > 0:
            item["block_depth"] -= 1
            if item["block_depth"] == 0:
                self._request_newlines(2)
        elif item is None:
            self._request_newlines(2)
        self._li_leading = False

    def _open_list_item(self) -> None:
        if self._list_stack:
            context = self._list_stack[-1]
            has_previous = context["has_items"] or context["item"] is not None

            if context["item"] is not None:
                # HTMLParser does not synthesize </li> before a sibling <li>.
                # The active item belongs to this list, so close it implicitly.
                context["item"] = None

            if has_previous:
                self._request_newlines(1)
            elif self._pending_newlines is None:
                # Preserve an existing list-opening boundary (2 at top level,
                # 1 for a nested list); otherwise begin the first item cleanly.
                self._request_newlines(1)

            context["count"] += 1
            context["has_items"] = True
            context["item"] = self._new_item_state()
            bullet = f"{context['count']}. " if context["tag"] == "ol" else "- "
            indent = "  " * max(0, len(self._list_stack) - 1)
        else:
            if self._orphan_item is not None:
                self._request_newlines(1)
            elif self._pending_newlines is None:
                self._request_newlines(1)
            self._orphan_item = self._new_item_state()
            bullet = "- "
            indent = ""

        self._emit(f"{indent}{bullet}")
        self._li_leading = True

    def _close_list_item(self) -> None:
        # Close the nearest still-open item. Parent items remain open while a
        # nested list is on the stack and resume when that nested list closes.
        for context in reversed(self._list_stack):
            if context["item"] is not None:
                context["item"] = None
                self._li_leading = False
                return
        if self._orphan_item is not None:
            self._orphan_item = None
        self._li_leading = False

    def _close_list(self, tag_lower: str) -> None:
        matching_index = None
        for index in range(len(self._list_stack) - 1, -1, -1):
            if self._list_stack[index]["tag"] == tag_lower:
                matching_index = index
                break

        if matching_index is not None:
            # Drop this list and any malformed descendants. The parent list's
            # item context is outside the slice and therefore remains active.
            del self._list_stack[matching_index:]

        self._li_leading = False
        self._request_newlines(1 if self._list_stack else 2)

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        tag_lower = tag.lower()
        if tag_lower in _IGNORED_HTML_TAGS:
            self._ignored_stack.append(tag_lower)
            return
        if self._ignored_stack:
            return

        if tag_lower == "pre":
            self._pre_depth += 1
            self._start_block()
        elif tag_lower == "br":
            self._emit_br()
        elif tag_lower in ("ul", "ol"):
            self._li_leading = False
            self._request_newlines(1 if self._list_stack else 2)
            self._list_stack.append(
                {"tag": tag_lower, "count": 0, "item": None, "has_items": False}
            )
        elif tag_lower == "li":
            self._open_list_item()
        elif tag_lower == "table":
            self._start_block()
            self._table_stack.append(False)
        elif tag_lower == "tr":
            self._li_leading = False
            self._row_has_cell = False
            if self._table_stack and not self._table_stack[-1]:
                # Retain the table's opening boundary for its first row.
                self._table_stack[-1] = True
                if self._pending_newlines is None:
                    self._request_newlines(1)
            else:
                self._request_newlines(1)
        elif tag_lower in ("td", "th"):
            self._li_leading = False
            if self._row_has_cell:
                self._emit(" | ")
            self._row_has_cell = True
        elif tag_lower == "hr":
            self._li_leading = False
            self._request_newlines(1 if self._current_item() is not None else 2)
        elif tag_lower in _HEADING_HTML_TAGS or tag_lower in _BLOCK_HTML_TAGS:
            self._start_block()

    def handle_startendtag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        tag_lower = tag.lower()
        if tag_lower in _IGNORED_HTML_TAGS or self._ignored_stack:
            return
        if tag_lower == "br":
            self._emit_br()
        elif tag_lower == "hr":
            self._li_leading = False
            self._request_newlines(1 if self._current_item() is not None else 2)

    def handle_endtag(self, tag: str) -> None:
        tag_lower = tag.lower()
        if self._ignored_stack:
            if tag_lower in self._ignored_stack:
                while self._ignored_stack:
                    popped = self._ignored_stack.pop()
                    if popped == tag_lower:
                        break
            return

        if tag_lower == "pre":
            if self._pre_depth > 0:
                self._pre_depth -= 1
            self._end_block()
        elif tag_lower in ("ul", "ol"):
            self._close_list(tag_lower)
        elif tag_lower == "li":
            self._close_list_item()
        elif tag_lower == "table":
            if self._table_stack:
                self._table_stack.pop()
            self._end_block()
        elif tag_lower == "tr":
            self._li_leading = False
        elif tag_lower in _HEADING_HTML_TAGS or tag_lower in _BLOCK_HTML_TAGS:
            self._end_block()

    def handle_data(self, data: str) -> None:
        if self._ignored_stack or not data:
            return
        text_chunk = data if self._pre_depth > 0 else _SOURCE_LINE_WS_RE.sub(" ", data)
        if text_chunk.strip():
            item = self._current_item()
            if item is not None:
                item["has_content"] = True
            if self._li_leading:
                self._li_leading = False
        self._emit(text_chunk)

    def get_text(self) -> str:
        return "".join(self._parts)


def _normalize_extracted_text(raw_text: str) -> Optional[str]:
    if not raw_text:
        return None

    cleaned = raw_text.replace("\r\n", "\n").replace("\r", "\n")
    cleaned = cleaned.replace("\u00a0", " ").replace("\u2007", " ").replace("\u202f", " ")
    cleaned = _ZERO_WIDTH_RE.sub("", cleaned)

    normalized_lines: List[str] = []
    for line in cleaned.split("\n"):
        stripped_end = line.rstrip(" \t\f\v")
        if not stripped_end.strip():
            normalized_lines.append("")
            continue
        leading_spaces = len(stripped_end) - len(stripped_end.lstrip(" "))
        indent = " " * min(leading_spaces, 8) if leading_spaces >= 2 else ""
        content = _HORIZONTAL_WS_RE.sub(" ", stripped_end.strip())
        normalized_lines.append(f"{indent}{content}")

    joined = "\n".join(normalized_lines)
    joined = _EXCESS_NEWLINES_RE.sub("\n\n", joined).strip("\n")
    return joined if joined else None


def html_to_plain_text(html_content: Optional[str]) -> Optional[str]:
    """
    Convert HTML job description markup into readable, structured plain text.
    Returns None when the input contains no meaningful readable content or cannot
    be safely parsed.
    """
    if not isinstance(html_content, str) or not html_content.strip():
        return None

    decoded = _decode_entity_escaped_html(html_content)
    parser = _DescriptionHTMLToTextParser()
    try:
        parser.feed(decoded)
        parser.close()
        raw_extracted = parser.get_text()
    except Exception:
        return None

    return _normalize_extracted_text(raw_extracted)


class NormalizationError(Exception):
    """Raised when job normalization fails due to invalid or malformed input."""
    pass


@dataclass
class NormalizedJob:
    company_name: str
    title: str
    normalized_title: str
    source_url: str
    canonical_url: str
    apply_url: Optional[str] = None
    external_job_id: Optional[str] = None
    requisition_id: Optional[str] = None
    location_raw: Optional[str] = None
    location_normalized: Optional[str] = None
    employment_type: Optional[str] = None
    workplace_type: Optional[str] = None
    description_html: Optional[str] = None
    description_text: Optional[str] = None
    published_at: Optional[datetime] = None
    salary_min: Optional[Decimal] = None
    salary_max: Optional[Decimal] = None
    salary_currency: Optional[str] = None
    salary_period: Optional[str] = None
    dedupe_key: str = ""
    is_prospect: bool = False
    raw_payload: Dict[str, Any] = field(default_factory=dict)


class JobNormalizer:
    """
    Provider-independent normalization engine converting RawJobPosting objects
    into canonical NormalizedJob instances.
    """

    EMPLOYMENT_TYPE_MAP = {
        "full-time": "full_time",
        "fulltime": "full_time",
        "full time": "full_time",
        "permanent": "full_time",
        "part-time": "part_time",
        "parttime": "part_time",
        "part time": "part_time",
        "contract": "contract",
        "contractor": "contract",
        "intern": "internship",
        "internship": "internship",
        "temporary": "temporary",
        "temp": "temporary",
    }

    WORKPLACE_TYPE_MAP = {
        "remote": "remote",
        "wfh": "remote",
        "virtual": "remote",
        "onsite": "onsite",
        "on-site": "onsite",
        "office": "onsite",
        "hybrid": "hybrid",
    }

    @staticmethod
    def normalize_title(title: str) -> Tuple[str, str]:
        if not title or not isinstance(title, str):
            raise NormalizationError("Job title cannot be empty or non-string during normalization.")
        cleaned = " ".join(title.split())
        if not cleaned:
            raise NormalizationError("Job title cannot be empty after whitespace normalization.")
        normalized_unicode = unicodedata.normalize("NFKC", cleaned)
        normalized_title = normalized_unicode.casefold()
        return cleaned, normalized_title

    @staticmethod
    def normalize_canonical_url(url: Optional[str]) -> str:
        if not url or not isinstance(url, str):
            raise NormalizationError("Source URL is required and must be a string.")
        cleaned = url.strip()
        if not cleaned.lower().startswith(("http://", "https://")):
            raise NormalizationError(f"Invalid absolute URL: {cleaned}")

        try:
            parsed = urlparse(cleaned)
            scheme = parsed.scheme.lower()
            netloc = parsed.netloc.lower()
            if not netloc:
                raise NormalizationError(f"URL missing hostname: {cleaned}")

            if ":" in netloc:
                host_part, port_str = netloc.rsplit(":", 1)
                if port_str.isdigit():
                    port = int(port_str)
                    if not (0 < port <= 65535):
                        raise NormalizationError(f"Invalid port in URL: {cleaned}")
                else:
                    raise NormalizationError(f"Invalid port in URL: {cleaned}")

            if scheme == "http" and netloc.endswith(":80"):
                netloc = netloc[:-3]
            elif scheme == "https" and netloc.endswith(":443"):
                netloc = netloc[:-4]

            path = parsed.path
            if path and path != "/" and path.endswith("/"):
                path = path.rstrip("/")

            rebuilt = urlunparse((scheme, netloc, path, parsed.params, parsed.query, ""))
            return rebuilt
        except Exception as e:
            if isinstance(e, NormalizationError):
                raise e
            raise NormalizationError(f"Malformed URL '{cleaned}': {str(e)}")

    @staticmethod
    def normalize_apply_url(url: Optional[str]) -> Optional[str]:
        if not url or not isinstance(url, str):
            return None
        cleaned = url.strip()
        if not cleaned.lower().startswith(("http://", "https://")):
            return None
        try:
            parsed = urlparse(cleaned)
            scheme = parsed.scheme.lower()
            netloc = parsed.netloc.lower()
            if not netloc:
                return None
            if scheme == "http" and netloc.endswith(":80"):
                netloc = netloc[:-3]
            elif scheme == "https" and netloc.endswith(":443"):
                netloc = netloc[:-4]
            path = parsed.path
            if path and path != "/" and path.endswith("/"):
                path = path.rstrip("/")
            return urlunparse((scheme, netloc, path, parsed.params, parsed.query, ""))
        except Exception:
            return None

    @classmethod
    def normalize(cls, raw: RawJobPosting, config: ConnectorSourceConfig) -> NormalizedJob:
        if not raw or not isinstance(raw, RawJobPosting):
            raise NormalizationError("A valid RawJobPosting object is required for normalization.")
        if not config or not isinstance(config, ConnectorSourceConfig):
            raise NormalizationError("A valid ConnectorSourceConfig object is required for normalization.")

        if not config.company_name or not isinstance(config.company_name, str) or not config.company_name.strip():
            raise NormalizationError("ConnectorSourceConfig must supply a valid company_name.")

        company_name = config.company_name.strip()
        title, normalized_title = cls.normalize_title(raw.title)

        source_url = raw.source_url.strip() if raw.source_url and isinstance(raw.source_url, str) else ""
        if not source_url:
            raise NormalizationError("RawJobPosting must provide a valid source_url.")

        canonical_url = cls.normalize_canonical_url(source_url)
        apply_url = cls.normalize_apply_url(raw.apply_url)

        location_raw = raw.location_raw.strip() if raw.location_raw and isinstance(raw.location_raw, str) else None
        location_normalized = " ".join(location_raw.lower().split()) if location_raw else None

        employment_type = None
        if raw.employment_type_raw and isinstance(raw.employment_type_raw, str):
            emp_key = raw.employment_type_raw.strip().lower()
            employment_type = cls.EMPLOYMENT_TYPE_MAP.get(emp_key, None)

        workplace_type = None
        if raw.workplace_type_raw and isinstance(raw.workplace_type_raw, str):
            work_key = raw.workplace_type_raw.strip().lower()
            workplace_type = cls.WORKPLACE_TYPE_MAP.get(work_key, None)

        description_html = raw.description_html if isinstance(raw.description_html, str) else None
        raw_description_text = raw.description_text if isinstance(raw.description_text, str) else None
        if raw_description_text is not None and raw_description_text.strip():
            description_text = raw_description_text
        elif description_html is not None and description_html.strip():
            description_text = html_to_plain_text(description_html)
        else:
            description_text = None

        # Published timestamp handling
        published_at = None
        if raw.published_at is not None:
            if isinstance(raw.published_at, datetime):
                dt = raw.published_at
                if dt.tzinfo is None:
                    published_at = dt.replace(tzinfo=timezone.utc)
                else:
                    published_at = dt.astimezone(timezone.utc)
            else:
                raise NormalizationError(f"Invalid published_at timestamp format: {raw.published_at}")

        # Salary normalization & strict validation (reject booleans, non-finite, negative, min > max)
        salary_min = raw.salary_min
        salary_max = raw.salary_max

        def is_valid_salary(val):
            if val is None:
                return True
            if isinstance(val, bool):
                return False
            if isinstance(val, (int, float, Decimal)):
                try:
                    d = Decimal(str(val))
                    return d.is_finite() and d >= 0
                except Exception:
                    return False
            return False

        min_valid = is_valid_salary(salary_min)
        max_valid = is_valid_salary(salary_max)

        d_min = Decimal(str(salary_min)) if salary_min is not None and min_valid else None
        d_max = Decimal(str(salary_max)) if salary_max is not None and max_valid else None

        if not min_valid or not max_valid or (d_min is not None and d_max is not None and d_min > d_max):
            salary_min = None
            salary_max = None
        else:
            salary_min = d_min
            salary_max = d_max

        salary_currency = raw.salary_currency.strip().upper() if raw.salary_currency and isinstance(raw.salary_currency, str) else None
        salary_period = raw.salary_period.strip().lower() if raw.salary_period and isinstance(raw.salary_period, str) else None

        dedupe_key = f"{company_name.lower()}|{normalized_title}|{location_normalized or 'unknown'}"
        raw_payload_copy = copy.deepcopy(raw.raw_payload) if isinstance(raw.raw_payload, dict) else {}

        return NormalizedJob(
            company_name=company_name,
            title=title,
            normalized_title=normalized_title,
            source_url=source_url,
            canonical_url=canonical_url,
            apply_url=apply_url,
            external_job_id=raw.external_job_id,
            requisition_id=raw.requisition_id,
            location_raw=location_raw,
            location_normalized=location_normalized,
            employment_type=employment_type,
            workplace_type=workplace_type,
            description_html=description_html,
            description_text=description_text,
            published_at=published_at,
            salary_min=salary_min,
            salary_max=salary_max,
            salary_currency=salary_currency,
            salary_period=salary_period,
            dedupe_key=dedupe_key,
            is_prospect=raw.is_prospect,
            raw_payload=raw_payload_copy,
        )