from typing import List, Optional, Any, Dict
from decimal import Decimal, InvalidOperation
from urllib.parse import quote
from app.services.connectors.base import BaseConnector, RawJobPosting, ConnectorSourceConfig, ConnectorValidationError


class LeverConnector(BaseConnector):
    """
    Connector for public Lever Postings APIs:
    Global: GET https://api.lever.co/v0/postings/{site}?skip=0&limit=100&mode=json
    EU:     GET https://api.eu.lever.co/v0/postings/{site}?skip=0&limit=100&mode=json
    """

    GLOBAL_BASE_URL = "https://api.lever.co/v0/postings"
    EU_BASE_URL = "https://api.eu.lever.co/v0/postings"

    INTERVAL_MAP = {
        "per-year": "yearly",
        "yearly": "yearly",
        "annual": "yearly",
        "per-month": "monthly",
        "monthly": "monthly",
        "per-week": "weekly",
        "weekly": "weekly",
        "per-day": "daily",
        "daily": "daily",
        "per-hour": "hourly",
        "hourly": "hourly"
    }

    def fetch_postings(self, config: ConnectorSourceConfig) -> List[RawJobPosting]:
        if not config or config.ats_provider.lower() != "lever":
            raise ConnectorValidationError(f"Invalid ATS provider '{config.ats_provider if config else None}'; expected 'lever'.")

        if not config.board_identifier or not config.board_identifier.strip():
            raise ConnectorValidationError("Lever site identifier (board_identifier) cannot be empty.")

        region = (config.api_region or "global").lower()
        if region not in ("global", "eu"):
            raise ConnectorValidationError(f"Invalid Lever API region '{region}'; expected 'global' or 'eu'.")

        base_url = self.EU_BASE_URL if region == "eu" else self.GLOBAL_BASE_URL
        safe_site = quote(config.board_identifier.strip(), safe="")
        url = f"{base_url}/{safe_site}"

        page_size = 100
        max_safety_limit = 10000
        skip = 0
        raw_postings: List[RawJobPosting] = []

        while skip < max_safety_limit:
            params = {"skip": skip, "limit": page_size, "mode": "json"}
            data = self._request(url, params=params)

            if not isinstance(data, list):
                raise ConnectorValidationError("Invalid Lever response structure: root must be a JSON array.")

            if not data:
                break

            for item in data:
                if not isinstance(item, dict):
                    raise ConnectorValidationError("Invalid Lever posting item: expected a JSON object.")

                posting_id = item.get("id")
                if not posting_id or not str(posting_id).strip():
                    raise ConnectorValidationError("Invalid Lever posting: missing required 'id' field.")

                external_job_id = str(posting_id).strip()

                title = item.get("text")
                if not isinstance(title, str) or not title.strip():
                    raise ConnectorValidationError(f"Invalid Lever posting (id: {external_job_id}): missing or empty 'text' (title) field.")

                hosted_url = item.get("hostedUrl")
                if not isinstance(hosted_url, str) or not hosted_url.strip() or not (hosted_url.startswith("http://") or hosted_url.startswith("https://")):
                    raise ConnectorValidationError(f"Invalid Lever posting (id: {external_job_id}): missing or invalid 'hostedUrl'.")

                apply_url = item.get("applyUrl")
                if apply_url is not None and not isinstance(apply_url, str):
                    apply_url = None

                categories = item.get("categories")
                location_raw = None
                employment_type_raw = None
                workplace_type_raw = None

                if isinstance(categories, dict):
                    all_locs = categories.get("allLocations")
                    if isinstance(all_locs, list) and all_locs:
                        location_raw = ", ".join([str(loc).strip() for loc in all_locs if loc])
                    else:
                        loc = categories.get("location")
                        if isinstance(loc, str) and loc.strip():
                            location_raw = loc.strip()

                    commitment = categories.get("commitment")
                    if isinstance(commitment, str):
                        employment_type_raw = commitment.strip()

                workplace = item.get("workplaceType")
                if isinstance(workplace, str):
                    workplace_type_raw = workplace.strip()

                description_html = item.get("description")
                description_text = item.get("descriptionPlain")

                # Parse salary range
                salary_min = None
                salary_max = None
                salary_currency = None
                salary_period = None

                salary_range = item.get("salaryRange")
                if isinstance(salary_range, dict):
                    try:
                        min_val = salary_range.get("min")
                        max_val = salary_range.get("max")
                        if min_val is not None:
                            salary_min = Decimal(str(min_val))
                        if max_val is not None:
                            salary_max = Decimal(str(max_val))
                    except (InvalidOperation, ValueError, TypeError):
                        pass

                    curr = salary_range.get("currency")
                    if isinstance(curr, str) and curr.strip():
                        salary_currency = curr.strip().upper()

                    interval = salary_range.get("interval")
                    if isinstance(interval, str) and interval.strip():
                        normalized_interval = interval.strip().lower()
                        salary_period = self.INTERVAL_MAP.get(normalized_interval)

                raw_postings.append(
                    RawJobPosting(
                        external_job_id=external_job_id,
                        title=title.strip(),
                        source_url=hosted_url.strip(),
                        apply_url=apply_url.strip() if apply_url else None,
                        location_raw=location_raw,
                        description_html=description_html if isinstance(description_html, str) else None,
                        description_text=description_text if isinstance(description_text, str) else None,
                        published_at=None,
                        employment_type_raw=employment_type_raw,
                        workplace_type_raw=workplace_type_raw,
                        requisition_id=None,
                        salary_min=salary_min,
                        salary_max=salary_max,
                        salary_currency=salary_currency,
                        salary_period=salary_period,
                        is_prospect=False,
                        raw_payload=item
                    )
                )

            if len(data) < page_size:
                break

            skip += page_size

        if skip >= max_safety_limit and len(data) == page_size:
            raise ConnectorValidationError("Lever pagination safety limit exceeded without reaching end of feed.")

        return raw_postings