from typing import List, Optional, Any, Dict
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone, timedelta
from urllib.parse import quote
from app.services.connectors.base import BaseConnector, RawJobPosting, ConnectorSourceConfig, ConnectorValidationError


class AshbyConnector(BaseConnector):
    """
    Connector for public Ashby Job Board APIs:
    GET https://api.ashbyhq.com/posting-api/job-board/{job_board_name}?includeCompensation=true
    """

    BASE_URL = "https://api.ashbyhq.com/posting-api/job-board"

    EMPLOYMENT_TYPE_MAP = {
        "FullTime": "full_time",
        "PartTime": "part_time",
        "Intern": "internship",
        "Contract": "contract",
        "Temporary": "temporary",
    }

    WORKPLACE_TYPE_MAP = {
        "OnSite": "onsite",
        "Remote": "remote",
        "Hybrid": "hybrid",
    }

    INTERVAL_MAP = {
        "1 YEAR": "yearly",
        "YEARLY": "yearly",
        "1 MONTH": "monthly",
        "MONTHLY": "monthly",
        "1 WEEK": "weekly",
        "WEEKLY": "weekly",
        "1 DAY": "daily",
        "DAILY": "daily",
        "1 HOUR": "hourly",
        "HOURLY": "hourly",
    }

    def fetch_postings(self, config: ConnectorSourceConfig) -> List[RawJobPosting]:
        if not config:
            raise ConnectorValidationError("ConnectorSourceConfig cannot be None.")

        if not config.ats_provider or config.ats_provider.lower() != "ashby":
            raise ConnectorValidationError(f"Invalid ATS provider '{config.ats_provider if config else None}'; expected 'ashby'.")

        if not config.company_name or not config.company_name.strip():
            raise ConnectorValidationError("Company name cannot be empty.")

        if not config.board_identifier or not config.board_identifier.strip():
            raise ConnectorValidationError("Ashby board identifier cannot be empty.")

        safe_board = quote(config.board_identifier.strip(), safe="")
        url = f"{self.BASE_URL}/{safe_board}"
        data = self._request(url, params={"includeCompensation": "true"})

        if not isinstance(data, dict):
            raise ConnectorValidationError("Invalid Ashby response structure: root must be a JSON object.")

        if "jobs" not in data:
            raise ConnectorValidationError("Invalid Ashby response structure: missing 'jobs' key.")

        jobs_list = data["jobs"]
        if not isinstance(jobs_list, list):
            raise ConnectorValidationError("Invalid Ashby response structure: 'jobs' must be an array.")

        raw_postings: List[RawJobPosting] = []

        for item in jobs_list:
            if not isinstance(item, dict):
                raise ConnectorValidationError("Invalid Ashby posting item: expected a JSON object.")

            # Public visibility check: isListed must be explicitly True (missing/false/null -> excluded)
            is_listed = item.get("isListed")
            if is_listed is not True:
                continue

            title = item.get("title")
            if not isinstance(title, str) or not title.strip():
                raise ConnectorValidationError("Invalid Ashby posting: missing or empty 'title' field.")

            job_url = item.get("jobUrl")
            if not isinstance(job_url, str) or not job_url.strip() or not (job_url.startswith("http://") or job_url.startswith("https://")):
                raise ConnectorValidationError(f"Invalid Ashby posting ('{title}'): missing or invalid 'jobUrl'.")

            apply_url = item.get("applyUrl")
            if apply_url is not None and not isinstance(apply_url, str):
                apply_url = None

            location_raw = item.get("location")
            if isinstance(location_raw, str):
                location_raw = location_raw.strip()
            else:
                location_raw = None

            description_html = item.get("descriptionHtml")
            description_text = item.get("descriptionPlain")

            # PublishedAt timestamp parsing (preserving timezone offset or defaulting naive ISO to UTC)
            published_at = None
            pub_raw = item.get("publishedAt")
            if isinstance(pub_raw, (int, float)):
                try:
                    ts = pub_raw / 1000.0 if pub_raw > 1e10 else pub_raw
                    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
                    published_at = dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
                except Exception:
                    pass
            elif isinstance(pub_raw, str) and pub_raw.strip():
                try:
                    dt = datetime.fromisoformat(pub_raw.replace("Z", "+00:00"))
                    if dt.tzinfo is None:
                        published_at = dt.replace(tzinfo=timezone.utc)
                    else:
                        published_at = dt
                except Exception:
                    pass

            emp_raw = item.get("employmentType")
            employment_type_raw = self.EMPLOYMENT_TYPE_MAP.get(emp_raw) if isinstance(emp_raw, str) else None

            work_raw = item.get("workplaceType")
            workplace_type_raw = self.WORKPLACE_TYPE_MAP.get(work_raw) if isinstance(work_raw, str) else None

            # Compensation extraction from item["compensation"]["summaryComponents"]
            salary_min = None
            salary_max = None
            salary_currency = None
            salary_period = None

            compensation = item.get("compensation")
            if isinstance(compensation, dict):
                components = compensation.get("summaryComponents")
                if isinstance(components, list):
                    salary_components = []
                    for comp in components:
                        if not isinstance(comp, dict):
                            continue
                        if comp.get("compensationType") == "Salary":
                            salary_components.append(comp)

                    if len(salary_components) > 0:
                        # Verify consistency of currencyCode and interval across all salary components
                        first_curr = salary_components[0].get("currencyCode")
                        first_interval = salary_components[0].get("interval")
                        
                        consistent = True
                        parsed_mins = []
                        parsed_maxs = []

                        for c in salary_components:
                            if c.get("currencyCode") != first_curr or c.get("interval") != first_interval:
                                consistent = False
                                break
                            try:
                                min_v = c.get("minValue")
                                max_v = c.get("maxValue")
                                
                                d_min = Decimal(str(min_v)) if min_v is not None else None
                                d_max = Decimal(str(max_v)) if max_v is not None else None

                                # Validate finiteness and non-negativity
                                if d_min is not None and (not d_min.is_finite() or d_min < 0):
                                    consistent = False
                                    break
                                if d_max is not None and (not d_max.is_finite() or d_max < 0):
                                    consistent = False
                                    break
                                if d_min is not None and d_max is not None and d_min > d_max:
                                    consistent = False
                                    break

                                if d_min is not None:
                                    parsed_mins.append(d_min)
                                if d_max is not None:
                                    parsed_maxs.append(d_max)
                            except (InvalidOperation, ValueError, TypeError):
                                consistent = False
                                break

                        if consistent and (parsed_mins or parsed_maxs):
                            if parsed_mins:
                                salary_min = min(parsed_mins)
                            if parsed_maxs:
                                salary_max = max(parsed_maxs)
                            
                            if isinstance(first_curr, str) and first_curr.strip():
                                salary_currency = first_curr.strip().upper()
                            
                            if isinstance(first_interval, str) and first_interval.strip():
                                salary_period = self.INTERVAL_MAP.get(first_interval.strip().upper())

            raw_postings.append(
                RawJobPosting(
                    external_job_id=None,
                    title=title.strip(),
                    source_url=job_url.strip(),
                    apply_url=apply_url.strip() if apply_url else None,
                    location_raw=location_raw,
                    description_html=description_html if isinstance(description_html, str) else None,
                    description_text=description_text if isinstance(description_text, str) else None,
                    published_at=published_at,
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

        return raw_postings