from typing import List, Optional, Any
from urllib.parse import quote
from app.services.connectors.base import BaseConnector, RawJobPosting, ConnectorSourceConfig, ConnectorValidationError


class GreenhouseConnector(BaseConnector):
    """
    Connector for public Greenhouse Job Board APIs:
    GET https://boards-api.greenhouse.io/v1/boards/{board_token}/jobs?content=true
    """

    BASE_URL = "https://boards-api.greenhouse.io/v1/boards"

    def fetch_postings(self, config: ConnectorSourceConfig) -> List[RawJobPosting]:
        if not config or config.ats_provider.lower() != "greenhouse":
            raise ConnectorValidationError(f"Invalid ATS provider '{config.ats_provider if config else None}'; expected 'greenhouse'.")

        if not config.board_identifier or not config.board_identifier.strip():
            raise ConnectorValidationError("Greenhouse board identifier cannot be empty.")

        safe_board_id = quote(config.board_identifier.strip(), safe="")
        url = f"{self.BASE_URL}/{safe_board_id}/jobs"
        data = self._request(url, params={"content": "true"})

        # Greenhouse public API response root validation
        if not isinstance(data, dict):
            raise ConnectorValidationError("Invalid Greenhouse response structure: root must be a JSON object.")

        if "jobs" not in data:
            raise ConnectorValidationError("Invalid Greenhouse response structure: missing 'jobs' key.")

        jobs_list = data["jobs"]
        if not isinstance(jobs_list, list):
            raise ConnectorValidationError("Invalid Greenhouse response structure: 'jobs' must be an array.")

        raw_postings: List[RawJobPosting] = []

        for item in jobs_list:
            if not isinstance(item, dict):
                raise ConnectorValidationError("Invalid Greenhouse posting item: expected a JSON object.")

            job_id = item.get("id")
            if job_id is None:
                raise ConnectorValidationError("Invalid Greenhouse posting: missing required 'id' field.")

            external_job_id = str(job_id)

            title = item.get("title")
            if not isinstance(title, str) or not title.strip():
                raise ConnectorValidationError(f"Invalid Greenhouse posting (id: {external_job_id}): missing or empty 'title' field.")

            source_url = item.get("absolute_url")
            if not isinstance(source_url, str) or not source_url.strip() or not (source_url.startswith("http://") or source_url.startswith("https://")):
                raise ConnectorValidationError(f"Invalid Greenhouse posting (id: {external_job_id}): missing or invalid 'absolute_url'.")

            location_obj = item.get("location")
            location_raw = None
            if isinstance(location_obj, dict):
                loc_name = location_obj.get("name")
                if isinstance(loc_name, str):
                    location_raw = loc_name.strip()

            description_html = item.get("content")
            if description_html is not None and not isinstance(description_html, str):
                description_html = str(description_html)

            requisition_id = item.get("requisition_id")
            
            # Greenhouse prospect check: internal_job_id = null indicates a talent community / prospect form
            internal_job_id = item.get("internal_job_id")
            is_prospect = (internal_job_id is None)

            raw_postings.append(
                RawJobPosting(
                    external_job_id=external_job_id,
                    title=title.strip(),
                    source_url=source_url.strip(),
                    apply_url=None,  # Honest application URL: public job page is source_url unless distinct apply link is provided
                    location_raw=location_raw,
                    description_html=description_html,
                    description_text=None,
                    published_at=None,
                    employment_type_raw=None,
                    workplace_type_raw=None,
                    requisition_id=str(requisition_id) if requisition_id is not None else None,
                    is_prospect=is_prospect,
                    raw_payload=item
                )
            )

        return raw_postings