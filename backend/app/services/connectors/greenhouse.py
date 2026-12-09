from typing import List, Dict, Any
from urllib.parse import quote
from app.services.connectors.base import (
    BaseConnector,
    RawJobPosting,
    ConnectorSourceConfig,
    ConnectorValidationError,
)


class GreenhouseConnector(BaseConnector):
    """
    Connector for public Greenhouse Job Board APIs:
    GET https://boards-api.greenhouse.io/v1/boards/{board_token}/jobs?content=true
    """

    BASE_URL = "https://boards-api.greenhouse.io/v1/boards"

    def _validate_board_config(self, config: ConnectorSourceConfig) -> str:
        if not config or not config.ats_provider or config.ats_provider.lower() != "greenhouse":
            raise ConnectorValidationError(
                f"Invalid ATS provider '{config.ats_provider if config else None}'; expected 'greenhouse'."
            )

        if not config.board_identifier or not config.board_identifier.strip():
            raise ConnectorValidationError("Greenhouse board identifier cannot be empty.")

        return quote(config.board_identifier.strip(), safe="")

    def _parse_job_item(self, item: Any) -> RawJobPosting:
        if not isinstance(item, dict):
            raise ConnectorValidationError("Invalid Greenhouse posting item: expected a JSON object.")

        job_id = item.get("id")
        if job_id is None:
            raise ConnectorValidationError("Invalid Greenhouse posting: missing required 'id' field.")

        external_job_id = str(job_id)

        title = item.get("title")
        if not isinstance(title, str) or not title.strip():
            raise ConnectorValidationError(
                f"Invalid Greenhouse posting (id: {external_job_id}): missing or empty 'title' field."
            )

        source_url = item.get("absolute_url")
        if (
            not isinstance(source_url, str)
            or not source_url.strip()
            or not (source_url.startswith("http://") or source_url.startswith("https://"))
        ):
            raise ConnectorValidationError(
                f"Invalid Greenhouse posting (id: {external_job_id}): missing or invalid 'absolute_url'."
            )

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
        is_prospect = internal_job_id is None

        return RawJobPosting(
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
            raw_payload=item,
        )

    def fetch_postings(self, config: ConnectorSourceConfig) -> List[RawJobPosting]:
        safe_board_id = self._validate_board_config(config)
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

        return [self._parse_job_item(item) for item in jobs_list]

    def fetch_posting(self, config: ConnectorSourceConfig, job_id: str) -> RawJobPosting:
        safe_board_id = self._validate_board_config(config)
        if not isinstance(job_id, str) or not job_id.strip():
            raise ConnectorValidationError("Greenhouse job ID cannot be empty.")

        expected_job_id = job_id.strip()
        safe_job_id = quote(expected_job_id, safe="")
        url = f"{self.BASE_URL}/{safe_board_id}/jobs/{safe_job_id}"
        data = self._request(url, follow_redirects=False)
        posting = self._parse_job_item(data)

        if posting.external_job_id != expected_job_id:
            raise ConnectorValidationError(
                f"Greenhouse posting ID mismatch: requested '{expected_job_id}', got '{posting.external_job_id}'."
            )

        return posting

    def fetch_board_metadata(self, config: ConnectorSourceConfig) -> Dict[str, Any]:
        safe_board_id = self._validate_board_config(config)
        url = f"{self.BASE_URL}/{safe_board_id}"
        data = self._request(url, follow_redirects=False)

        if not isinstance(data, dict):
            raise ConnectorValidationError(
                "Invalid Greenhouse board metadata response structure: root must be a JSON object."
            )

        name = data.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ConnectorValidationError(
                "Invalid Greenhouse board metadata: missing or empty 'name' field."
            )

        return {
            "name": name.strip(),
            "raw_payload": data,
        }