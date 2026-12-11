import { apiFetch } from "@/lib/api";
import {
  JobDetailResponse,
  JobIngestRequest,
  JobIngestResponse,
  JobListParams,
  PaginatedJobsResponse,
} from "@/types";

function buildJobsQueryString(params?: JobListParams): string {
  if (!params) return "";
  const searchParams = new URLSearchParams();

  if (params.page !== undefined) {
    searchParams.set("page", String(params.page));
  }
  if (params.page_size !== undefined) {
    searchParams.set("page_size", String(params.page_size));
  }
  if (params.entry_level_classification !== undefined) {
    searchParams.set(
      "entry_level_classification",
      params.entry_level_classification,
    );
  }
  if (params.ats_provider !== undefined) {
    searchParams.set("ats_provider", params.ats_provider);
  }

  const query = searchParams.toString();
  return query ? `?${query}` : "";
}

export async function ingestJob(
  payload: JobIngestRequest,
): Promise<JobIngestResponse> {
  return apiFetch<JobIngestResponse>("/jobs/manual", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export async function listJobs(
  params?: JobListParams,
): Promise<PaginatedJobsResponse> {
  const qs = buildJobsQueryString(params);
  return apiFetch<PaginatedJobsResponse>(`/jobs${qs}`);
}

export async function getJobDetail(jobId: string): Promise<JobDetailResponse> {
  return apiFetch<JobDetailResponse>(`/jobs/${encodeURIComponent(jobId)}`);
}
