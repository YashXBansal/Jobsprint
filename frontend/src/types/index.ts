export interface User {
  id: string;
  email: string;
  full_name: string;
  is_active: boolean;
  onboarding_completed: boolean;
}

export interface EducationItem {
  id?: string;
  institution: string;
  university?: string | null;
  degree: string;
  field_of_study?: string | null;
  cgpa?: number | null;
  cgpa_scale?: number | null;
  start_date?: string | null;
  end_date?: string | null;
  graduation_year?: number | null;
  location?: string | null;
  is_verified: boolean;
}

export interface SkillItem {
  name: string;
  category: string;
  proficiency?: string | null;
  is_verified: boolean;
}

export interface ProjectItem {
  id?: string;
  title: string;
  subtitle?: string | null;
  description?: string | null;
  tech_stack: string[];
  metrics: string[];
  bullets: string[];
  repo_url?: string | null;
  live_url?: string | null;
  is_verified: boolean;
  display_order: number;
}

export interface CertificationItem {
  id?: string;
  name: string;
  issuer?: string | null;
  credential_type: string;
  issue_date?: string | null;
  description?: string | null;
  credential_url?: string | null;
  is_verified: boolean;
}

export interface CandidateProfile {
  id: string;
  user_id: string;
  full_name: string;
  email: string;
  phone: string | null;
  location_city: string | null;
  location_country: string | null;
  headline: string | null;
  summary: string | null;
  github_url: string | null;
  linkedin_url: string | null;
  portfolio_url: string | null;
  leetcode_url: string | null;

  graduation_status: string | null;
  work_authorization_india: boolean | null;
  requires_sponsorship: boolean | null;
  willing_to_relocate: boolean | null;
  notice_period_days: number | null;
  earliest_joining_date: string | null;
  min_salary_lpa: number | null;
  preferred_salary_lpa: number | null;

  preferred_locations: string[];
  workplace_preferences: string[];
  target_roles: string[];
  employment_types: string[];
  approved_answers: Record<string, string>;
  verification_metadata: {
    last_resume_version?: number;
    parser_mode?: string;
    fields_needing_confirmation?: string[];
    profile_reviewed_by_candidate?: boolean;
  };

  educations: EducationItem[];
  skills: SkillItem[];
  projects: ProjectItem[];
  certifications: CertificationItem[];
  updated_at: string;
}

export interface ResumeVersion {
  id: string;
  version_number: number;
  original_filename: string;
  file_mime_type: string;
  file_sha256: string;
  parser_mode: string;
  created_at: string;
}

export interface Resume {
  id: string;
  title: string;
  track: string;
  is_master: boolean;
  active_version_number: number;
  created_at: string;
  updated_at: string;
  versions: ResumeVersion[];
}

export type AtsProvider = "greenhouse" | "lever" | "ashby";

export type EntryLevelClassification =
  | "likely_entry_level"
  | "not_entry_level"
  | "unknown"
  | "needs_review";

export interface JobIngestRequest {
  url: string;
  company_name?: string;
}

export interface JobSummary {
  id: string;
  title: string;
  normalized_title: string;
  company_name: string;
  description_html: string | null;
  description_text: string | null;
  location_raw: string | null;
  location_normalized: string | null;
  entry_level_classification: string;
  created_at: string;
  updated_at: string;
}

export interface JobSourcePostingSummary {
  id: string;
  job_id: string;
  source_id: string;
  external_job_id: string | null;
  requisition_id: string | null;
  source_url: string;
  apply_url: string | null;
  canonical_url: string;
  published_at: string | null;
  first_seen_at: string;
  last_seen_at: string;
  last_verified_at: string | null;
  closed_at: string | null;
  created_at: string;
  updated_at: string;
}

export interface JobSourceSummary {
  id: string;
  company_name: string;
  ats_provider: AtsProvider;
  board_identifier: string | null;
  api_region: string;
  careers_url: string | null;
  is_active: boolean;
  failure_count: number;
  created_at: string;
  updated_at: string;
}

export interface JobIngestResponse {
  created: boolean;
  job: JobSummary;
  posting: JobSourcePostingSummary;
  source: JobSourceSummary;
}

export interface JobListParams {
  page?: number;
  page_size?: number;
  entry_level_classification?: EntryLevelClassification;
  ats_provider?: AtsProvider;
}

export interface PaginatedJobsResponse {
  items: JobSummary[];
  total: number;
  page: number;
  page_size: number;
  has_next: boolean;
}

export interface JobPostingDetail {
  posting: JobSourcePostingSummary;
  source: JobSourceSummary;
}

export interface JobDetailResponse {
  job: JobSummary;
  postings: JobPostingDetail[];
}
