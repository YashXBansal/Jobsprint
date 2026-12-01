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
