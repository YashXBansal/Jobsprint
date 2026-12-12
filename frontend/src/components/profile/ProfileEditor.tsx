"use client";

import React, { useState } from "react";
import { CandidateProfile, ProjectItem, SkillItem } from "@/types";
import { apiFetch } from "@/lib/api";
import {
  Save,
  Plus,
  Trash2,
  CheckCircle2,
  AlertTriangle,
  Loader2,
} from "lucide-react";

interface Props {
  profile: CandidateProfile;
  onUpdated: (updated: CandidateProfile) => void;
  isOnboarding?: boolean;
}

export function ProfileEditor({
  profile,
  onUpdated,
  isOnboarding = false,
}: Props) {
  const [form, setForm] = useState<CandidateProfile>(profile);
  const [newSkill, setNewSkill] = useState("");
  const [newSkillCategory, setNewSkillCategory] = useState("Languages");
  const [saving, setSaving] = useState(false);
  const [statusMsg, setStatusMsg] = useState<string | null>(null);

  const handleSave = async (e: React.FormEvent) => {
    e.preventDefault();
    setSaving(true);
    setStatusMsg(null);
    try {
      const updated = await apiFetch<CandidateProfile>("/profile", {
        method: "PATCH",
        body: JSON.stringify({
          full_name: form.full_name,
          phone: form.phone,
          location_city: form.location_city,
          location_country: form.location_country,
          headline: form.headline,
          summary: form.summary,
          github_url: form.github_url,
          linkedin_url: form.linkedin_url,
          portfolio_url: form.portfolio_url,
          leetcode_url: form.leetcode_url,
          graduation_status: form.graduation_status,
          work_authorization_india: form.work_authorization_india,
          requires_sponsorship: form.requires_sponsorship,
          willing_to_relocate: form.willing_to_relocate,
          earliest_joining_date: form.earliest_joining_date,
          min_salary_lpa: form.min_salary_lpa,
          preferred_salary_lpa: form.preferred_salary_lpa,
          preferred_locations: form.preferred_locations,
          target_roles: form.target_roles,
          educations: form.educations,
          skills: form.skills,
          projects: form.projects,
          certifications: form.certifications,
          mark_onboarding_complete: isOnboarding ? true : undefined,
        }),
      });
      setForm(updated);
      onUpdated(updated);
      setStatusMsg("Verified candidate profile saved to PostgreSQL.");
    } catch (err: unknown) {
      setStatusMsg(
        err instanceof Error ? err.message : "Failed to save profile.",
      );
    } finally {
      setSaving(false);
    }
  };

  const addSkill = () => {
    const trimmed = newSkill.trim();
    if (!trimmed) return;
    if (form.skills.some((s) => s.name.toLowerCase() === trimmed.toLowerCase()))
      return;
    const next: SkillItem = {
      name: trimmed,
      category: newSkillCategory,
      is_verified: true,
    };
    setForm({ ...form, skills: [...form.skills, next] });
    setNewSkill("");
  };

  const removeSkill = (name: string) => {
    setForm({ ...form, skills: form.skills.filter((s) => s.name !== name) });
  };

  const addProject = () => {
    const nextProj: ProjectItem = {
      title: "New Project",
      subtitle: "",
      tech_stack: [],
      metrics: [],
      bullets: [""],
      is_verified: true,
      display_order: form.projects.length,
    };
    setForm({ ...form, projects: [...form.projects, nextProj] });
  };

  const unconfirmedCount = [
    form.graduation_status === null,
    form.work_authorization_india === null,
    form.requires_sponsorship === null,
    form.willing_to_relocate === null,
  ].filter(Boolean).length;

  return (
    <form
      onSubmit={handleSave}
      className="space-y-5 sm:space-y-6 min-w-0 w-full max-w-full"
    >
      {unconfirmedCount > 0 && (
        <div className="p-3.5 sm:p-4 rounded-xl bg-amber-950/30 border border-amber-700/50 flex items-start gap-3 text-xs text-amber-200 min-w-0">
          <AlertTriangle className="w-4 h-4 text-amber-400 shrink-0 mt-0.5" />
          <div className="min-w-0 flex-1 space-y-0.5">
            <span className="font-semibold block break-words">
              {unconfirmedCount} Eligibility Field(s) Require Explicit Candidate
              Confirmation
            </span>
            <span className="text-amber-300/80 block leading-relaxed">
              JobSprint never guesses graduation status, work authorization, or
              relocation eligibility from resume dates. Confirm them below.
            </span>
          </div>
        </div>
      )}

      {/* 1. Identity & Links */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-4 min-w-0 w-full max-w-full">
        <h3 className="text-sm font-semibold text-slate-100 border-b border-borderSubtle pb-3 break-words">
          1. Personal Identity &amp; Verified Links
        </h3>
        <div className="grid grid-cols-1 md:grid-cols-3 gap-3.5 sm:gap-4 min-w-0">
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              Full Name
            </label>
            <input
              type="text"
              value={form.full_name}
              onChange={(e) => setForm({ ...form, full_name: e.target.value })}
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
              required
            />
          </div>
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">Phone</label>
            <input
              type="text"
              value={form.phone || ""}
              onChange={(e) =>
                setForm({ ...form, phone: e.target.value || null })
              }
              placeholder="+91-XXXXXXXXXX"
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            />
          </div>
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              Current City
            </label>
            <input
              type="text"
              value={form.location_city || ""}
              onChange={(e) =>
                setForm({ ...form, location_city: e.target.value || null })
              }
              placeholder="Delhi"
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            />
          </div>
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              GitHub URL
            </label>
            <input
              type="url"
              value={form.github_url || ""}
              onChange={(e) =>
                setForm({ ...form, github_url: e.target.value || null })
              }
              placeholder="https://github.com/username"
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            />
          </div>
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              LinkedIn URL
            </label>
            <input
              type="url"
              value={form.linkedin_url || ""}
              onChange={(e) =>
                setForm({ ...form, linkedin_url: e.target.value || null })
              }
              placeholder="https://linkedin.com/in/username"
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            />
          </div>
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              Portfolio URL
            </label>
            <input
              type="url"
              value={form.portfolio_url || ""}
              onChange={(e) =>
                setForm({ ...form, portfolio_url: e.target.value || null })
              }
              placeholder="https://portfolio.dev"
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            />
          </div>
        </div>
      </section>

      {/* 2. Eligibility & Preferences */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-4 min-w-0 w-full max-w-full">
        <h3 className="text-sm font-semibold text-slate-100 border-b border-borderSubtle pb-3 break-words leading-snug">
          2. Eligibility, Authorization &amp; Compensation (Explicit
          Confirmation)
        </h3>
        <div className="grid grid-cols-1 md:grid-cols-3 gap-3.5 sm:gap-4 min-w-0">
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              Graduation Status
            </label>
            <select
              value={form.graduation_status ?? ""}
              onChange={(e) =>
                setForm({ ...form, graduation_status: e.target.value || null })
              }
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            >
              <option value="">Unconfirmed (Select status)</option>
              <option value="graduated">Graduated</option>
              <option value="final_year_student">Final Year Student</option>
              <option value="pre_final_year">Pre-Final Year</option>
            </select>
          </div>
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              Authorized to Work in India?
            </label>
            <select
              value={
                form.work_authorization_india === null
                  ? ""
                  : String(form.work_authorization_india)
              }
              onChange={(e) =>
                setForm({
                  ...form,
                  work_authorization_india:
                    e.target.value === "" ? null : e.target.value === "true",
                })
              }
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            >
              <option value="">Unconfirmed</option>
              <option value="true">Yes — Authorized</option>
              <option value="false">No</option>
            </select>
          </div>
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              Willing to Relocate?
            </label>
            <select
              value={
                form.willing_to_relocate === null
                  ? ""
                  : String(form.willing_to_relocate)
              }
              onChange={(e) =>
                setForm({
                  ...form,
                  willing_to_relocate:
                    e.target.value === "" ? null : e.target.value === "true",
                })
              }
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            >
              <option value="">Unconfirmed</option>
              <option value="true">Yes</option>
              <option value="false">No</option>
            </select>
          </div>
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              Earliest Joining Date
            </label>
            <input
              type="text"
              value={form.earliest_joining_date || ""}
              onChange={(e) =>
                setForm({
                  ...form,
                  earliest_joining_date: e.target.value || null,
                })
              }
              placeholder="Immediate / e.g. Dec 2026"
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            />
          </div>
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              Minimum Salary (LPA, Optional)
            </label>
            <input
              type="number"
              step="0.5"
              value={form.min_salary_lpa ?? ""}
              onChange={(e) =>
                setForm({
                  ...form,
                  min_salary_lpa: e.target.value
                    ? Number(e.target.value)
                    : null,
                })
              }
              placeholder="e.g. 8"
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            />
          </div>
          <div className="min-w-0">
            <label className="block text-xs text-slate-400 mb-1">
              Preferred Salary (LPA, Optional)
            </label>
            <input
              type="number"
              step="0.5"
              value={form.preferred_salary_lpa ?? ""}
              onChange={(e) =>
                setForm({
                  ...form,
                  preferred_salary_lpa: e.target.value
                    ? Number(e.target.value)
                    : null,
                })
              }
              placeholder="e.g. 14"
              className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
            />
          </div>
        </div>
      </section>

      {/* 3. Education */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-4 min-w-0 w-full max-w-full">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-borderSubtle pb-3">
          <h3 className="text-sm font-semibold text-slate-100">3. Education</h3>
          <button
            type="button"
            onClick={() =>
              setForm({
                ...form,
                educations: [
                  ...form.educations,
                  {
                    institution: "",
                    degree: "",
                    cgpa: null,
                    cgpa_scale: 10,
                    graduation_year: 2026,
                    is_verified: true,
                  },
                ],
              })
            }
            className="inline-flex items-center justify-center gap-1.5 min-h-[44px] min-w-[44px] md:min-h-[36px] md:min-w-0 px-3 md:px-2.5 py-2 md:py-1.5 rounded-lg text-xs font-medium text-ocean-400 hover:text-ocean-300 hover:bg-ocean-500/10 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 shrink-0"
          >
            <Plus className="w-3.5 h-3.5 shrink-0" />
            <span>Add Education</span>
          </button>
        </div>

        {form.educations.length === 0 && (
          <p className="text-xs text-slate-500">
            No education entries extracted yet. Upload a resume or click Add
            Education.
          </p>
        )}

        {form.educations.map((edu, idx) => (
          <div
            key={idx}
            className="grid grid-cols-1 md:grid-cols-4 gap-3 p-3.5 sm:p-4 rounded-lg bg-elevated border border-borderSubtle min-w-0"
          >
            <div className="md:col-span-2 min-w-0">
              <label className="block text-[11px] text-slate-400 mb-1">
                Institution / University
              </label>
              <input
                type="text"
                value={edu.institution}
                onChange={(e) => {
                  const copy = [...form.educations];
                  copy[idx] = { ...edu, institution: e.target.value };
                  setForm({ ...form, educations: copy });
                }}
                className="w-full min-w-0 rounded bg-surface border border-borderSubtle px-2.5 py-2 sm:py-1.5 text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
              />
            </div>
            <div className="min-w-0">
              <label className="block text-[11px] text-slate-400 mb-1">
                Degree
              </label>
              <input
                type="text"
                value={edu.degree}
                onChange={(e) => {
                  const copy = [...form.educations];
                  copy[idx] = { ...edu, degree: e.target.value };
                  setForm({ ...form, educations: copy });
                }}
                className="w-full min-w-0 rounded bg-surface border border-borderSubtle px-2.5 py-2 sm:py-1.5 text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
              />
            </div>
            <div className="grid grid-cols-2 gap-2 min-w-0">
              <div className="min-w-0">
                <label className="block text-[11px] text-slate-400 mb-1">
                  CGPA
                </label>
                <input
                  type="number"
                  step="0.01"
                  value={edu.cgpa ?? ""}
                  onChange={(e) => {
                    const copy = [...form.educations];
                    copy[idx] = {
                      ...edu,
                      cgpa: e.target.value ? Number(e.target.value) : null,
                    };
                    setForm({ ...form, educations: copy });
                  }}
                  className="w-full min-w-0 rounded bg-surface border border-borderSubtle px-2.5 py-2 sm:py-1.5 text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
                />
              </div>
              <div className="min-w-0">
                <label className="block text-[11px] text-slate-400 mb-1">
                  Grad Year
                </label>
                <input
                  type="number"
                  value={edu.graduation_year ?? ""}
                  onChange={(e) => {
                    const copy = [...form.educations];
                    copy[idx] = {
                      ...edu,
                      graduation_year: e.target.value
                        ? Number(e.target.value)
                        : null,
                    };
                    setForm({ ...form, educations: copy });
                  }}
                  className="w-full min-w-0 rounded bg-surface border border-borderSubtle px-2.5 py-2 sm:py-1.5 text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
                />
              </div>
            </div>
          </div>
        ))}
      </section>

      {/* 4. Skills */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-4 min-w-0 w-full max-w-full">
        <h3 className="text-sm font-semibold text-slate-100 border-b border-borderSubtle pb-3 break-words">
          4. Verified Technical Skills ({form.skills.length})
        </h3>
        <div className="flex flex-wrap gap-2 min-w-0">
          {form.skills.map((skill) => (
            <span
              key={skill.name}
              className="inline-flex items-center gap-1.5 md:gap-2 max-w-full min-w-0 pl-3 pr-1 py-0.5 md:px-3 md:py-1 rounded-full text-xs bg-elevated border border-borderSubtle text-slate-200"
            >
              <span className="break-words min-w-0">{skill.name}</span>
              <span className="text-[10px] text-slate-500 shrink-0">
                {skill.category}
              </span>
              <button
                type="button"
                aria-label={`Remove ${skill.name}`}
                onClick={() => removeSkill(skill.name)}
                className="inline-flex items-center justify-center min-w-[44px] min-h-[44px] md:min-w-[24px] md:min-h-[24px] -mr-0.5 md:-mr-1.5 rounded-full text-slate-400 hover:text-red-400 hover:bg-slate-800/80 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 shrink-0"
              >
                ×
              </button>
            </span>
          ))}
        </div>

        <div className="flex flex-col sm:flex-row gap-2.5 sm:gap-2 pt-2 min-w-0">
          <input
            type="text"
            value={newSkill}
            onChange={(e) => setNewSkill(e.target.value)}
            placeholder="Add skill (e.g. Apache Kafka)"
            aria-label="New skill name"
            className="w-full sm:flex-1 min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
          />
          <select
            value={newSkillCategory}
            onChange={(e) => setNewSkillCategory(e.target.value)}
            aria-label="Skill category"
            className="w-full sm:w-auto min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 sm:py-2 text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
          >
            <option value="Languages">Languages</option>
            <option value="Frontend">Frontend</option>
            <option value="Backend & Cloud">Backend &amp; Cloud</option>
            <option value="Databases">Databases</option>
            <option value="Concepts">Concepts</option>
          </select>
          <button
            type="button"
            onClick={addSkill}
            className="w-full sm:w-auto min-h-[44px] md:min-h-[40px] px-4 py-2 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle text-sm text-slate-200 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 shrink-0"
          >
            Add Skill
          </button>
        </div>
      </section>

      {/* 5. Projects */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-4 min-w-0 w-full max-w-full">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-borderSubtle pb-3">
          <h3 className="text-sm font-semibold text-slate-100 break-words">
            5. Engineering Projects &amp; Verified Metrics (
            {form.projects.length})
          </h3>
          <button
            type="button"
            onClick={addProject}
            className="inline-flex items-center justify-center gap-1.5 min-h-[44px] min-w-[44px] md:min-h-[36px] md:min-w-0 px-3 md:px-2.5 py-2 md:py-1.5 rounded-lg text-xs font-medium text-ocean-400 hover:text-ocean-300 hover:bg-ocean-500/10 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 shrink-0"
          >
            <Plus className="w-3.5 h-3.5 shrink-0" />
            <span>Add Project</span>
          </button>
        </div>

        {form.projects.map((proj, idx) => (
          <div
            key={idx}
            className="p-3.5 sm:p-4 rounded-lg bg-elevated border border-borderSubtle space-y-3 min-w-0"
          >
            <div className="flex items-center justify-between gap-2.5 sm:gap-3 min-w-0">
              <input
                type="text"
                value={proj.title}
                onChange={(e) => {
                  const copy = [...form.projects];
                  copy[idx] = { ...proj, title: e.target.value };
                  setForm({ ...form, projects: copy });
                }}
                placeholder="Project Title"
                aria-label="Project title"
                className="flex-1 min-w-0 w-full rounded bg-surface border border-borderSubtle px-3 py-2 sm:py-1.5 text-sm font-medium text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
              />
              <button
                type="button"
                aria-label={`Delete project ${proj.title || idx + 1}`}
                onClick={() =>
                  setForm({
                    ...form,
                    projects: form.projects.filter((_, i) => i !== idx),
                  })
                }
                className="inline-flex items-center justify-center min-h-[44px] min-w-[44px] md:min-h-[36px] md:min-w-[36px] rounded-lg text-slate-400 hover:text-red-400 hover:bg-red-950/30 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 shrink-0"
              >
                <Trash2 className="w-4 h-4" />
              </button>
            </div>
            <div className="min-w-0">
              <label className="block text-[11px] text-slate-400 mb-1">
                Key Bullet Points &amp; Metrics (One per line)
              </label>
              <textarea
                rows={3}
                value={proj.bullets.join("\n")}
                onChange={(e) => {
                  const copy = [...form.projects];
                  copy[idx] = { ...proj, bullets: e.target.value.split("\n") };
                  setForm({ ...form, projects: copy });
                }}
                className="w-full min-w-0 max-w-full rounded bg-surface border border-borderSubtle px-3 py-2 text-xs text-slate-200 leading-relaxed focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
              />
            </div>
          </div>
        ))}
      </section>

      {/* 6. Certifications & Programs */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-4 min-w-0 w-full max-w-full">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-borderSubtle pb-3">
          <h3 className="text-sm font-semibold text-slate-100 break-words">
            6. Certifications &amp; Programs ({form.certifications.length})
          </h3>
          <button
            type="button"
            onClick={() =>
              setForm({
                ...form,
                certifications: [
                  ...form.certifications,
                  {
                    name: "New Certification",
                    issuer: "",
                    credential_type: "certification",
                    issue_date: "",
                    description: "",
                    is_verified: false,
                  },
                ],
              })
            }
            className="inline-flex items-center justify-center gap-1.5 min-h-[44px] min-w-[44px] md:min-h-[36px] md:min-w-0 px-3 md:px-2.5 py-2 md:py-1.5 rounded-lg text-xs font-medium text-ocean-400 hover:text-ocean-300 hover:bg-ocean-500/10 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 shrink-0"
          >
            <Plus className="w-3.5 h-3.5 shrink-0" />
            <span>Add Certification</span>
          </button>
        </div>

        {form.certifications.map((cert, idx) => (
          <div
            key={idx}
            className="p-3.5 sm:p-4 rounded-lg bg-elevated border border-borderSubtle space-y-3 min-w-0"
          >
            <div className="flex flex-col md:flex-row md:items-center gap-3 min-w-0">
              {/* 1. Credential Name — full width on mobile, flexible on md+ */}
              <div className="w-full min-w-0 md:flex-1">
                <label className="block text-[11px] text-slate-400 mb-1 md:sr-only">
                  Credential Name
                </label>
                <input
                  type="text"
                  value={cert.name}
                  onChange={(e) => {
                    const copy = [...form.certifications];
                    copy[idx] = { ...cert, name: e.target.value };
                    setForm({ ...form, certifications: copy });
                  }}
                  placeholder="Credential Name"
                  aria-label="Credential Name"
                  className="w-full min-w-0 rounded bg-surface border border-borderSubtle px-3 py-2 sm:py-1.5 text-sm font-medium text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
                />
              </div>

              {/* 2. Issuer — full width on mobile, compact column on md+ */}
              <div className="w-full min-w-0 md:w-44 lg:w-56 md:shrink-0">
                <label className="block text-[11px] text-slate-400 mb-1 md:sr-only">
                  Issuer
                </label>
                <input
                  type="text"
                  value={cert.issuer || ""}
                  onChange={(e) => {
                    const copy = [...form.certifications];
                    copy[idx] = { ...cert, issuer: e.target.value || null };
                    setForm({ ...form, certifications: copy });
                  }}
                  placeholder="Issuer"
                  aria-label="Issuer"
                  className="w-full min-w-0 rounded bg-surface border border-borderSubtle px-3 py-2 sm:py-1.5 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
                />
              </div>

              {/* 3. Separate action row on mobile containing Verified and Delete */}
              <div className="flex items-center justify-between gap-3 pt-0.5 md:pt-0 md:justify-end md:shrink-0">
                <label className="inline-flex items-center gap-2 min-h-[44px] md:min-h-[36px] px-3 md:px-1.5 py-1.5 rounded-lg bg-surface/60 md:bg-transparent border border-borderSubtle md:border-transparent text-xs text-slate-300 cursor-pointer select-none shrink-0">
                  <input
                    type="checkbox"
                    checked={cert.is_verified}
                    onChange={(e) => {
                      const copy = [...form.certifications];
                      copy[idx] = { ...cert, is_verified: e.target.checked };
                      setForm({ ...form, certifications: copy });
                    }}
                    className="h-4 w-4 rounded border-borderSubtle bg-surface text-ocean-600 focus:ring-2 focus:ring-ocean-400"
                  />
                  <span>Verified</span>
                </label>

                <button
                  type="button"
                  aria-label={`Delete certification ${cert.name || idx + 1}`}
                  onClick={() =>
                    setForm({
                      ...form,
                      certifications: form.certifications.filter(
                        (_, i) => i !== idx,
                      ),
                    })
                  }
                  className="inline-flex items-center justify-center gap-1.5 min-h-[44px] min-w-[44px] md:min-h-[36px] md:min-w-[36px] px-3 md:px-2 py-1.5 rounded-lg bg-surface/60 md:bg-transparent border border-borderSubtle md:border-transparent text-xs text-slate-400 hover:text-red-400 hover:bg-red-950/30 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 shrink-0"
                >
                  <Trash2 className="w-4 h-4 shrink-0" />
                  <span className="md:sr-only">Delete</span>
                </button>
              </div>
            </div>

            {/* 4. Issue date and description fields stacked on narrow screens */}
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3 min-w-0">
              <input
                type="text"
                value={cert.issue_date || ""}
                onChange={(e) => {
                  const copy = [...form.certifications];
                  copy[idx] = { ...cert, issue_date: e.target.value || null };
                  setForm({ ...form, certifications: copy });
                }}
                placeholder="Issue Date (e.g. July 2025 or None)"
                aria-label="Issue Date"
                className="w-full min-w-0 rounded bg-surface border border-borderSubtle px-3 py-2 sm:py-1.5 text-xs text-slate-200 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
              />
              <input
                type="text"
                value={cert.description || ""}
                onChange={(e) => {
                  const copy = [...form.certifications];
                  copy[idx] = { ...cert, description: e.target.value || null };
                  setForm({ ...form, certifications: copy });
                }}
                placeholder="Description / Explanatory bullets"
                aria-label="Certification Description"
                className="w-full min-w-0 rounded bg-surface border border-borderSubtle px-3 py-2 sm:py-1.5 text-xs text-slate-200 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
              />
            </div>
          </div>
        ))}
      </section>

      {/* 7. Save Area */}
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-3 pt-1 min-w-0">
        <div className="min-w-0">
          {statusMsg && (
            <span
              role="status"
              aria-live="polite"
              className="text-xs text-emerald-400 inline-flex items-start sm:items-center gap-1.5 break-words"
            >
              <CheckCircle2 className="w-4 h-4 shrink-0 mt-0.5 sm:mt-0" />
              <span>{statusMsg}</span>
            </span>
          )}
        </div>
        <button
          type="submit"
          disabled={saving}
          className="w-full sm:w-auto min-h-[44px] inline-flex items-center justify-center gap-2 px-5 py-2.5 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-white text-sm font-medium transition-colors motion-reduce:transition-none disabled:opacity-60 disabled:cursor-not-allowed focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 shrink-0"
        >
          {saving ? (
            <Loader2 className="w-4 h-4 animate-spin motion-reduce:animate-none shrink-0" />
          ) : (
            <Save className="w-4 h-4 shrink-0" />
          )}
          <span>
            {isOnboarding
              ? "Confirm Profile & Enter Workspace"
              : "Save & Verify Profile"}
          </span>
        </button>
      </div>
    </form>
  );
}
