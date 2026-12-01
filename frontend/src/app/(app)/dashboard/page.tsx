"use client";

import React, { useEffect, useState } from "react";
import Link from "next/link";
import { apiFetch } from "@/lib/api";
import { CandidateProfile, Resume } from "@/types";
import {
  CheckCircle2,
  AlertCircle,
  FileText,
  ArrowRight,
  ShieldAlert,
} from "lucide-react";

export default function DashboardPage() {
  const [profile, setProfile] = useState<CandidateProfile | null>(null);
  const [resumes, setResumes] = useState<Resume[]>([]);

  useEffect(() => {
    apiFetch<CandidateProfile>("/profile")
      .then(setProfile)
      .catch(console.error);
    apiFetch<Resume[]>("/profile/resumes")
      .then(setResumes)
      .catch(console.error);
  }, []);

  const masterResume = resumes.find((r) => r.is_master);

  return (
    <div className="space-y-6">
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-4">
        <div>
          <h1 className="text-xl font-semibold text-slate-100">
            Command Center
          </h1>
          <p className="text-xs text-slate-400 mt-0.5">
            Real-time database status • Zero synthetic metrics
          </p>
        </div>
        <Link
          href="/profile"
          className="inline-flex items-center gap-2 px-4 py-2 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-white text-xs font-medium"
        >
          <span>Review Verified Profile</span>
          <ArrowRight className="w-3.5 h-3.5" />
        </Link>
      </div>

      {/* Real Database Stat Cards */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        <div className="rounded-xl border border-borderSubtle bg-surface p-5">
          <div className="text-xs text-slate-400">Master Resume Version</div>
          <div className="text-2xl font-semibold text-slate-100 mt-1">
            {masterResume ? `v${masterResume.active_version_number}` : "None"}
          </div>
          <div className="text-[11px] text-slate-500 mt-1">
            {masterResume
              ? `${masterResume.versions.length} archived version(s)`
              : "Upload PDF/DOCX in Resume Lab"}
          </div>
        </div>

        <div className="rounded-xl border border-borderSubtle bg-surface p-5">
          <div className="text-xs text-slate-400">Verified Skills Indexed</div>
          <div className="text-2xl font-semibold text-slate-100 mt-1">
            {profile?.skills.length ?? 0}
          </div>
          <div className="text-[11px] text-slate-500 mt-1">
            Used for deterministic matching
          </div>
        </div>

        <div className="rounded-xl border border-borderSubtle bg-surface p-5">
          <div className="text-xs text-slate-400">Projects &amp; Evidence</div>
          <div className="text-2xl font-semibold text-slate-100 mt-1">
            {profile?.projects.length ?? 0}
          </div>
          <div className="text-[11px] text-slate-500 mt-1">
            Strict metric preservation
          </div>
        </div>

        <div className="rounded-xl border border-borderSubtle bg-surface p-5">
          <div className="text-xs text-slate-400">Live Jobs Discovered</div>
          <div className="text-2xl font-semibold text-slate-100 mt-1">0</div>
          <div className="text-[11px] text-ocean-400 mt-1">
            Ready for Phase 2 Connectors
          </div>
        </div>
      </div>

      {/* Candidate Truth & Readiness Audit */}
      <div className="rounded-xl border border-borderSubtle bg-surface p-6 space-y-4">
        <h2 className="text-sm font-semibold text-slate-100">
          Candidate Truth &amp; Eligibility Readiness
        </h2>
        <div className="grid grid-cols-1 md:grid-cols-2 gap-3 text-xs">
          <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle flex items-center justify-between">
            <span className="text-slate-300 flex items-center gap-2">
              <FileText className="w-4 h-4 text-ocean-400" /> Canonical Master
              Resume
            </span>
            {masterResume ? (
              <span className="text-emerald-400 flex items-center gap-1">
                <CheckCircle2 className="w-3.5 h-3.5" /> Uploaded
              </span>
            ) : (
              <Link
                href="/resume-lab"
                className="text-amber-400 flex items-center gap-1 underline"
              >
                <AlertCircle className="w-3.5 h-3.5" /> Upload Required
              </Link>
            )}
          </div>

          <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle flex items-center justify-between">
            <span className="text-slate-300 flex items-center gap-2">
              <ShieldAlert className="w-4 h-4 text-ocean-400" /> Work
              Authorization (India)
            </span>
            {profile?.work_authorization_india !== null &&
            profile?.work_authorization_india !== undefined ? (
              <span className="text-emerald-400">
                {profile.work_authorization_india
                  ? "Confirmed: Yes"
                  : "Confirmed: No"}
              </span>
            ) : (
              <Link href="/profile" className="text-amber-400 underline">
                Unconfirmed
              </Link>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
