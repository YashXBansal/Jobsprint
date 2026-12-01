"use client";

import React, { useState } from "react";
import { UploadCloud, FileText, Loader2, CheckCircle2, AlertCircle } from "lucide-react";
import { apiFetch } from "@/lib/api";
import { CandidateProfile, Resume } from "@/types";

interface Props {
  onSuccess: (resume: Resume, profile: CandidateProfile) => void;
}

export function ResumeUploadZone({ onSuccess }: Props) {
  const [uploading, setUploading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [successMsg, setSuccessMsg] = useState<string | null>(null);

  const handleFileChange = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (!file) return;

    setUploading(true);
    setError(null);
    setSuccessMsg(null);

    try {
      const formData = new FormData();
      formData.append("file", file);
      formData.append("replace_profile_sections", "true");

      const result = await apiFetch<{ resume: Resume; profile: CandidateProfile }>("/profile/resume", {
        method: "POST",
        body: formData,
      });

      setSuccessMsg(`Parsed "${file.name}" (Master Resume v${result.resume.active_version_number})`);
      onSuccess(result.resume, result.profile);
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : "Resume upload failed.");
    } finally {
      setUploading(false);
      e.target.value = "";
    }
  };

  return (
    <div className="rounded-xl border border-dashed border-slate-700 bg-surface p-6">
      <div className="flex flex-col sm:flex-row items-center justify-between gap-4">
        <div className="flex items-start gap-4">
          <div className="p-3 rounded-lg bg-ocean-500/10 border border-ocean-500/30 text-ocean-400">
            <FileText className="w-6 h-6" />
          </div>
          <div>
            <h3 className="text-sm font-semibold text-slate-100">Upload Master Resume (PDF or DOCX)</h3>
            <p className="text-xs text-slate-400 mt-1 max-w-lg">
              Extracts education, CGPA, projects, metrics, skills, and certifications into structured JSON while preserving original file version history.
            </p>
          </div>
        </div>

        <label className="cursor-pointer inline-flex items-center gap-2 px-4 py-2.5 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-white text-sm font-medium transition-colors shrink-0">
          {uploading ? <Loader2 className="w-4 h-4 animate-spin" /> : <UploadCloud className="w-4 h-4" />}
          <span>{uploading ? "Extracting..." : "Select File"}</span>
          <input
            type="file"
            accept=".pdf,.docx,application/pdf,application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            className="hidden"
            onChange={handleFileChange}
            disabled={uploading}
          />
        </label>
      </div>

      {error && (
        <div className="mt-4 p-3 rounded-lg bg-red-950/50 border border-red-800/60 text-red-300 text-xs flex items-center gap-2">
          <AlertCircle className="w-4 h-4 shrink-0" />
          <span>{error}</span>
        </div>
      )}

      {successMsg && (
        <div className="mt-4 p-3 rounded-lg bg-emerald-950/40 border border-emerald-800/60 text-emerald-300 text-xs flex items-center gap-2">
          <CheckCircle2 className="w-4 h-4 shrink-0" />
          <span>{successMsg}</span>
        </div>
      )}
    </div>
  );
}