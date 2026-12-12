"use client";

import React, { useEffect, useState } from "react";
import { apiFetch, API_BASE, getStoredToken } from "@/lib/api";
import { Resume } from "@/types";
import { ResumeUploadZone } from "@/components/profile/ResumeUploadZone";
import { FileText, Download, History } from "lucide-react";

export default function ResumeLabPage() {
  const [resumes, setResumes] = useState<Resume[]>([]);

  const loadResumes = () => {
    apiFetch<Resume[]>("/profile/resumes")
      .then(setResumes)
      .catch(console.error);
  };

  useEffect(() => {
    loadResumes();
  }, []);

  const handleDownload = async (versionId: string, filename: string) => {
    const token = getStoredToken();
    const res = await fetch(
      `${API_BASE}/profile/resumes/versions/${versionId}/download`,
      {
        headers: token ? { Authorization: `Bearer ${token}` } : {},
        credentials: "include",
      },
    );
    const blob = await res.blob();
    const url = window.URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    a.click();
    window.URL.revokeObjectURL(url);
  };

  return (
    <div className="space-y-5 sm:space-y-6 min-w-0 w-full max-w-full">
      <div className="min-w-0">
        <h1 className="text-lg sm:text-xl font-semibold text-slate-100 break-words">
          Resume Lab &amp; Version History
        </h1>
        <p className="text-xs text-slate-400 mt-1 leading-relaxed">
          Canonical Master Resume archive (Phase 1) &amp; 3-Track Tailoring
          Engine (Phase 4).
        </p>
      </div>

      <ResumeUploadZone onSuccess={() => loadResumes()} />

      {resumes.map((resume) => (
        <div
          key={resume.id}
          className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-4 min-w-0 w-full max-w-full"
        >
          {/* Mobile (< 768px): Row 1 = file icon + title, Row 2 = Active badge + version count.
              Tablet/Desktop (768px+): Compact horizontally aligned header row. */}
          <div className="flex flex-col md:flex-row md:items-center md:justify-between gap-2.5 md:gap-4 border-b border-borderSubtle pb-3.5 min-w-0">
            <div className="flex items-start md:items-center gap-2.5 min-w-0">
              <FileText className="w-4 h-4 text-ocean-400 shrink-0 mt-0.5 md:mt-0" />
              <h2 className="text-sm font-semibold text-slate-100 leading-snug break-words min-w-0">
                {resume.title}
              </h2>
            </div>

            <div className="flex flex-wrap items-center justify-between md:justify-end gap-2.5 shrink-0">
              <span className="inline-flex items-center text-[11px] font-medium px-2.5 py-0.5 rounded bg-ocean-500/10 text-ocean-400 border border-ocean-500/30 whitespace-nowrap">
                Active: v{resume.active_version_number}
              </span>
              <span className="inline-flex items-center gap-1.5 text-xs text-slate-400 whitespace-nowrap">
                <History className="w-3.5 h-3.5 shrink-0" />
                <span>{resume.versions.length} Version(s)</span>
              </span>
            </div>
          </div>

          <div className="space-y-2.5 sm:space-y-3 min-w-0">
            {resume.versions.map((ver) => (
              <div
                key={ver.id}
                className="p-4 sm:p-5 rounded-lg bg-elevated border border-borderSubtle flex flex-col sm:flex-row sm:items-center justify-between gap-3.5 sm:gap-4 min-w-0"
              >
                <div className="min-w-0 flex-1 space-y-1.5">
                  <div className="text-sm font-medium text-slate-100 leading-snug break-words [overflow-wrap:anywhere]">
                    Version {ver.version_number} — {ver.original_filename}
                  </div>
                  <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-[11px] text-slate-400 min-w-0">
                    <span>Parser: {ver.parser_mode}</span>
                    <span aria-hidden="true" className="text-slate-600">
                      •
                    </span>
                    <span className="font-mono">
                      SHA256: {ver.file_sha256.slice(0, 12)}...
                    </span>
                    <span aria-hidden="true" className="text-slate-600">
                      •
                    </span>
                    <span>{new Date(ver.created_at).toLocaleString()}</span>
                  </div>
                </div>
                <button
                  type="button"
                  onClick={() => handleDownload(ver.id, ver.original_filename)}
                  className="w-full sm:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-3.5 py-2 sm:py-1.5 rounded-lg bg-surface hover:bg-slate-800 border border-borderSubtle hover:border-ocean-500/40 text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 shrink-0"
                >
                  <Download className="w-3.5 h-3.5 shrink-0" />
                  <span>Download Original</span>
                </button>
              </div>
            ))}
          </div>
        </div>
      ))}
    </div>
  );
}
