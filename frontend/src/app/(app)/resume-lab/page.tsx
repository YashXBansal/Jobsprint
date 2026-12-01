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
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-slate-100">
          Resume Lab &amp; Version History
        </h1>
        <p className="text-xs text-slate-400 mt-0.5">
          Canonical Master Resume archive (Phase 1) &amp; 3-Track Tailoring
          Engine (Phase 4).
        </p>
      </div>

      <ResumeUploadZone onSuccess={() => loadResumes()} />

      {resumes.map((resume) => (
        <div
          key={resume.id}
          className="rounded-xl border border-borderSubtle bg-surface p-6 space-y-4"
        >
          <div className="flex items-center justify-between border-b border-borderSubtle pb-3">
            <div className="flex items-center gap-2.5">
              <FileText className="w-4 h-4 text-ocean-400" />
              <h2 className="text-sm font-semibold text-slate-100">
                {resume.title}
              </h2>
              <span className="text-[11px] px-2 py-0.5 rounded bg-ocean-500/10 text-ocean-400 border border-ocean-500/30">
                Active: v{resume.active_version_number}
              </span>
            </div>
            <span className="text-xs text-slate-400 flex items-center gap-1">
              <History className="w-3.5 h-3.5" /> {resume.versions.length}{" "}
              Version(s)
            </span>
          </div>

          <div className="space-y-2">
            {resume.versions.map((ver) => (
              <div
                key={ver.id}
                className="p-3.5 rounded-lg bg-elevated border border-borderSubtle flex flex-col sm:flex-row sm:items-center justify-between gap-3"
              >
                <div>
                  <div className="text-sm font-medium text-slate-100">
                    Version {ver.version_number} — {ver.original_filename}
                  </div>
                  <div className="text-[11px] text-slate-400 mt-0.5">
                    Parser: {ver.parser_mode} • SHA256:{" "}
                    {ver.file_sha256.slice(0, 12)}... •{" "}
                    {new Date(ver.created_at).toLocaleString()}
                  </div>
                </div>
                <button
                  onClick={() => handleDownload(ver.id, ver.original_filename)}
                  className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-surface hover:bg-slate-800 border border-borderSubtle text-xs text-slate-200"
                >
                  <Download className="w-3.5 h-3.5" />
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
