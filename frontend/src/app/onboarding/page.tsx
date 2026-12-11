"use client";

import React, { useEffect, useState } from "react";
import { useRouter } from "next/navigation";
import { apiFetch } from "@/lib/api";
import { useAuth } from "@/lib/auth-context";
import { CandidateProfile } from "@/types";
import { ResumeUploadZone } from "@/components/profile/ResumeUploadZone";
import { ProfileEditor } from "@/components/profile/ProfileEditor";

export default function OnboardingPage() {
  const [profile, setProfile] = useState<CandidateProfile | null>(null);
  const [editorRevision, setEditorRevision] = useState(0);
  const { refreshUser } = useAuth();
  const router = useRouter();

  useEffect(() => {
    apiFetch<CandidateProfile>("/profile")
      .then(setProfile)
      .catch(console.error);
  }, []);

  const handleComplete = async (updated: CandidateProfile) => {
    setProfile(updated);
    await refreshUser();
    router.push("/dashboard");
  };

  return (
    <div className="min-h-screen bg-obsidian py-10 px-4">
      <div className="max-w-4xl mx-auto space-y-6">
        <div>
          <span className="text-xs font-medium uppercase tracking-wider text-ocean-400">
            Step 1 of 1 — Candidate Truth Setup
          </span>
          <h1 className="text-2xl font-semibold text-slate-100 mt-1">
            Upload &amp; Verify Your Master Resume
          </h1>
          <p className="text-sm text-slate-400 mt-1">
            Upload your authoritative resume PDF/DOCX. Review all extracted
            fields and explicitly confirm your eligibility before JobSprint
            evaluates roles.
          </p>
        </div>

        <ResumeUploadZone
          onSuccess={(_, updatedProfile) => {
            setProfile(updatedProfile);
            setEditorRevision((prev) => prev + 1);
          }}
        />

        {profile && (
          <ProfileEditor
            key={`${profile.id}-${editorRevision}`}
            profile={profile}
            onUpdated={handleComplete}
            isOnboarding
          />
        )}
      </div>
    </div>
  );
}
