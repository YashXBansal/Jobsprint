"use client";

import React, { useEffect, useState } from "react";
import { apiFetch } from "@/lib/api";
import { CandidateProfile } from "@/types";
import { ResumeUploadZone } from "@/components/profile/ResumeUploadZone";
import { ProfileEditor } from "@/components/profile/ProfileEditor";

export default function ProfilePage() {
  const [profile, setProfile] = useState<CandidateProfile | null>(null);
  const [editorRevision, setEditorRevision] = useState(0);

  useEffect(() => {
    apiFetch<CandidateProfile>("/profile")
      .then(setProfile)
      .catch(console.error);
  }, []);

  if (!profile) {
    return (
      <div className="text-sm text-slate-400">
        Loading verified candidate profile...
      </div>
    );
  }

  return (
    <div className="space-y-5 sm:space-y-6 min-w-0 w-full max-w-full">
      <div className="min-w-0">
        <h1 className="text-lg sm:text-xl font-semibold text-slate-100 break-words">
          Candidate Profile — Source of Truth
        </h1>
        <p className="text-xs text-slate-400 mt-1 leading-relaxed">
          All AI matching, tailored resumes, and application answers draw
          strictly from these verified records.
        </p>
      </div>

      <ResumeUploadZone
        onSuccess={(_, updatedProfile) => {
          setProfile(updatedProfile);
          setEditorRevision((prev) => prev + 1);
        }}
      />
      <ProfileEditor
        key={`${profile.id}-${editorRevision}`}
        profile={profile}
        onUpdated={setProfile}
      />
    </div>
  );
}
