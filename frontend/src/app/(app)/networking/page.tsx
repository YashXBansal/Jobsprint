"use client";
import { Users } from "lucide-react";
import { EmptyState } from "@/components/ui/EmptyState";

export default function NetworkingPage() {
  return (
    <EmptyState
      icon={Users}
      phaseBadge="Scheduled for Phase 6"
      title="Referral & Recruiter Outreach Log"
      description="Track outreach contacts and follow-up dates linked to target companies."
    />
  );
}