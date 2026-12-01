"use client";
import { Briefcase } from "lucide-react";
import { EmptyState } from "@/components/ui/EmptyState";

export default function JobsPage() {
  return (
    <EmptyState
      icon={Briefcase}
      phaseBadge="Scheduled for Phase 2"
      title="Modular Job Discovery Engine"
      description="Greenhouse, Lever, Ashby, and permitted career page connectors will populate live, deduplicated fresher software engineering openings here once Phase 2 is built."
    />
  );
}
