"use client";
import { Kanban } from "lucide-react";
import { EmptyState } from "@/components/ui/EmptyState";

export default function TrackerPage() {
  return (
    <EmptyState
      icon={Kanban}
      phaseBadge="Scheduled for Phase 6"
      title="Recruitment Pipeline Tracker"
      description="Kanban and table views across all 13 recruitment lifecycle states will track confirmed applications here."
    />
  );
}