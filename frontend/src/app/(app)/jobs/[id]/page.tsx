"use client";
import { FileSearch } from "lucide-react";
import { EmptyState } from "@/components/ui/EmptyState";

export default function JobDetailPage({ params }: { params: { id: string } }) {
  return (
    <EmptyState
      icon={FileSearch}
      phaseBadge="Scheduled for Phase 2 & 3"
      title={`Job Dossier (${params.id})`}
      description="Full job description breakdown, skill gap evidence, and eligibility checks will appear here for discovered roles."
    />
  );
}