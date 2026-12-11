"use client";
import { useParams } from "next/navigation";
import { FileSearch } from "lucide-react";
import { EmptyState } from "@/components/ui/EmptyState";

export default function JobDetailPage() {
  const params = useParams<{ id: string }>();
  const jobId = typeof params?.id === "string" ? params.id : "";

  return (
    <EmptyState
      icon={FileSearch}
      phaseBadge="Scheduled for Phase 2 & 3"
      title={`Job Dossier (${jobId})`}
      description="Full job description breakdown, skill gap evidence, and eligibility checks will appear here for discovered roles."
    />
  );
}