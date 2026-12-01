"use client";
import { ClipboardCheck } from "lucide-react";
import { EmptyState } from "@/components/ui/EmptyState";

export default function ApplicationDetailPage({ params }: { params: { id: string } }) {
  return (
    <EmptyState
      icon={ClipboardCheck}
      phaseBadge="Scheduled for Phase 5 & 6"
      title={`Application Package (${params.id})`}
      description="Form field mapping, tailored resume diff, approved answers, and submission confirmation receipts will render here."
    />
  );
}