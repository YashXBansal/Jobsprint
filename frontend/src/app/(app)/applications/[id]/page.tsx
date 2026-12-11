"use client";
import { useParams } from "next/navigation";
import { ClipboardCheck } from "lucide-react";
import { EmptyState } from "@/components/ui/EmptyState";

export default function ApplicationDetailPage() {
  const params = useParams<{ id: string }>();
  const applicationId = typeof params?.id === "string" ? params.id : "";

  return (
    <EmptyState
      icon={ClipboardCheck}
      phaseBadge="Scheduled for Phase 5 & 6"
      title={`Application Package (${applicationId})`}
      description="Form field mapping, tailored resume diff, approved answers, and submission confirmation receipts will render here."
    />
  );
}