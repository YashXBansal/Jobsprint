"use client";
import { CheckSquare } from "lucide-react";
import { EmptyState } from "@/components/ui/EmptyState";

export default function ApprovalQueuePage() {
  return (
    <EmptyState
      icon={CheckSquare}
      phaseBadge="Scheduled for Phase 5"
      title="Human-in-the-Loop Approval Queue"
      description="Prepared Playwright application packages will pause here for your explicit review and submission authorization."
    />
  );
}