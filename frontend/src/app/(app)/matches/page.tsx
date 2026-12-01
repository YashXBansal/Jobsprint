"use client";
import { Sparkles } from "lucide-react";
import { EmptyState } from "@/components/ui/EmptyState";

export default function MatchesPage() {
  return (
    <EmptyState
      icon={Sparkles}
      phaseBadge="Scheduled for Phase 3"
      title="Deterministic AI Suitability Ranking"
      description="Priority A (85-100) and Priority B (70-84) matches calculated against your verified Phase 1 profile will appear here."
    />
  );
}
