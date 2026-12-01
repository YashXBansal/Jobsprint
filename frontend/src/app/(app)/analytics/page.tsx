"use client";
import { BarChart3 } from "lucide-react";
import { EmptyState } from "@/components/ui/EmptyState";

export default function AnalyticsPage() {
  return (
    <EmptyState
      icon={BarChart3}
      phaseBadge="Scheduled for Phase 6"
      title="Conversion & Funnel Analytics"
      description="Real database conversion metrics across sources, role tiers, and match score bands will populate once applications are tracked."
    />
  );
}
