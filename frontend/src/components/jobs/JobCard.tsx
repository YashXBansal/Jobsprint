import React from "react";
import Link from "next/link";
import {
  AlertCircle,
  ArrowUpRight,
  Building2,
  CheckCircle2,
  HelpCircle,
  MapPin,
  MinusCircle,
} from "lucide-react";
import { JobSummary } from "@/types";

export function formatClassificationLabel(value: string): string {
  switch (value) {
    case "likely_entry_level":
      return "Likely Entry Level";
    case "not_entry_level":
      return "Not Entry Level";
    case "needs_review":
      return "Needs Review";
    case "unknown":
    default:
      return "Unknown";
  }
}

function getClassificationBadgeMeta(value: string): {
  classes: string;
  Icon: React.ComponentType<{ className?: string }>;
} {
  switch (value) {
    case "likely_entry_level":
      return {
        classes: "bg-emerald-950/50 border-emerald-700/60 text-emerald-300",
        Icon: CheckCircle2,
      };
    case "not_entry_level":
      return {
        classes: "bg-slate-800/80 border-slate-700 text-slate-300",
        Icon: MinusCircle,
      };
    case "needs_review":
      return {
        classes: "bg-amber-950/40 border-amber-700/60 text-amber-200",
        Icon: AlertCircle,
      };
    case "unknown":
    default:
      return {
        classes: "bg-ocean-500/10 border-ocean-500/30 text-ocean-400",
        Icon: HelpCircle,
      };
  }
}

function getDescriptionPreview(rawText: string | null): string | null {
  if (!rawText) return null;
  const normalized = rawText.replace(/\s+/g, " ").trim();
  return normalized.length > 0 ? normalized : null;
}

export interface JobCardProps {
  job: JobSummary;
}

export function JobCard({ job }: JobCardProps) {
  const titleDisplay =
    job.title.trim() || job.normalized_title.trim() || "Untitled Role";
  const companyDisplay = job.company_name.trim() || "Unknown Company";
  const locationDisplay =
    job.location_raw?.trim() || job.location_normalized?.trim() || null;
  const descriptionPreview = getDescriptionPreview(job.description_text);
  const classificationLabel = formatClassificationLabel(
    job.entry_level_classification,
  );
  const { classes: classificationClasses, Icon: ClassificationIcon } =
    getClassificationBadgeMeta(job.entry_level_classification);

  return (
    <article className="rounded-xl border border-borderSubtle bg-elevated p-4 sm:p-5 transition-colors motion-reduce:transition-none hover:border-slate-700 min-w-0">
      <div className="flex flex-col md:flex-row md:items-start justify-between gap-4 min-w-0">
        <div className="min-w-0 flex-1 space-y-2.5">
          <div className="flex flex-wrap items-start md:items-center gap-2 min-w-0">
            <h3 className="text-base font-semibold text-slate-100 leading-snug break-words [overflow-wrap:anywhere] min-w-0">
              {titleDisplay}
            </h3>
            <span
              className={`inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full border text-[11px] font-medium max-w-full ${classificationClasses}`}
            >
              <ClassificationIcon className="w-3 h-3 shrink-0" />
              <span className="break-words">{classificationLabel}</span>
            </span>
          </div>

          <div className="flex flex-wrap items-center gap-x-4 gap-y-1.5 text-xs text-slate-300 min-w-0">
            <span className="inline-flex items-center gap-1.5 min-w-0 max-w-full">
              <Building2 className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
              <span className="break-words [overflow-wrap:anywhere] min-w-0">
                {companyDisplay}
              </span>
            </span>

            {locationDisplay && (
              <span className="inline-flex items-center gap-1.5 text-slate-400 min-w-0 max-w-full">
                <MapPin className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
                <span className="break-words [overflow-wrap:anywhere] min-w-0">
                  {locationDisplay}
                </span>
              </span>
            )}
          </div>

          {descriptionPreview && (
            <p className="text-xs text-slate-400 leading-relaxed line-clamp-2 md:line-clamp-3 break-words [overflow-wrap:anywhere] pt-0.5">
              {descriptionPreview}
            </p>
          )}
        </div>

        <div className="w-full md:w-auto shrink-0 md:self-center">
          <Link
            href={`/jobs/${encodeURIComponent(job.id)}`}
            className="inline-flex items-center justify-center gap-1.5 w-full md:w-auto min-h-[44px] md:min-h-[38px] px-4 md:px-3.5 py-2.5 md:py-2 rounded-lg bg-surface hover:bg-slate-800 border border-borderSubtle hover:border-ocean-500/40 text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
          >
            <span>View Details</span>
            <ArrowUpRight className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
          </Link>
        </div>
      </div>
    </article>
  );
}
