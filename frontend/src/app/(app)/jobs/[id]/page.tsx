"use client";

import React, { useEffect, useRef, useState } from "react";
import Link from "next/link";
import { useParams } from "next/navigation";
import {
  AlertCircle,
  ArrowLeft,
  ArrowUpRight,
  Building2,
  Calendar,
  CheckCircle2,
  Clock,
  ExternalLink,
  FileQuestion,
  FileText,
  Hash,
  HelpCircle,
  Layers,
  Lock,
  MapPin,
  MinusCircle,
  RotateCw,
  Server,
  Tag,
} from "lucide-react";
import { getJobDetail } from "@/lib/jobs";
import type { JobDetailResponse, JobPostingDetail } from "@/types";
import { formatClassificationLabel } from "@/components/jobs/JobCard";

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

type DossierErrorKind = "not_found" | "unauthorized" | "request_failed";

interface DossierError {
  kind: DossierErrorKind;
  message: string;
}

interface DossierRequestState {
  targetJobId: string;
  detail: JobDetailResponse | null;
  error: DossierError | null;
  loading: boolean;
}

function getSafeExternalUrl(rawUrl: string | null | undefined): string | null {
  if (!rawUrl) return null;
  const trimmed = rawUrl.trim();
  if (!trimmed) return null;
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      return null;
    }
    if (!parsed.hostname) {
      return null;
    }
    if (parsed.username || parsed.password) {
      return null;
    }
    return parsed.toString();
  } catch {
    return null;
  }
}

function formatProviderLabel(provider: string): string {
  switch (provider) {
    case "greenhouse":
      return "Greenhouse";
    case "lever":
      return "Lever";
    case "ashby":
      return "Ashby";
    default:
      return provider;
  }
}

function getErrorMessage(err: unknown, fallback: string): string {
  if (err instanceof Error && err.message.trim()) {
    return err.message;
  }
  return fallback;
}

function classifyDossierError(err: unknown): DossierError {
  const message = getErrorMessage(err, "Unable to load the job dossier.");
  const normalized = message.trim().toLowerCase();

  if (
    normalized === "job not found." ||
    normalized === "job not found" ||
    normalized === "request failed (404)" ||
    normalized === "request failed (422)" ||
    normalized.includes("path.job_id") ||
    normalized.includes("valid uuid")
  ) {
    return {
      kind: "not_found",
      message: "The requested job dossier could not be found.",
    };
  }

  if (
    normalized === "could not validate credentials" ||
    normalized === "not authenticated" ||
    normalized === "authentication token missing." ||
    normalized === "request failed (401)"
  ) {
    return {
      kind: "unauthorized",
      message: "Your session has expired or you are not signed in.",
    };
  }

  return {
    kind: "request_failed",
    message,
  };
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

function formatTimestamp(isoValue: string | null | undefined): string | null {
  if (!isoValue) return null;
  const parsed = new Date(isoValue);
  if (Number.isNaN(parsed.getTime())) {
    return isoValue;
  }
  return parsed.toLocaleString(undefined, {
    year: "numeric",
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function selectPrimaryPosting(
  postings: JobPostingDetail[],
): JobPostingDetail | null {
  if (postings.length === 0) {
    return null;
  }

  const openWithApplyUrl = postings.find(
    (item) =>
      item.posting.closed_at === null &&
      getSafeExternalUrl(item.posting.apply_url) !== null,
  );
  if (openWithApplyUrl) {
    return openWithApplyUrl;
  }

  const openWithPostingUrl = postings.find(
    (item) =>
      item.posting.closed_at === null &&
      (getSafeExternalUrl(item.posting.canonical_url) !== null ||
        getSafeExternalUrl(item.posting.source_url) !== null),
  );
  if (openWithPostingUrl) {
    return openWithPostingUrl;
  }

  return postings[0];
}

function getOriginalPostingUrl(item: JobPostingDetail | null): string | null {
  if (!item) return null;
  return (
    getSafeExternalUrl(item.posting.canonical_url) ??
    getSafeExternalUrl(item.posting.source_url)
  );
}

interface PostingProvenanceCardProps {
  item: JobPostingDetail;
  isPrimary: boolean;
}

function PostingProvenanceCard({
  item,
  isPrimary,
}: PostingProvenanceCardProps) {
  const { posting, source } = item;

  const providerLabel = formatProviderLabel(source.ats_provider);
  const sourceCompany = source.company_name.trim() || "Unknown Source";
  const boardIdentifier = source.board_identifier?.trim() || null;
  const requisitionId = posting.requisition_id?.trim() || null;
  const externalJobId = posting.external_job_id?.trim() || null;

  const publishedAtLabel = formatTimestamp(posting.published_at);
  const firstSeenLabel = formatTimestamp(posting.first_seen_at);
  const lastSeenLabel = formatTimestamp(posting.last_seen_at);
  const lastVerifiedLabel = formatTimestamp(posting.last_verified_at);
  const closedAtLabel = formatTimestamp(posting.closed_at);

  const safeApplyUrl =
    posting.closed_at === null ? getSafeExternalUrl(posting.apply_url) : null;
  const safeCanonicalUrl = getSafeExternalUrl(posting.canonical_url);
  const safeSourceUrl = getSafeExternalUrl(posting.source_url);
  const distinctSourceUrl =
    safeSourceUrl && safeSourceUrl !== safeCanonicalUrl ? safeSourceUrl : null;
  const safeCareersUrl = getSafeExternalUrl(source.careers_url);

  const hasAnyLink = Boolean(
    safeApplyUrl || safeCanonicalUrl || distinctSourceUrl || safeCareersUrl,
  );

  return (
    <article className="rounded-xl border border-borderSubtle bg-elevated p-4 sm:p-5 space-y-4 min-w-0">
      <div className="flex flex-col md:flex-row md:items-start justify-between gap-3 border-b border-borderSubtle pb-3.5 min-w-0">
        <div className="space-y-1 min-w-0">
          <div className="flex flex-wrap items-center gap-2 min-w-0">
            <span className="text-sm font-semibold text-slate-100">
              {providerLabel}
            </span>
            {isPrimary && (
              <span className="inline-flex items-center px-2 py-0.5 rounded-full border border-ocean-500/30 bg-ocean-500/10 text-[11px] font-medium text-ocean-400">
                Primary Source
              </span>
            )}
            {posting.closed_at !== null && (
              <span className="inline-flex items-center px-2 py-0.5 rounded-full border border-amber-700/60 bg-amber-950/40 text-[11px] font-medium text-amber-200">
                Closure Recorded
              </span>
            )}
          </div>

          <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-slate-300 min-w-0">
            <span className="break-words [overflow-wrap:anywhere]">
              {sourceCompany}
            </span>
            {boardIdentifier && (
              <span className="text-slate-400 break-words [overflow-wrap:anywhere]">
                Board: {boardIdentifier}
              </span>
            )}
          </div>
        </div>

        {(requisitionId || externalJobId) && (
          <div className="flex flex-wrap items-center gap-2 text-[11px] text-slate-300 shrink-0 max-w-full">
            {requisitionId && (
              <span className="inline-flex items-center gap-1 px-2.5 py-1 rounded-md bg-surface border border-borderSubtle max-w-full">
                <Hash className="w-3 h-3 text-ocean-400 shrink-0" />
                <span className="break-words [overflow-wrap:anywhere]">
                  Req: {requisitionId}
                </span>
              </span>
            )}
            {externalJobId && (
              <span className="inline-flex items-center gap-1 px-2.5 py-1 rounded-md bg-surface border border-borderSubtle max-w-full">
                <Hash className="w-3 h-3 text-ocean-400 shrink-0" />
                <span className="break-words [overflow-wrap:anywhere]">
                  External ID: {externalJobId}
                </span>
              </span>
            )}
          </div>
        )}
      </div>

      {/* Timestamps */}
      <dl className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2.5 text-xs">
        {publishedAtLabel && (
          <div className="p-3 rounded-lg bg-surface border border-borderSubtle min-w-0">
            <dt className="text-slate-400">Published</dt>
            <dd className="text-slate-200 font-medium mt-0.5 break-words">
              {publishedAtLabel}
            </dd>
          </div>
        )}

        {firstSeenLabel && (
          <div className="p-3 rounded-lg bg-surface border border-borderSubtle min-w-0">
            <dt className="text-slate-400">First Discovered</dt>
            <dd className="text-slate-200 font-medium mt-0.5 break-words">
              {firstSeenLabel}
            </dd>
          </div>
        )}

        {lastSeenLabel && (
          <div className="p-3 rounded-lg bg-surface border border-borderSubtle min-w-0">
            <dt className="text-slate-400">Last Seen</dt>
            <dd className="text-slate-200 font-medium mt-0.5 break-words">
              {lastSeenLabel}
            </dd>
          </div>
        )}

        {lastVerifiedLabel && (
          <div className="p-3 rounded-lg bg-surface border border-borderSubtle min-w-0">
            <dt className="text-slate-400">Last Verified</dt>
            <dd className="text-slate-200 font-medium mt-0.5 break-words">
              {lastVerifiedLabel}
            </dd>
          </div>
        )}

        {closedAtLabel && (
          <div className="p-3 rounded-lg bg-amber-950/30 border border-amber-700/50 min-w-0">
            <dt className="text-amber-300/90">Closure Recorded</dt>
            <dd className="text-amber-200 font-medium mt-0.5 break-words">
              {closedAtLabel}
            </dd>
          </div>
        )}
      </dl>

      {/* Safe External Links */}
      {hasAnyLink && (
        <div className="flex flex-col md:flex-row md:flex-wrap items-stretch md:items-center gap-2.5 pt-1">
          {safeApplyUrl && (
            <a
              href={safeApplyUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-3.5 py-2 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-xs font-medium text-white transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
            >
              <span>Apply URL</span>
              <ArrowUpRight className="w-3.5 h-3.5 shrink-0" />
            </a>
          )}

          {safeCanonicalUrl && (
            <a
              href={safeCanonicalUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-3.5 py-2 rounded-lg bg-surface hover:bg-slate-800 border border-borderSubtle hover:border-ocean-500/40 text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
            >
              <span>Canonical Posting</span>
              <ExternalLink className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
            </a>
          )}

          {distinctSourceUrl && (
            <a
              href={distinctSourceUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-3.5 py-2 rounded-lg bg-surface hover:bg-slate-800 border border-borderSubtle hover:border-ocean-500/40 text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
            >
              <span>Source URL</span>
              <ExternalLink className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
            </a>
          )}

          {safeCareersUrl && (
            <a
              href={safeCareersUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-3.5 py-2 rounded-lg bg-surface hover:bg-slate-800 border border-borderSubtle hover:border-ocean-500/40 text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
            >
              <span>Careers Page</span>
              <ExternalLink className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
            </a>
          )}
        </div>
      )}
    </article>
  );
}

export default function JobDetailPage() {
  const params = useParams<{ id: string }>();
  const jobId =
    typeof params?.id === "string" ? params.id.trim().toLowerCase() : "";
  const isValidJobId = jobId.length > 0 && UUID_PATTERN.test(jobId);

  const [retryNonce, setRetryNonce] = useState(0);
  const [state, setState] = useState<DossierRequestState>(() => ({
    targetJobId: jobId,
    detail: null,
    error: null,
    loading: isValidJobId,
  }));
  const requestIdRef = useRef(0);

  useEffect(() => {
    if (!isValidJobId) {
      return;
    }

    let active = true;
    const requestId = ++requestIdRef.current;

    getJobDetail(jobId)
      .then((data) => {
        if (!active || requestId !== requestIdRef.current) return;
        setState({
          targetJobId: jobId,
          detail: data,
          error: null,
          loading: false,
        });
      })
      .catch((err: unknown) => {
        if (!active || requestId !== requestIdRef.current) return;
        setState({
          targetJobId: jobId,
          detail: null,
          error: classifyDossierError(err),
          loading: false,
        });
      });

    return () => {
      active = false;
    };
  }, [jobId, isValidJobId, retryNonce]);

  const handleRetry = () => {
    if (!isValidJobId) return;
    setState({
      targetJobId: jobId,
      detail: null,
      error: null,
      loading: true,
    });
    setRetryNonce((prev) => prev + 1);
  };

  const isCurrentRouteState = state.targetJobId === jobId;
  const isLoading = isValidJobId && (!isCurrentRouteState || state.loading);
  const activeError: DossierError | null = !isValidJobId
    ? {
        kind: "not_found",
        message: "The provided job identifier is invalid or does not exist.",
      }
    : isCurrentRouteState
      ? state.error
      : null;

  const rawDetail = isCurrentRouteState ? state.detail : null;
  const detail =
    rawDetail && rawDetail.job.id.trim().toLowerCase() === jobId
      ? rawDetail
      : null;

  const backToCatalogueLink = (
    <Link
      href="/jobs"
      className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-2 px-3.5 py-2 rounded-lg bg-surface hover:bg-slate-800 border border-borderSubtle hover:border-ocean-500/40 text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
    >
      <ArrowLeft className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
      <span>Back to Job Catalogue</span>
    </Link>
  );

  // Loading Skeleton State
  if (isLoading) {
    return (
      <div
        aria-busy="true"
        aria-live="polite"
        className="space-y-6 min-w-0 w-full max-w-full"
      >
        <div className="flex items-center justify-between">
          {backToCatalogueLink}
        </div>

        {/* Header Skeleton */}
        <div className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-4 animate-pulse motion-reduce:animate-none">
          <div className="flex flex-wrap items-center gap-2.5">
            <div className="h-6 w-56 sm:w-80 rounded bg-slate-800" />
            <div className="h-5 w-32 rounded-full bg-slate-800" />
          </div>
          <div className="flex flex-wrap items-center gap-4">
            <div className="h-4 w-36 rounded bg-slate-800" />
            <div className="h-4 w-32 rounded bg-slate-800" />
          </div>
          <div className="flex flex-col md:flex-row gap-2.5 pt-2">
            <div className="h-11 md:h-9 w-full md:w-36 rounded-lg bg-slate-800" />
            <div className="h-11 md:h-9 w-full md:w-40 rounded-lg bg-slate-800" />
          </div>
        </div>

        {/* Metadata Strip Skeleton */}
        <div className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 animate-pulse motion-reduce:animate-none">
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
            {[0, 1, 2, 3].map((idx) => (
              <div
                key={idx}
                className="p-3.5 rounded-lg bg-elevated border border-borderSubtle space-y-2"
              >
                <div className="h-3 w-24 rounded bg-slate-800" />
                <div className="h-4 w-32 rounded bg-slate-800" />
              </div>
            ))}
          </div>
        </div>

        {/* Description Skeleton */}
        <div className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-3 animate-pulse motion-reduce:animate-none">
          <div className="h-4 w-36 rounded bg-slate-800" />
          <div className="space-y-2 pt-1">
            <div className="h-3.5 w-full rounded bg-slate-800" />
            <div className="h-3.5 w-11/12 rounded bg-slate-800" />
            <div className="h-3.5 w-4/5 rounded bg-slate-800" />
            <div className="h-3.5 w-9/12 rounded bg-slate-800" />
          </div>
        </div>

        {/* Postings Provenance Skeleton */}
        <div className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-3 animate-pulse motion-reduce:animate-none">
          <div className="h-4 w-44 rounded bg-slate-800" />
          <div className="rounded-xl border border-borderSubtle bg-elevated p-4 space-y-3">
            <div className="h-4 w-40 rounded bg-slate-800" />
            <div className="h-3.5 w-52 rounded bg-slate-800" />
          </div>
        </div>
      </div>
    );
  }

  // Error States
  if (activeError) {
    if (activeError.kind === "not_found") {
      return (
        <div className="space-y-6 min-w-0 w-full max-w-full">
          <div className="flex items-center justify-between">
            {backToCatalogueLink}
          </div>

          <section className="rounded-xl border border-borderSubtle bg-surface p-6 sm:p-10 text-center max-w-xl mx-auto space-y-4">
            <div className="w-12 h-12 rounded-xl bg-elevated border border-borderSubtle flex items-center justify-center text-ocean-400 mx-auto">
              <FileQuestion className="w-6 h-6" />
            </div>
            <div className="space-y-1.5">
              <h1 className="text-lg font-semibold text-slate-100">
                Job Not Found
              </h1>
              <p className="text-xs sm:text-sm text-slate-400 leading-relaxed">
                {activeError.message} It may have been removed or the link may
                be incorrect.
              </p>
            </div>
            <div className="pt-1 flex justify-center">
              <Link
                href="/jobs"
                className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-2 px-4 py-2 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-xs font-medium text-white transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
              >
                <ArrowLeft className="w-3.5 h-3.5 shrink-0" />
                <span>Return to Job Catalogue</span>
              </Link>
            </div>
          </section>
        </div>
      );
    }

    if (activeError.kind === "unauthorized") {
      return (
        <div className="space-y-6 min-w-0 w-full max-w-full">
          <div className="flex items-center justify-between">
            {backToCatalogueLink}
          </div>

          <section
            role="alert"
            className="rounded-xl border border-borderSubtle bg-surface p-6 sm:p-10 text-center max-w-xl mx-auto space-y-4"
          >
            <div className="w-12 h-12 rounded-xl bg-elevated border border-borderSubtle flex items-center justify-center text-ocean-400 mx-auto">
              <Lock className="w-6 h-6" />
            </div>
            <div className="space-y-1.5">
              <h1 className="text-lg font-semibold text-slate-100">
                Authentication Required
              </h1>
              <p className="text-xs sm:text-sm text-slate-400 leading-relaxed">
                {activeError.message} Sign in to view this job dossier.
              </p>
            </div>
            <div className="pt-1 flex justify-center">
              <Link
                href="/login"
                className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-2 px-4 py-2 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-xs font-medium text-white transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
              >
                <span>Go to Sign In</span>
                <ArrowUpRight className="w-3.5 h-3.5 shrink-0" />
              </Link>
            </div>
          </section>
        </div>
      );
    }

    return (
      <div className="space-y-6 min-w-0 w-full max-w-full">
        <div className="flex items-center justify-between">
          {backToCatalogueLink}
        </div>

        <div
          role="alert"
          className="rounded-xl bg-red-950/50 border border-red-800/60 p-4 sm:p-6 text-xs text-red-300 flex flex-col md:flex-row md:items-center justify-between gap-4 min-w-0"
        >
          <div className="flex items-start gap-2.5 min-w-0">
            <AlertCircle className="w-4 h-4 text-red-400 shrink-0 mt-0.5" />
            <div className="min-w-0">
              <div className="text-sm font-semibold text-red-200">
                Failed to Load Job Dossier
              </div>
              <div className="mt-1 text-red-300/90 break-words">
                {activeError.message}
              </div>
            </div>
          </div>

          <button
            type="button"
            onClick={handleRetry}
            className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-4 py-2 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none shrink-0 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
          >
            <RotateCw className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
            <span>Retry</span>
          </button>
        </div>
      </div>
    );
  }

  if (!detail) {
    return null;
  }

  const { job, postings } = detail;

  const titleDisplay =
    job.title.trim() || job.normalized_title.trim() || "Untitled Role";
  const normalizedTitleTrimmed = job.normalized_title.trim();
  const showNormalizedTitle =
    normalizedTitleTrimmed.length > 0 &&
    normalizedTitleTrimmed !== titleDisplay;
  const companyDisplay = job.company_name.trim() || "Unknown Company";
  const locationRaw = job.location_raw?.trim() || null;
  const locationNormalized = job.location_normalized?.trim() || null;
  const locationDisplay = locationRaw || locationNormalized || null;

  const classificationLabel = formatClassificationLabel(
    job.entry_level_classification,
  );
  const { classes: classificationClasses, Icon: ClassificationIcon } =
    getClassificationBadgeMeta(job.entry_level_classification);

  const primaryPosting = selectPrimaryPosting(postings);
  const primaryApplyUrl =
    primaryPosting && primaryPosting.posting.closed_at === null
      ? getSafeExternalUrl(primaryPosting.posting.apply_url)
      : null;
  const primaryOriginalPostingUrl = getOriginalPostingUrl(primaryPosting);

  const descriptionText = job.description_text?.trim() || null;
  const createdAtLabel = formatTimestamp(job.created_at);
  const updatedAtLabel = formatTimestamp(job.updated_at);

  return (
    <div className="space-y-6 min-w-0 w-full max-w-full">
      {/* Top Navigation */}
      <div className="flex items-center justify-between">
        {backToCatalogueLink}
      </div>

      {/* Dossier Header */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-4 min-w-0">
        <div className="flex flex-col lg:flex-row lg:items-start justify-between gap-4 min-w-0">
          <div className="space-y-2 min-w-0 flex-1">
            <div className="flex flex-wrap items-start md:items-center gap-2.5 min-w-0">
              <h1 className="text-lg sm:text-xl font-semibold text-slate-100 leading-snug break-words [overflow-wrap:anywhere] min-w-0">
                {titleDisplay}
              </h1>
              <span
                className={`inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full border text-[11px] font-medium max-w-full ${classificationClasses}`}
              >
                <ClassificationIcon className="w-3 h-3 shrink-0" />
                <span className="break-words">{classificationLabel}</span>
              </span>
              {primaryPosting && primaryPosting.posting.closed_at !== null && (
                <span className="inline-flex items-center px-2.5 py-0.5 rounded-full border border-amber-700/60 bg-amber-950/40 text-[11px] font-medium text-amber-200">
                  Closure Recorded
                </span>
              )}
            </div>

            {showNormalizedTitle && (
              <p className="text-xs text-slate-400 break-words [overflow-wrap:anywhere]">
                Normalized title: {normalizedTitleTrimmed}
              </p>
            )}

            <div className="flex flex-wrap items-center gap-x-4 gap-y-1.5 text-xs text-slate-300 pt-0.5 min-w-0">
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
          </div>

          {(primaryApplyUrl || primaryOriginalPostingUrl) && (
            <div className="flex flex-col md:flex-row md:flex-wrap items-stretch md:items-center gap-2.5 shrink-0">
              {primaryApplyUrl && (
                <a
                  href={primaryApplyUrl}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-4 py-2 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-xs font-medium text-white transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
                >
                  <span>Apply</span>
                  <ArrowUpRight className="w-3.5 h-3.5 shrink-0" />
                </a>
              )}

              {primaryOriginalPostingUrl && (
                <a
                  href={primaryOriginalPostingUrl}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-3.5 py-2 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle hover:border-ocean-500/40 text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
                >
                  <span>Original Posting</span>
                  <ExternalLink className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
                </a>
              )}
            </div>
          )}
        </div>
      </section>

      {/* Compact Job Metadata */}
      <section
        aria-label="Job metadata"
        className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 min-w-0"
      >
        <dl className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 text-xs">
          <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle min-w-0">
            <dt className="text-slate-400 flex items-center gap-1.5">
              <Tag className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
              <span>Entry-Level Classification</span>
            </dt>
            <dd className="font-medium text-slate-100 mt-1 break-words">
              {classificationLabel}
            </dd>
          </div>

          <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle min-w-0">
            <dt className="text-slate-400 flex items-center gap-1.5">
              <Server className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
              <span>ATS Provider</span>
            </dt>
            <dd className="font-medium text-slate-100 mt-1 break-words">
              {primaryPosting
                ? formatProviderLabel(primaryPosting.source.ats_provider)
                : "Not recorded"}
            </dd>
          </div>

          <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle min-w-0">
            <dt className="text-slate-400 flex items-center gap-1.5">
              <MapPin className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
              <span>Location</span>
            </dt>
            <dd className="font-medium text-slate-100 mt-1 break-words [overflow-wrap:anywhere]">
              {locationDisplay ?? "Not specified"}
            </dd>
            {locationRaw &&
              locationNormalized &&
              locationNormalized !== locationRaw && (
                <dd className="text-[11px] text-slate-400 mt-0.5 break-words">
                  Normalized: {locationNormalized}
                </dd>
              )}
          </div>

          <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle min-w-0">
            <dt className="text-slate-400 flex items-center gap-1.5">
              <Calendar className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
              <span>Added to Catalogue</span>
            </dt>
            <dd className="font-medium text-slate-100 mt-1 break-words">
              {createdAtLabel ?? "Not recorded"}
            </dd>
            {updatedAtLabel && updatedAtLabel !== createdAtLabel && (
              <dd className="text-[11px] text-slate-400 mt-0.5 flex items-center gap-1 break-words">
                <Clock className="w-3 h-3 text-slate-500 shrink-0" />
                <span>Updated {updatedAtLabel}</span>
              </dd>
            )}
          </div>
        </dl>
      </section>

      {/* Job Description */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-3 min-w-0">
        <div className="flex items-center gap-2 border-b border-borderSubtle pb-3">
          <FileText className="w-4 h-4 text-ocean-400 shrink-0" />
          <h2 className="text-sm font-semibold text-slate-100">
            Job Description
          </h2>
        </div>

        {descriptionText ? (
          <div className="rounded-lg bg-elevated border border-borderSubtle p-4 sm:p-5 min-w-0">
            <p className="text-xs sm:text-sm text-slate-300 whitespace-pre-line break-words leading-relaxed">
              {descriptionText}
            </p>
          </div>
        ) : (
          <div className="rounded-lg bg-elevated border border-borderSubtle p-4 sm:p-5 text-xs text-slate-400">
            No plain-text job description is available for this role.
          </div>
        )}
      </section>

      {/* Source & Posting Provenance */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-4 min-w-0">
        <div className="flex flex-col md:flex-row md:items-center justify-between gap-2 border-b border-borderSubtle pb-3">
          <div className="flex items-center gap-2 min-w-0">
            <Layers className="w-4 h-4 text-ocean-400 shrink-0" />
            <h2 className="text-sm font-semibold text-slate-100">
              Source &amp; Posting Provenance
            </h2>
          </div>
          <span className="text-xs text-slate-400 shrink-0">
            {postings.length === 1
              ? "1 linked source posting"
              : `${postings.length} linked source postings`}
          </span>
        </div>

        {postings.length === 0 ? (
          <div className="rounded-xl border border-borderSubtle bg-elevated p-5 text-center text-xs text-slate-400">
            No source postings available.
          </div>
        ) : (
          <div className="space-y-3 min-w-0">
            {postings.map((item) => (
              <PostingProvenanceCard
                key={item.posting.id}
                item={item}
                isPrimary={primaryPosting?.posting.id === item.posting.id}
              />
            ))}
          </div>
        )}
      </section>
    </div>
  );
}
