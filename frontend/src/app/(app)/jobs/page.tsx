"use client";

import React, { useEffect, useRef, useState } from "react";
import Link from "next/link";
import {
  Briefcase,
  CheckCircle2,
  CopyCheck,
  AlertCircle,
  Loader2,
  ExternalLink,
  ArrowUpRight,
  Building2,
  MapPin,
  Tag,
  Server,
  ChevronLeft,
  ChevronRight,
  RotateCw,
  RotateCcw,
  Inbox,
  FilterX,
} from "lucide-react";
import { ingestJob, listJobs } from "@/lib/jobs";
import {
  AtsProvider,
  EntryLevelClassification,
  JobIngestRequest,
  JobIngestResponse,
  JobListParams,
  PaginatedJobsResponse,
} from "@/types";
import { JobCard, formatClassificationLabel } from "@/components/jobs/JobCard";

const CATALOGUE_PAGE_SIZE = 20;

type ClassificationFilterValue = "" | EntryLevelClassification;
type ProviderFilterValue = "" | AtsProvider;

function buildCatalogueParams(
  page: number,
  classification: ClassificationFilterValue,
  provider: ProviderFilterValue,
): JobListParams {
  const params: JobListParams = {
    page,
    page_size: CATALOGUE_PAGE_SIZE,
  };
  if (classification !== "") {
    params.entry_level_classification = classification;
  }
  if (provider !== "") {
    params.ats_provider = provider;
  }
  return params;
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

function getExternalPostingUrl(result: JobIngestResponse): string | null {
  return (
    getSafeExternalUrl(result.posting.apply_url) ??
    getSafeExternalUrl(result.posting.canonical_url)
  );
}

function validateUrlInput(rawUrl: string): string | null {
  if (!rawUrl) {
    return "Please enter a job posting URL.";
  }
  const safeUrl = getSafeExternalUrl(rawUrl);
  if (!safeUrl) {
    return "Please enter a valid http:// or https:// job posting URL.";
  }
  return null;
}

function getErrorMessage(err: unknown, fallback: string): string {
  if (err instanceof Error && err.message.trim()) {
    return err.message;
  }
  return fallback;
}

export default function JobsPage() {
  const [urlInput, setUrlInput] = useState("");
  const [companyNameInput, setCompanyNameInput] = useState("");
  const [validationError, setValidationError] = useState<string | null>(null);
  const [submitError, setSubmitError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [result, setResult] = useState<JobIngestResponse | null>(null);

  const [classificationFilter, setClassificationFilter] =
    useState<ClassificationFilterValue>("");
  const [providerFilter, setProviderFilter] = useState<ProviderFilterValue>("");

  const latestClassificationRef =
    useRef<ClassificationFilterValue>(classificationFilter);
  const latestProviderRef = useRef<ProviderFilterValue>(providerFilter);

  const [catalogue, setCatalogue] = useState<PaginatedJobsResponse | null>(
    null,
  );
  const [requestedPage, setRequestedPage] = useState(1);
  const [catalogueLoading, setCatalogueLoading] = useState(true);
  const [catalogueError, setCatalogueError] = useState<string | null>(null);
  const catalogueRequestIdRef = useRef(0);

  useEffect(() => {
    let active = true;
    const requestId = ++catalogueRequestIdRef.current;

    listJobs(buildCatalogueParams(1, "", ""))
      .then((data) => {
        if (!active || requestId !== catalogueRequestIdRef.current) return;
        setCatalogue(data);
        setRequestedPage(data.page);
        setCatalogueError(null);
      })
      .catch((err: unknown) => {
        if (!active || requestId !== catalogueRequestIdRef.current) return;
        setCatalogueError(
          getErrorMessage(err, "Unable to load the job catalogue."),
        );
      })
      .finally(() => {
        if (!active || requestId !== catalogueRequestIdRef.current) return;
        setCatalogueLoading(false);
      });

    return () => {
      active = false;
    };
  }, []);

  const fetchCataloguePage = async (
    targetPage: number,
    classification: ClassificationFilterValue = latestClassificationRef.current,
    provider: ProviderFilterValue = latestProviderRef.current,
  ) => {
    const safePage = Math.max(1, Math.floor(targetPage));
    const requestId = ++catalogueRequestIdRef.current;

    setRequestedPage(safePage);
    setCatalogueLoading(true);
    setCatalogueError(null);

    try {
      const data = await listJobs(
        buildCatalogueParams(safePage, classification, provider),
      );
      if (requestId !== catalogueRequestIdRef.current) return;
      setCatalogue(data);
      setRequestedPage(data.page);
      setCatalogueError(null);
    } catch (err: unknown) {
      if (requestId !== catalogueRequestIdRef.current) return;
      setCatalogueError(
        getErrorMessage(err, "Unable to load the job catalogue."),
      );
    } finally {
      if (requestId === catalogueRequestIdRef.current) {
        setCatalogueLoading(false);
      }
    }
  };

  const handleClassificationChange = (
    e: React.ChangeEvent<HTMLSelectElement>,
  ) => {
    const nextClassification = e.target.value as ClassificationFilterValue;
    latestClassificationRef.current = nextClassification;
    setClassificationFilter(nextClassification);
    void fetchCataloguePage(1, nextClassification, latestProviderRef.current);
  };

  const handleProviderChange = (e: React.ChangeEvent<HTMLSelectElement>) => {
    const nextProvider = e.target.value as ProviderFilterValue;
    latestProviderRef.current = nextProvider;
    setProviderFilter(nextProvider);
    void fetchCataloguePage(1, latestClassificationRef.current, nextProvider);
  };

  const handleResetFilters = () => {
    latestClassificationRef.current = "";
    latestProviderRef.current = "";
    setClassificationFilter("");
    setProviderFilter("");
    void fetchCataloguePage(1, "", "");
  };

  const handleUrlChange = (e: React.ChangeEvent<HTMLInputElement>) => {
    setUrlInput(e.target.value);
    if (validationError) setValidationError(null);
    if (submitError) setSubmitError(null);
    if (result) setResult(null);
  };

  const handleCompanyNameChange = (e: React.ChangeEvent<HTMLInputElement>) => {
    setCompanyNameInput(e.target.value);
    if (submitError) setSubmitError(null);
    if (result) setResult(null);
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setSubmitError(null);
    setResult(null);

    const trimmedUrl = urlInput.trim();
    const trimmedCompany = companyNameInput.trim();

    const urlValidationMsg = validateUrlInput(trimmedUrl);
    if (urlValidationMsg) {
      setValidationError(urlValidationMsg);
      return;
    }

    setValidationError(null);
    setSubmitting(true);

    const payload: JobIngestRequest = trimmedCompany
      ? { url: trimmedUrl, company_name: trimmedCompany }
      : { url: trimmedUrl };

    try {
      const response = await ingestJob(payload);
      setResult(response);
      setUrlInput(trimmedUrl);
      setCompanyNameInput(trimmedCompany);
      void fetchCataloguePage(
        1,
        latestClassificationRef.current,
        latestProviderRef.current,
      );
    } catch (err: unknown) {
      setResult(null);
      setSubmitError(
        getErrorMessage(err, "Unable to ingest job posting. Please try again."),
      );
    } finally {
      setSubmitting(false);
    }
  };

  const handleReset = () => {
    setUrlInput("");
    setCompanyNameInput("");
    setValidationError(null);
    setSubmitError(null);
    setResult(null);
  };

  const locationDisplay =
    result?.job.location_raw?.trim() ||
    result?.job.location_normalized?.trim() ||
    null;

  const descriptionDisplay = result?.job.description_text?.trim() || null;
  const externalPostingUrl = result ? getExternalPostingUrl(result) : null;

  const hasActiveFilters = classificationFilter !== "" || providerFilter !== "";

  const items = catalogue?.items ?? [];
  const totalJobs = catalogue?.total ?? 0;
  const currentPage = catalogue?.page ?? requestedPage;
  const pageSize = catalogue?.page_size ?? CATALOGUE_PAGE_SIZE;
  const hasNext = catalogue?.has_next ?? false;
  const totalPages = totalJobs > 0 ? Math.ceil(totalJobs / pageSize) : 1;
  const isInitialLoad = catalogue === null && catalogueLoading;
  const isEmptyCatalogue =
    !catalogueLoading &&
    !catalogueError &&
    catalogue !== null &&
    totalJobs === 0 &&
    !hasActiveFilters;
  const isNoMatchingJobs =
    !catalogueLoading &&
    !catalogueError &&
    catalogue !== null &&
    totalJobs === 0 &&
    hasActiveFilters;
  const isOutOfRangePage =
    !catalogueLoading &&
    !catalogueError &&
    catalogue !== null &&
    totalJobs > 0 &&
    items.length === 0;

  return (
    <div className="space-y-6 min-w-0">
      <div className="flex flex-col md:flex-row md:items-center justify-between gap-4">
        <div className="min-w-0">
          <div className="flex items-center gap-2.5">
            <div className="w-8 h-8 shrink-0 rounded-lg bg-ocean-500/10 border border-ocean-500/30 flex items-center justify-center text-ocean-400">
              <Briefcase className="w-4 h-4" />
            </div>
            <h1 className="text-xl font-semibold text-slate-100">
              Job Discovery
            </h1>
          </div>
          <p className="text-xs text-slate-400 mt-1.5 max-w-2xl leading-relaxed">
            Submit a supported Greenhouse, Lever, or Ashby job posting URL to
            retrieve, normalize, classify, and persist it into the shared job
            catalogue. Provide an optional company name only as a fallback when
            verified source metadata is unavailable.
          </p>
        </div>
      </div>

      {/* Manual ATS Ingestion Form */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-5 min-w-0">
        <div className="border-b border-borderSubtle pb-3">
          <h2 className="text-sm font-semibold text-slate-100">
            Manual ATS Posting Ingestion
          </h2>
          <p className="text-xs text-slate-400 mt-0.5">
            URL validation, ATS provider detection, deduplication, and
            persistence are handled on the backend.
          </p>
        </div>

        <form onSubmit={handleSubmit} noValidate className="space-y-4">
          <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
            <div className="lg:col-span-2 min-w-0">
              <label
                htmlFor="job-posting-url"
                className="block text-xs text-slate-400 mb-1.5"
              >
                ATS Job Posting URL <span className="text-ocean-400">*</span>
              </label>
              <input
                id="job-posting-url"
                type="url"
                required
                disabled={submitting}
                value={urlInput}
                onChange={handleUrlChange}
                placeholder="https://boards.greenhouse.io/company/jobs/123456"
                className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40 disabled:opacity-60"
              />
            </div>

            <div className="min-w-0">
              <label
                htmlFor="fallback-company-name"
                className="block text-xs text-slate-400 mb-1.5"
              >
                Fallback Company Name{" "}
                <span className="text-slate-500">(Optional)</span>
              </label>
              <input
                id="fallback-company-name"
                type="text"
                disabled={submitting}
                value={companyNameInput}
                onChange={handleCompanyNameChange}
                placeholder="Used only if unverified"
                className="w-full min-w-0 rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40 disabled:opacity-60"
              />
            </div>
          </div>

          {validationError && (
            <div
              role="alert"
              className="p-3 rounded-lg bg-amber-950/40 border border-amber-700/60 text-xs text-amber-200 flex items-center gap-2"
            >
              <AlertCircle className="w-4 h-4 text-amber-400 shrink-0" />
              <span>{validationError}</span>
            </div>
          )}

          {submitError && (
            <div
              role="alert"
              className="p-3.5 rounded-lg bg-red-950/50 border border-red-800/60 text-xs text-red-300 flex items-start gap-2.5"
            >
              <AlertCircle className="w-4 h-4 text-red-400 shrink-0 mt-0.5" />
              <div className="min-w-0">
                <div className="font-medium text-red-200">Ingestion Failed</div>
                <div className="mt-0.5 text-red-300/90 break-words">
                  {submitError}
                </div>
              </div>
            </div>
          )}

          <div className="flex flex-col-reverse md:flex-row md:items-center md:justify-end gap-2.5 md:gap-3 pt-1">
            {(result || submitError || urlInput || companyNameInput) && (
              <button
                type="button"
                disabled={submitting}
                onClick={handleReset}
                className="w-full md:w-auto min-h-[44px] md:min-h-[40px] px-4 py-2.5 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle text-xs font-medium text-slate-300 transition-colors motion-reduce:transition-none disabled:opacity-50 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
              >
                Clear
              </button>
            )}
            <button
              type="submit"
              disabled={submitting}
              className="w-full md:w-auto min-h-[44px] md:min-h-[40px] inline-flex items-center justify-center gap-2 px-5 py-2.5 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-white text-xs font-medium transition-colors motion-reduce:transition-none disabled:opacity-60 disabled:cursor-not-allowed focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
            >
              {submitting ? (
                <>
                  <Loader2 className="w-4 h-4 animate-spin motion-reduce:animate-none" />
                  <span>Ingesting Posting...</span>
                </>
              ) : (
                <span>Ingest Job Posting</span>
              )}
            </button>
          </div>
        </form>
      </section>

      {/* Ingestion Outcome: Distinct Created vs. Existing/Duplicate State */}
      {result && (
        <section
          aria-live="polite"
          className={`rounded-xl border p-4 sm:p-6 space-y-5 min-w-0 ${
            result.created
              ? "border-emerald-700/60 bg-surface"
              : "border-ocean-500/40 bg-surface"
          }`}
        >
          {result.created ? (
            <div className="p-3.5 rounded-lg bg-emerald-950/40 border border-emerald-800/60 flex items-start gap-3">
              <CheckCircle2 className="w-4 h-4 text-emerald-400 shrink-0 mt-0.5" />
              <div className="text-xs min-w-0">
                <div className="font-semibold text-emerald-200">
                  New Job Posting Ingested
                </div>
                <div className="text-emerald-300/85 mt-0.5">
                  Added to the shared JobSprint catalogue and linked to its ATS
                  source record.
                </div>
              </div>
            </div>
          ) : (
            <div className="p-3.5 rounded-lg bg-ocean-500/10 border border-ocean-500/30 flex items-start gap-3">
              <CopyCheck className="w-4 h-4 text-ocean-400 shrink-0 mt-0.5" />
              <div className="text-xs min-w-0">
                <div className="font-semibold text-ocean-400">
                  Posting Already Exists in Catalogue
                </div>
                <div className="text-slate-300 mt-0.5">
                  This ATS posting was previously ingested and deduplicated;
                  showing the existing catalogue record.
                </div>
              </div>
            </div>
          )}

          <div className="flex flex-col md:flex-row md:items-start justify-between gap-4 border-b border-borderSubtle pb-4">
            <div className="space-y-1 min-w-0">
              <h3 className="text-lg font-semibold text-slate-100 break-words">
                {result.job.title}
              </h3>
              <div className="flex flex-wrap items-center gap-x-4 gap-y-1.5 text-xs text-slate-300">
                <span className="inline-flex items-center gap-1.5 min-w-0">
                  <Building2 className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
                  <span className="break-words">{result.job.company_name}</span>
                </span>
                {locationDisplay && (
                  <span className="inline-flex items-center gap-1.5 text-slate-400 min-w-0">
                    <MapPin className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
                    <span className="break-words">{locationDisplay}</span>
                  </span>
                )}
              </div>
            </div>

            <div className="flex flex-col md:flex-row md:flex-wrap items-stretch md:items-center gap-2.5 shrink-0">
              {externalPostingUrl && (
                <a
                  href={externalPostingUrl}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="w-full md:w-auto inline-flex items-center justify-center gap-1.5 min-h-[44px] md:min-h-[38px] px-3.5 py-2 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
                >
                  <span>Original Posting</span>
                  <ExternalLink className="w-3.5 h-3.5" />
                </a>
              )}
              <Link
                href={`/jobs/${result.job.id}`}
                className="w-full md:w-auto inline-flex items-center justify-center gap-1.5 min-h-[44px] md:min-h-[38px] px-3.5 py-2 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-xs font-medium text-white transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
              >
                <span>View Job Dossier</span>
                <ArrowUpRight className="w-3.5 h-3.5" />
              </Link>
            </div>
          </div>

          <div className="grid grid-cols-1 md:grid-cols-3 gap-3 text-xs">
            <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle min-w-0">
              <div className="text-slate-400 flex items-center gap-1.5">
                <Tag className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
                <span>Entry-Level Classification</span>
              </div>
              <div className="font-medium text-slate-100 mt-1">
                {formatClassificationLabel(
                  result.job.entry_level_classification,
                )}
              </div>
            </div>

            <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle min-w-0">
              <div className="text-slate-400 flex items-center gap-1.5">
                <Server className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
                <span>ATS Provider</span>
              </div>
              <div className="font-medium text-slate-100 mt-1">
                {formatProviderLabel(result.source.ats_provider)}
              </div>
            </div>

            <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle min-w-0">
              <div className="text-slate-400">Source Board</div>
              <div className="font-medium text-slate-100 mt-1 truncate">
                {result.source.company_name}
                {result.source.board_identifier
                  ? ` (${result.source.board_identifier})`
                  : ""}
              </div>
            </div>
          </div>

          {descriptionDisplay && (
            <div className="rounded-lg bg-elevated border border-borderSubtle p-4 space-y-1.5 min-w-0">
              <div className="text-xs font-medium text-slate-300">
                Role Overview
              </div>
              <p className="text-xs text-slate-400 whitespace-pre-line leading-relaxed max-h-60 overflow-y-auto break-words">
                {descriptionDisplay}
              </p>
            </div>
          )}
        </section>
      )}

      {/* Shared Job Catalogue */}
      <section className="rounded-xl border border-borderSubtle bg-surface p-4 sm:p-6 space-y-5 min-w-0">
        <div className="flex flex-col md:flex-row md:items-center justify-between gap-2 border-b border-borderSubtle pb-3">
          <div className="min-w-0">
            <h2 className="text-sm font-semibold text-slate-100">
              Shared Job Catalogue
            </h2>
            <p className="text-xs text-slate-400 mt-0.5">
              Normalized roles persisted in the shared catalogue, ordered newest
              first.
            </p>
          </div>
          {!catalogueLoading && catalogue !== null && !catalogueError && (
            <div className="text-xs text-slate-400 shrink-0">
              {hasActiveFilters
                ? totalJobs === 1
                  ? "1 matching job"
                  : `${totalJobs} matching jobs`
                : totalJobs === 1
                  ? "1 total job"
                  : `${totalJobs} total jobs`}
            </div>
          )}
        </div>

        {/* Catalogue Filters */}
        <div className="rounded-xl border border-borderSubtle bg-elevated/60 p-3.5 sm:p-4 min-w-0">
          <div className="flex flex-col md:flex-row md:items-end gap-3 min-w-0">
            <div className="w-full md:flex-1 min-w-0">
              <label
                htmlFor="catalogue-classification-filter"
                className="block text-xs text-slate-400 mb-1.5"
              >
                Classification
              </label>
              <select
                id="catalogue-classification-filter"
                value={classificationFilter}
                onChange={handleClassificationChange}
                className="w-full min-w-0 min-h-[44px] md:min-h-[38px] rounded-lg bg-elevated border border-borderSubtle px-3 py-2 text-xs sm:text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
              >
                <option value="">All Classifications</option>
                <option value="likely_entry_level">Likely Entry Level</option>
                <option value="not_entry_level">Not Entry Level</option>
                <option value="unknown">Unknown</option>
                <option value="needs_review">Needs Review</option>
              </select>
            </div>

            <div className="w-full md:flex-1 min-w-0">
              <label
                htmlFor="catalogue-provider-filter"
                className="block text-xs text-slate-400 mb-1.5"
              >
                ATS Provider
              </label>
              <select
                id="catalogue-provider-filter"
                value={providerFilter}
                onChange={handleProviderChange}
                className="w-full min-w-0 min-h-[44px] md:min-h-[38px] rounded-lg bg-elevated border border-borderSubtle px-3 py-2 text-xs sm:text-sm text-slate-100 focus:outline-none focus:border-ocean-500 focus-visible:ring-2 focus-visible:ring-ocean-500/40"
              >
                <option value="">All Providers</option>
                <option value="greenhouse">Greenhouse</option>
                <option value="lever">Lever</option>
                <option value="ashby">Ashby</option>
              </select>
            </div>

            <div className="w-full md:w-auto shrink-0">
              <button
                type="button"
                onClick={handleResetFilters}
                disabled={!hasActiveFilters || catalogueLoading}
                className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-3.5 py-2 rounded-lg bg-surface hover:bg-slate-800 border border-borderSubtle text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none whitespace-nowrap disabled:opacity-50 disabled:cursor-not-allowed focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
              >
                <RotateCcw className="w-3.5 h-3.5 text-ocean-400 shrink-0" />
                <span>Reset Filters</span>
              </button>
            </div>
          </div>
        </div>

        {/* Loading State */}
        {catalogueLoading && (
          <div aria-busy="true" aria-live="polite" className="space-y-3">
            <div className="flex items-center gap-2 text-xs text-slate-400">
              <Loader2 className="w-3.5 h-3.5 animate-spin motion-reduce:animate-none text-ocean-400 shrink-0" />
              <span>
                {isInitialLoad
                  ? "Loading shared job catalogue..."
                  : `Loading page ${requestedPage}...`}
              </span>
            </div>
            <div className="space-y-3">
              {[0, 1, 2].map((skeletonIdx) => (
                <div
                  key={skeletonIdx}
                  className="rounded-xl border border-borderSubtle bg-elevated p-4 sm:p-5 space-y-3 animate-pulse motion-reduce:animate-none"
                >
                  <div className="flex flex-wrap items-center gap-2.5">
                    <div className="h-4 w-40 sm:w-48 rounded bg-slate-800" />
                    <div className="h-4 w-28 rounded-full bg-slate-800" />
                  </div>
                  <div className="flex flex-wrap items-center gap-4">
                    <div className="h-3.5 w-32 rounded bg-slate-800" />
                    <div className="h-3.5 w-28 rounded bg-slate-800" />
                  </div>
                  <div className="h-3.5 w-3/4 rounded bg-slate-800" />
                </div>
              ))}
            </div>
          </div>
        )}

        {/* Error State */}
        {!catalogueLoading && catalogueError && (
          <div
            role="alert"
            className="p-4 rounded-xl bg-red-950/50 border border-red-800/60 text-xs text-red-300 flex flex-col md:flex-row md:items-center justify-between gap-3 md:gap-4"
          >
            <div className="flex items-start gap-2.5 min-w-0">
              <AlertCircle className="w-4 h-4 text-red-400 shrink-0 mt-0.5" />
              <div className="min-w-0">
                <div className="font-medium text-red-200">
                  Failed to Load Job Catalogue
                </div>
                <div className="mt-0.5 text-red-300/90 break-words">
                  {catalogueError}
                </div>
              </div>
            </div>
            <button
              type="button"
              disabled={catalogueLoading}
              onClick={() => void fetchCataloguePage(requestedPage)}
              className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-3.5 py-2 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none shrink-0 disabled:opacity-50 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
            >
              <RotateCw className="w-3.5 h-3.5 text-ocean-400" />
              <span>Retry</span>
            </button>
          </div>
        )}

        {/* Empty Catalogue State (unfiltered total === 0) */}
        {isEmptyCatalogue && (
          <div className="rounded-xl border border-borderSubtle bg-elevated p-6 sm:p-8 text-center space-y-2.5">
            <div className="w-10 h-10 rounded-lg bg-ocean-500/10 border border-ocean-500/30 flex items-center justify-center text-ocean-400 mx-auto">
              <Inbox className="w-5 h-5" />
            </div>
            <h3 className="text-sm font-semibold text-slate-100">
              No Jobs in Catalogue Yet
            </h3>
            <p className="text-xs text-slate-400 max-w-md mx-auto leading-relaxed">
              No job postings have been ingested into the shared catalogue yet.
              Use the manual ATS ingestion form above to add a supported
              Greenhouse, Lever, or Ashby posting.
            </p>
          </div>
        )}

        {/* No Matching Jobs State (filtered total === 0) */}
        {isNoMatchingJobs && (
          <div className="rounded-xl border border-borderSubtle bg-elevated p-6 sm:p-8 text-center space-y-3">
            <div className="w-10 h-10 rounded-lg bg-ocean-500/10 border border-ocean-500/30 flex items-center justify-center text-ocean-400 mx-auto">
              <FilterX className="w-5 h-5" />
            </div>
            <h3 className="text-sm font-semibold text-slate-100">
              No Matching Jobs Found
            </h3>
            <p className="text-xs text-slate-400 max-w-md mx-auto leading-relaxed">
              No jobs in the shared catalogue match the currently selected
              filters. Adjust your filter selections or reset filters to view
              all ingested postings.
            </p>
            <div>
              <button
                type="button"
                onClick={handleResetFilters}
                className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-4 py-2 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-xs font-medium text-white transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
              >
                <RotateCcw className="w-3.5 h-3.5 shrink-0" />
                <span>Reset Filters</span>
              </button>
            </div>
          </div>
        )}

        {/* Out-of-Range Page State (total > 0, items.length === 0) */}
        {isOutOfRangePage && (
          <div className="rounded-xl border border-borderSubtle bg-elevated p-5 sm:p-6 text-center space-y-3">
            <h3 className="text-sm font-semibold text-slate-100">
              No Jobs on Page {currentPage}
            </h3>
            <p className="text-xs text-slate-400 max-w-md mx-auto leading-relaxed">
              Page {currentPage} is beyond the available catalogue range (
              {totalJobs} {totalJobs === 1 ? "job" : "jobs"} across {totalPages}{" "}
              {totalPages === 1 ? "page" : "pages"}).
            </p>
            <div>
              <button
                type="button"
                disabled={catalogueLoading}
                onClick={() => void fetchCataloguePage(1)}
                className="w-full md:w-auto min-h-[44px] md:min-h-[38px] inline-flex items-center justify-center gap-1.5 px-4 py-2 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-xs font-medium text-white transition-colors motion-reduce:transition-none disabled:opacity-50 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
              >
                <span>Return to Page 1</span>
              </button>
            </div>
          </div>
        )}

        {/* Catalogue Items List */}
        {!catalogueLoading && !catalogueError && items.length > 0 && (
          <div className="space-y-3 min-w-0">
            {items.map((job) => (
              <JobCard key={job.id} job={job} />
            ))}
          </div>
        )}

        {/* Pagination Controls */}
        {catalogue !== null && !catalogueError && totalJobs > 0 && (
          <div className="flex flex-col md:flex-row md:items-center justify-between gap-3 border-t border-borderSubtle pt-4 text-xs">
            <div className="text-slate-400 text-center md:text-left">
              Page{" "}
              <span className="font-medium text-slate-200">{currentPage}</span>{" "}
              of{" "}
              <span className="font-medium text-slate-200">{totalPages}</span>
              <span className="mx-2 text-slate-600">•</span>
              <span>
                {totalJobs} {totalJobs === 1 ? "job" : "jobs"}
              </span>
            </div>

            <div className="grid grid-cols-2 md:flex items-center gap-2 w-full md:w-auto">
              <button
                type="button"
                disabled={catalogueLoading || currentPage <= 1}
                onClick={() =>
                  void fetchCataloguePage(Math.max(1, currentPage - 1))
                }
                className="inline-flex items-center justify-center gap-1.5 min-h-[44px] md:min-h-[38px] px-3.5 py-2 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none disabled:opacity-50 disabled:cursor-not-allowed focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
              >
                <ChevronLeft className="w-3.5 h-3.5 shrink-0" />
                <span>Previous</span>
              </button>

              <button
                type="button"
                disabled={catalogueLoading || !hasNext}
                onClick={() => void fetchCataloguePage(currentPage + 1)}
                className="inline-flex items-center justify-center gap-1.5 min-h-[44px] md:min-h-[38px] px-3.5 py-2 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle text-xs font-medium text-slate-200 transition-colors motion-reduce:transition-none disabled:opacity-50 disabled:cursor-not-allowed focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
              >
                <span>Next</span>
                <ChevronRight className="w-3.5 h-3.5 shrink-0" />
              </button>
            </div>
          </div>
        )}
      </section>
    </div>
  );
}
