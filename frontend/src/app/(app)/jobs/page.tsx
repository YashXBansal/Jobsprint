"use client";

import React, { useState } from "react";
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
} from "lucide-react";
import { ingestJob } from "@/lib/jobs";
import { JobIngestRequest, JobIngestResponse } from "@/types";

function formatClassificationLabel(value: string): string {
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

export default function JobsPage() {
  const [urlInput, setUrlInput] = useState("");
  const [companyNameInput, setCompanyNameInput] = useState("");
  const [validationError, setValidationError] = useState<string | null>(null);
  const [submitError, setSubmitError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [result, setResult] = useState<JobIngestResponse | null>(null);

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
    } catch (err: unknown) {
      setResult(null);
      if (err instanceof Error && err.message.trim()) {
        setSubmitError(err.message);
      } else {
        setSubmitError("Unable to ingest job posting. Please try again.");
      }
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

  return (
    <div className="space-y-6">
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-4">
        <div>
          <div className="flex items-center gap-2.5">
            <div className="w-8 h-8 rounded-lg bg-ocean-500/10 border border-ocean-500/30 flex items-center justify-center text-ocean-400">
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
      <section className="rounded-xl border border-borderSubtle bg-surface p-6 space-y-5">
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
            <div className="lg:col-span-2">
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
                className="w-full rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 disabled:opacity-60"
              />
            </div>

            <div>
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
                className="w-full rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 text-sm text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-ocean-500 disabled:opacity-60"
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
              <div>
                <div className="font-medium text-red-200">
                  Ingestion Failed
                </div>
                <div className="mt-0.5 text-red-300/90">{submitError}</div>
              </div>
            </div>
          )}

          <div className="flex items-center justify-end gap-3 pt-1">
            {(result || submitError || urlInput || companyNameInput) && (
              <button
                type="button"
                disabled={submitting}
                onClick={handleReset}
                className="px-4 py-2.5 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle text-xs font-medium text-slate-300 transition-colors disabled:opacity-50"
              >
                Clear
              </button>
            )}
            <button
              type="submit"
              disabled={submitting}
              className="inline-flex items-center justify-center gap-2 px-5 py-2.5 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-white text-xs font-medium transition-colors disabled:opacity-60 disabled:cursor-not-allowed"
            >
              {submitting ? (
                <>
                  <Loader2 className="w-4 h-4 animate-spin" />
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
          className={`rounded-xl border p-6 space-y-5 ${
            result.created
              ? "border-emerald-700/60 bg-surface"
              : "border-ocean-500/40 bg-surface"
          }`}
        >
          {result.created ? (
            <div className="p-3.5 rounded-lg bg-emerald-950/40 border border-emerald-800/60 flex items-start gap-3">
              <CheckCircle2 className="w-4 h-4 text-emerald-400 shrink-0 mt-0.5" />
              <div className="text-xs">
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
              <div className="text-xs">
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
            <div className="space-y-1">
              <h3 className="text-lg font-semibold text-slate-100">
                {result.job.title}
              </h3>
              <div className="flex flex-wrap items-center gap-x-4 gap-y-1.5 text-xs text-slate-300">
                <span className="inline-flex items-center gap-1.5">
                  <Building2 className="w-3.5 h-3.5 text-ocean-400" />
                  <span>{result.job.company_name}</span>
                </span>
                {locationDisplay && (
                  <span className="inline-flex items-center gap-1.5 text-slate-400">
                    <MapPin className="w-3.5 h-3.5 text-ocean-400" />
                    <span>{locationDisplay}</span>
                  </span>
                )}
              </div>
            </div>

            <div className="flex flex-wrap items-center gap-2.5 shrink-0">
              {externalPostingUrl && (
                <a
                  href={externalPostingUrl}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1.5 px-3.5 py-2 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle text-xs font-medium text-slate-200 transition-colors"
                >
                  <span>Original Posting</span>
                  <ExternalLink className="w-3.5 h-3.5" />
                </a>
              )}
              <Link
                href={`/jobs/${result.job.id}`}
                className="inline-flex items-center gap-1.5 px-3.5 py-2 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-xs font-medium text-white transition-colors"
              >
                <span>View Job Dossier</span>
                <ArrowUpRight className="w-3.5 h-3.5" />
              </Link>
            </div>
          </div>

          <div className="grid grid-cols-1 sm:grid-cols-3 gap-3 text-xs">
            <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle">
              <div className="text-slate-400 flex items-center gap-1.5">
                <Tag className="w-3.5 h-3.5 text-ocean-400" />
                <span>Entry-Level Classification</span>
              </div>
              <div className="font-medium text-slate-100 mt-1">
                {formatClassificationLabel(result.job.entry_level_classification)}
              </div>
            </div>

            <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle">
              <div className="text-slate-400 flex items-center gap-1.5">
                <Server className="w-3.5 h-3.5 text-ocean-400" />
                <span>ATS Provider</span>
              </div>
              <div className="font-medium text-slate-100 mt-1">
                {formatProviderLabel(result.source.ats_provider)}
              </div>
            </div>

            <div className="p-3.5 rounded-lg bg-elevated border border-borderSubtle">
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
            <div className="rounded-lg bg-elevated border border-borderSubtle p-4 space-y-1.5">
              <div className="text-xs font-medium text-slate-300">
                Role Overview
              </div>
              <p className="text-xs text-slate-400 whitespace-pre-line leading-relaxed max-h-60 overflow-y-auto">
                {descriptionDisplay}
              </p>
            </div>
          )}
        </section>
      )}
    </div>
  );
}
