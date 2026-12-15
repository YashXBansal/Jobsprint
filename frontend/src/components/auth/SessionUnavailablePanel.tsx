"use client";

import React from "react";
import { AlertCircle, Loader2, RotateCw, Terminal } from "lucide-react";

export interface SessionUnavailablePanelProps {
  message: string | null;
  retrying: boolean;
  onRetry: () => void;
}

export function SessionUnavailablePanel({
  message,
  retrying,
  onRetry,
}: SessionUnavailablePanelProps) {
  return (
    <div className="min-h-screen bg-obsidian flex items-center justify-center p-4">
      <div className="w-full max-w-md rounded-2xl border border-borderSubtle bg-surface p-8 space-y-6">
        <div className="flex items-center gap-3">
          <div className="w-10 h-10 rounded-xl bg-ocean-500/10 border border-ocean-500/30 flex items-center justify-center text-ocean-400 shrink-0">
            <Terminal className="w-5 h-5" />
          </div>
          <div className="min-w-0">
            <h1 className="text-lg font-semibold text-slate-100">JobSprint</h1>
            <p className="text-xs text-slate-400">Session verification</p>
          </div>
        </div>

        <div
          role="alert"
          className="p-4 rounded-xl bg-amber-950/30 border border-amber-700/50 flex items-start gap-3 text-xs text-amber-200"
        >
          <AlertCircle className="w-4 h-4 text-amber-400 shrink-0 mt-0.5" />
          <div className="min-w-0 space-y-1">
            <div className="font-semibold text-amber-100">
              Can&apos;t verify your session
            </div>
            <p className="text-amber-200/90 leading-relaxed">
              {message?.trim() ||
                "The server is temporarily unavailable. Your sign-in was not cleared. Retry when the connection is restored."}
            </p>
          </div>
        </div>

        <button
          type="button"
          disabled={retrying}
          onClick={onRetry}
          className="w-full min-h-[44px] inline-flex items-center justify-center gap-2 py-2.5 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-white text-sm font-medium transition-colors motion-reduce:transition-none disabled:opacity-60 disabled:cursor-not-allowed focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
        >
          {retrying ? (
            <Loader2 className="w-4 h-4 animate-spin motion-reduce:animate-none shrink-0" />
          ) : (
            <RotateCw className="w-4 h-4 shrink-0" />
          )}
          <span>{retrying ? "Retrying..." : "Retry"}</span>
        </button>
      </div>
    </div>
  );
}
