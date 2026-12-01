"use client";

import React from "react";
import { useAuth } from "@/lib/auth-context";

export default function SettingsPage() {
  const { user } = useAuth();

  return (
    <div className="space-y-6 max-w-3xl">
      <div>
        <h1 className="text-xl font-semibold text-slate-100">System &amp; Safety Settings</h1>
        <p className="text-xs text-slate-400 mt-0.5">Configure automation boundaries and account preferences.</p>
      </div>

      <div className="rounded-xl border border-borderSubtle bg-surface p-6 space-y-4 text-sm">
        <div className="flex items-center justify-between border-b border-borderSubtle pb-3">
          <div>
            <div className="font-medium text-slate-100">Default Application Execution Mode</div>
            <div className="text-xs text-slate-400">Assisted Application pauses before final submit for explicit approval.</div>
          </div>
          <span className="px-3 py-1 rounded-full text-xs bg-ocean-500/10 text-ocean-400 border border-ocean-500/30">
            Mode 2: Assisted (Enforced)
          </span>
        </div>

        <div className="flex items-center justify-between">
          <div>
            <div className="font-medium text-slate-100">Authenticated Account</div>
            <div className="text-xs text-slate-400">{user?.email}</div>
          </div>
          <span className="text-xs text-emerald-400">Active</span>
        </div>
      </div>
    </div>
  );
}