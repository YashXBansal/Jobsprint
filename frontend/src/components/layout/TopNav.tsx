"use client";

import { useAuth } from "@/lib/auth-context";
import { LogOut, ShieldCheck } from "lucide-react";

export function TopNav() {
  const { user, logout } = useAuth();

  return (
    <header className="h-16 border-b border-borderSubtle bg-surface/80 backdrop-blur px-6 flex items-center justify-between">
      <div className="flex items-center gap-2 text-xs text-slate-400">
        <ShieldCheck className="w-4 h-4 text-ocean-400" />
        <span>Zero-Fabrication Guard Active • Assisted Approval Mode</span>
      </div>

      <div className="flex items-center gap-4">
        {user && (
          <div className="text-right">
            <div className="text-sm font-medium text-slate-100">{user.full_name}</div>
            <div className="text-xs text-slate-400">{user.email}</div>
          </div>
        )}
        <button
          onClick={logout}
          className="flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-xs font-medium text-slate-300 bg-elevated hover:bg-slate-800 border border-borderSubtle transition-colors"
        >
          <LogOut className="w-3.5 h-3.5" />
          Sign Out
        </button>
      </div>
    </header>
  );
}