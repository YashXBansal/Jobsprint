"use client";

import React from "react";
import { useAuth } from "@/lib/auth-context";
import { LogOut, Menu, ShieldCheck, Terminal } from "lucide-react";

export interface TopNavProps {
  mobileNavOpen: boolean;
  onOpenMobileNav: () => void;
  menuButtonRef: React.RefObject<HTMLButtonElement>;
}

export function TopNav({
  mobileNavOpen,
  onOpenMobileNav,
  menuButtonRef,
}: TopNavProps) {
  const { user, logout } = useAuth();

  return (
    <header className="sticky top-0 z-30 h-14 sm:h-16 border-b border-borderSubtle bg-surface/90 backdrop-blur px-3 sm:px-6 flex items-center justify-between gap-2 sm:gap-3">
      {/* Mobile (< 768px): Hamburger Trigger & Compact Brand */}
      <div className="flex items-center gap-2 md:hidden min-w-0">
        <button
          ref={menuButtonRef}
          type="button"
          onClick={onOpenMobileNav}
          aria-label="Open navigation menu"
          aria-expanded={mobileNavOpen}
          aria-controls="mobile-navigation-drawer"
          className="h-11 w-11 shrink-0 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle flex items-center justify-center text-slate-200 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
        >
          <Menu className="w-4 h-4" />
        </button>

        <div className="flex items-center gap-2 min-w-0">
          <div className="h-7 w-7 shrink-0 rounded-md bg-ocean-600/20 border border-ocean-500/40 flex items-center justify-center text-ocean-400">
            <Terminal className="w-3.5 h-3.5" />
          </div>
          <span className="font-semibold text-sm tracking-tight text-slate-100 truncate">
            JobSprint
          </span>
        </div>
      </div>

      {/* Tablet & Desktop (>= 768px): Operational Guard Status */}
      <div className="hidden md:flex items-center gap-2 text-xs text-slate-400 min-w-0">
        <ShieldCheck className="w-4 h-4 text-ocean-400 shrink-0" />
        <span className="truncate">
          Zero-Fabrication Guard Active • Assisted Approval Mode
        </span>
      </div>

      {/* User Identity & Sign Out */}
      <div className="flex items-center gap-2 sm:gap-4 shrink-0">
        {user && (
          <div className="text-right min-w-0">
            <div className="text-xs sm:text-sm font-medium text-slate-100 truncate max-w-[80px] sm:max-w-[180px] lg:max-w-[240px]">
              {user.full_name}
            </div>
            <div className="hidden sm:block text-xs text-slate-400 truncate max-w-[180px] lg:max-w-[260px]">
              {user.email}
            </div>
          </div>
        )}
        <button
          type="button"
          onClick={logout}
          className="inline-flex items-center justify-center gap-1.5 min-h-[44px] min-w-[44px] px-2.5 sm:px-3 py-2 rounded-lg text-xs font-medium text-slate-300 bg-elevated hover:bg-slate-800 border border-borderSubtle transition-colors motion-reduce:transition-none whitespace-nowrap focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
        >
          <LogOut className="w-3.5 h-3.5 shrink-0" />
          <span>Sign Out</span>
        </button>
      </div>
    </header>
  );
}
