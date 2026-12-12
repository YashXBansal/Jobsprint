"use client";

import React, { useCallback, useEffect, useRef } from "react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import {
  LayoutDashboard,
  Briefcase,
  Sparkles,
  CheckSquare,
  Kanban,
  FileText,
  UserCheck,
  Users,
  BarChart3,
  Settings,
  Terminal,
  X,
} from "lucide-react";

const NAV_ITEMS = [
  { href: "/dashboard", label: "Dashboard", icon: LayoutDashboard, phase: 1 },
  { href: "/profile", label: "Verified Profile", icon: UserCheck, phase: 1 },
  { href: "/resume-lab", label: "Resume Lab", icon: FileText, phase: 1 },
  { href: "/jobs", label: "Job Discovery", icon: Briefcase, phase: 2 },
  { href: "/matches", label: "AI Matches", icon: Sparkles, phase: 3 },
  {
    href: "/applications/queue",
    label: "Approval Queue",
    icon: CheckSquare,
    phase: 5,
  },
  {
    href: "/applications/tracker",
    label: "App Tracker",
    icon: Kanban,
    phase: 6,
  },
  { href: "/networking", label: "Networking", icon: Users, phase: 6 },
  { href: "/analytics", label: "Analytics", icon: BarChart3, phase: 6 },
  { href: "/settings", label: "Settings", icon: Settings, phase: 1 },
];

export interface SidebarProps {
  mobileOpen: boolean;
  onCloseMobile: () => void;
  returnFocusRef: React.RefObject<HTMLButtonElement>;
}

export function Sidebar({
  mobileOpen,
  onCloseMobile,
  returnFocusRef,
}: SidebarProps) {
  const pathname = usePathname();
  const drawerRef = useRef<HTMLDivElement>(null);
  const closeButtonRef = useRef<HTMLButtonElement>(null);

  const closeDrawerAndRestoreFocus = useCallback(() => {
    onCloseMobile();
    requestAnimationFrame(() => {
      returnFocusRef.current?.focus();
    });
  }, [onCloseMobile, returnFocusRef]);

  useEffect(() => {
    if (!mobileOpen) return;

    closeButtonRef.current?.focus();

    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        event.preventDefault();
        closeDrawerAndRestoreFocus();
        return;
      }

      if (event.key === "Tab" && drawerRef.current) {
        const focusable = drawerRef.current.querySelectorAll<HTMLElement>(
          'a[href], button:not([disabled]), [tabindex]:not([tabindex="-1"])',
        );
        if (focusable.length === 0) return;
        const first = focusable[0];
        const last = focusable[focusable.length - 1];

        if (event.shiftKey && document.activeElement === first) {
          event.preventDefault();
          last.focus();
        } else if (!event.shiftKey && document.activeElement === last) {
          event.preventDefault();
          first.focus();
        }
      }
    };

    document.addEventListener("keydown", handleKeyDown);
    return () => {
      document.removeEventListener("keydown", handleKeyDown);
    };
  }, [mobileOpen, closeDrawerAndRestoreFocus]);

  return (
    <>
      {/* Tablet (768–1023px: compact rail) & Desktop (1024px+: full sidebar) */}
      <aside
        aria-label="Primary navigation"
        className="hidden md:flex md:w-20 lg:w-64 shrink-0 border-r border-borderSubtle bg-surface flex-col justify-between sticky top-0 h-screen overflow-y-auto"
      >
        <div>
          <div className="h-16 px-4 lg:px-6 flex items-center justify-center lg:justify-start gap-3 border-b border-borderSubtle">
            <div
              title="JobSprint"
              className="h-8 w-8 shrink-0 rounded-lg bg-ocean-600/20 border border-ocean-500/40 flex items-center justify-center text-ocean-400"
            >
              <Terminal className="w-4 h-4" />
            </div>
            <div className="hidden lg:block min-w-0">
              <span className="font-semibold tracking-tight text-slate-100 block leading-none">
                JobSprint
              </span>
              <span className="text-[11px] text-slate-400">
                Autonomous Career Agent
              </span>
            </div>
          </div>

          <nav className="p-2.5 lg:p-3 space-y-1">
            {NAV_ITEMS.map((item) => {
              const Icon = item.icon;
              const active =
                pathname === item.href || pathname.startsWith(`${item.href}/`);
              return (
                <Link
                  key={item.href}
                  href={item.href}
                  title={item.label}
                  aria-label={item.label}
                  aria-current={active ? "page" : undefined}
                  className={`relative flex items-center justify-center lg:justify-between min-h-[44px] px-2.5 lg:px-3 py-2 rounded-lg text-sm transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 ${
                    active
                      ? "bg-ocean-500/10 text-ocean-400 border border-ocean-500/30 font-medium"
                      : "text-slate-400 hover:text-slate-100 hover:bg-elevated border border-transparent"
                  }`}
                >
                  {active && (
                    <span
                      aria-hidden="true"
                      className="lg:hidden absolute left-1 top-1/2 -translate-y-1/2 w-1 h-4 rounded-full bg-ocean-400"
                    />
                  )}
                  <span className="flex items-center gap-3 min-w-0">
                    <Icon className="w-4 h-4 shrink-0" />
                    <span className="hidden lg:inline truncate">
                      {item.label}
                    </span>
                  </span>
                  {item.phase > 1 && (
                    <span className="hidden lg:inline text-[10px] uppercase tracking-wider px-1.5 py-0.5 rounded bg-elevated text-slate-500 border border-borderSubtle shrink-0">
                      P{item.phase}
                    </span>
                  )}
                </Link>
              );
            })}
          </nav>
        </div>

        <div className="p-2.5 lg:p-3">
          {/* Tablet compact phase pill */}
          <div
            title="System Build: Phase 2 In Progress"
            className="lg:hidden py-2 rounded-lg bg-elevated border border-borderSubtle text-center"
          >
            <span className="text-[11px] font-semibold text-ocean-400">P2</span>
          </div>

          {/* Desktop full build status card */}
          <div className="hidden lg:block p-4 rounded-lg bg-elevated border border-borderSubtle">
            <div className="flex items-center justify-between gap-2 text-xs text-slate-400 mb-1">
              <span>System Build</span>
              <span className="text-ocean-400 font-medium">
                Phase 2 In Progress
              </span>
            </div>
            <p className="text-[11px] text-slate-500 leading-relaxed">
              ATS ingestion and shared job catalogue are the current build
              focus.
            </p>
          </div>
        </div>
      </aside>

      {/* Mobile (360–767px): Accessible Slide-Out Navigation Drawer */}
      {mobileOpen && (
        <div className="fixed inset-0 z-50 md:hidden flex">
          {/* Backdrop */}
          <button
            type="button"
            aria-hidden="true"
            tabIndex={-1}
            onClick={closeDrawerAndRestoreFocus}
            className="fixed inset-0 z-0 w-full h-full border-0 p-0 bg-obsidian/80 backdrop-blur-xs cursor-default transition-opacity motion-reduce:transition-none"
          />

          {/* Drawer Panel */}
          <div
            ref={drawerRef}
            id="mobile-navigation-drawer"
            role="dialog"
            aria-modal="true"
            aria-label="Navigation menu"
            className="relative z-10 w-72 max-w-[85vw] h-full bg-surface border-r border-borderSubtle flex flex-col justify-between overflow-y-auto shadow-2xl"
          >
            <div>
              <div className="h-14 px-4 flex items-center justify-between gap-3 border-b border-borderSubtle">
                <div className="flex items-center gap-2.5 min-w-0">
                  <div className="h-8 w-8 shrink-0 rounded-lg bg-ocean-600/20 border border-ocean-500/40 flex items-center justify-center text-ocean-400">
                    <Terminal className="w-4 h-4" />
                  </div>
                  <div className="min-w-0">
                    <span className="font-semibold tracking-tight text-slate-100 block leading-none truncate">
                      JobSprint
                    </span>
                    <span className="text-[11px] text-slate-400 block truncate">
                      Autonomous Career Agent
                    </span>
                  </div>
                </div>

                <button
                  ref={closeButtonRef}
                  type="button"
                  onClick={closeDrawerAndRestoreFocus}
                  aria-label="Close navigation menu"
                  className="h-11 w-11 shrink-0 rounded-lg bg-elevated hover:bg-slate-800 border border-borderSubtle flex items-center justify-center text-slate-300 transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400"
                >
                  <X className="w-4 h-4" />
                </button>
              </div>

              <nav
                aria-label="Mobile primary navigation"
                className="p-3 space-y-1"
              >
                {NAV_ITEMS.map((item) => {
                  const Icon = item.icon;
                  const active =
                    pathname === item.href ||
                    pathname.startsWith(`${item.href}/`);
                  return (
                    <Link
                      key={item.href}
                      href={item.href}
                      onClick={closeDrawerAndRestoreFocus}
                      aria-current={active ? "page" : undefined}
                      className={`flex items-center justify-between min-h-[44px] px-3 py-2.5 rounded-lg text-sm transition-colors motion-reduce:transition-none focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ocean-400 ${
                        active
                          ? "bg-ocean-500/10 text-ocean-400 border border-ocean-500/30 font-medium"
                          : "text-slate-400 hover:text-slate-100 hover:bg-elevated border border-transparent"
                      }`}
                    >
                      <span className="flex items-center gap-3 min-w-0">
                        <Icon className="w-4 h-4 shrink-0" />
                        <span className="truncate">{item.label}</span>
                      </span>
                      {item.phase > 1 && (
                        <span className="text-[10px] uppercase tracking-wider px-1.5 py-0.5 rounded bg-elevated text-slate-500 border border-borderSubtle shrink-0">
                          P{item.phase}
                        </span>
                      )}
                    </Link>
                  );
                })}
              </nav>
            </div>

            <div className="p-4 m-3 rounded-lg bg-elevated border border-borderSubtle">
              <div className="flex items-center justify-between gap-2 text-xs text-slate-400 mb-1">
                <span>System Build</span>
                <span className="text-ocean-400 font-medium">
                  Phase 2 In Progress
                </span>
              </div>
              <p className="text-[11px] text-slate-500 leading-relaxed">
                ATS ingestion and shared job catalogue are the current build
                focus.
              </p>
            </div>
          </div>
        </div>
      )}
    </>
  );
}
