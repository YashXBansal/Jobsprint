"use client";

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

export function Sidebar() {
  const pathname = usePathname();

  return (
    <aside className="w-64 shrink-0 border-r border-borderSubtle bg-surface flex flex-col justify-between min-h-screen">
      <div>
        <div className="h-16 px-6 flex items-center gap-3 border-b border-borderSubtle">
          <div className="h-8 w-8 rounded-lg bg-ocean-600/20 border border-ocean-500/40 flex items-center justify-center text-ocean-400">
            <Terminal className="w-4 h-4" />
          </div>
          <div>
            <span className="font-semibold tracking-tight text-slate-100 block leading-none">
              JobSprint
            </span>
            <span className="text-[11px] text-slate-400">
              Autonomous Career Agent
            </span>
          </div>
        </div>

        <nav className="p-3 space-y-1">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const active =
              pathname === item.href || pathname.startsWith(`${item.href}/`);
            return (
              <Link
                key={item.href}
                href={item.href}
                className={`flex items-center justify-between px-3 py-2.5 rounded-lg text-sm transition-colors ${
                  active
                    ? "bg-ocean-500/10 text-ocean-400 border border-ocean-500/30 font-medium"
                    : "text-slate-400 hover:text-slate-100 hover:bg-elevated border border-transparent"
                }`}
              >
                <span className="flex items-center gap-3">
                  <Icon className="w-4 h-4" />
                  {item.label}
                </span>
                {item.phase > 1 && (
                  <span className="text-[10px] uppercase tracking-wider px-1.5 py-0.5 rounded bg-elevated text-slate-500 border border-borderSubtle">
                    P{item.phase}
                  </span>
                )}
              </Link>
            );
          })}
        </nav>
      </div>

      <div className="p-4 m-3 rounded-lg bg-elevated border border-borderSubtle">
        <div className="flex items-center justify-between text-xs text-slate-400 mb-1">
          <span>System Build</span>
          <span className="text-ocean-400 font-medium">Phase 1 Active</span>
        </div>
        <p className="text-[11px] text-slate-500 leading-relaxed">
          Master Resume Ingestion &amp; Verified Candidate Source of Truth
          operational.
        </p>
      </div>
    </aside>
  );
}
