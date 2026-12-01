import React from "react";
import { LucideIcon } from "lucide-react";

interface EmptyStateProps {
  icon: LucideIcon;
  title: string;
  description: string;
  phaseBadge?: string;
  action?: React.ReactNode;
}

export function EmptyState({ icon: Icon, title, description, phaseBadge, action }: EmptyStateProps) {
  return (
    <div className="rounded-xl border border-borderSubtle bg-surface p-10 text-center flex flex-col items-center justify-center max-w-xl mx-auto my-8">
      <div className="w-12 h-12 rounded-xl bg-elevated border border-borderSubtle flex items-center justify-center text-ocean-400 mb-4">
        <Icon className="w-6 h-6" />
      </div>
      {phaseBadge && (
        <span className="text-[11px] font-medium uppercase tracking-wider px-2.5 py-0.5 rounded-full bg-ocean-500/10 text-ocean-400 border border-ocean-500/30 mb-3">
          {phaseBadge}
        </span>
      )}
      <h3 className="text-lg font-semibold text-slate-100 mb-2">{title}</h3>
      <p className="text-sm text-slate-400 leading-relaxed mb-6">{description}</p>
      {action}
    </div>
  );
}