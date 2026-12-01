"use client";

import React, { useState } from "react";
import { Terminal, ArrowRight, Loader2 } from "lucide-react";
import { apiFetch } from "@/lib/api";
import { useAuth } from "@/lib/auth-context";
import { User } from "@/types";

export default function LoginPage() {
  const [mode, setMode] = useState<"login" | "register">("register");
  const [fullName, setFullName] = useState("Yash Bansal");
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const { loginWithToken } = useAuth();

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    setSubmitting(true);
    try {
      const endpoint = mode === "register" ? "/auth/register" : "/auth/login";
      const body =
        mode === "register"
          ? { full_name: fullName, email, password }
          : { email, password };
      const res = await apiFetch<{ access_token: string; user: User }>(
        endpoint,
        {
          method: "POST",
          body: JSON.stringify(body),
        },
      );
      loginWithToken(res.access_token, res.user);
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : "Authentication failed.");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="min-h-screen bg-obsidian flex items-center justify-center p-4">
      <div className="w-full max-w-md rounded-2xl border border-borderSubtle bg-surface p-8 space-y-6">
        <div className="flex items-center gap-3">
          <div className="w-10 h-10 rounded-xl bg-ocean-500/10 border border-ocean-500/30 flex items-center justify-center text-ocean-400">
            <Terminal className="w-5 h-5" />
          </div>
          <div>
            <h1 className="text-lg font-semibold text-slate-100">JobSprint</h1>
            <p className="text-xs text-slate-400">
              Autonomous AI Job Search &amp; Application Agent
            </p>
          </div>
        </div>

        <div className="grid grid-cols-2 gap-1 p-1 rounded-lg bg-elevated border border-borderSubtle text-xs">
          <button
            type="button"
            onClick={() => setMode("register")}
            className={`py-2 rounded-md font-medium transition-colors ${
              mode === "register"
                ? "bg-surface text-ocean-400 border border-borderSubtle"
                : "text-slate-400"
            }`}
          >
            Create Account
          </button>
          <button
            type="button"
            onClick={() => setMode("login")}
            className={`py-2 rounded-md font-medium transition-colors ${
              mode === "login"
                ? "bg-surface text-ocean-400 border border-borderSubtle"
                : "text-slate-400"
            }`}
          >
            Sign In
          </button>
        </div>

        <form onSubmit={handleSubmit} className="space-y-4">
          {mode === "register" && (
            <div>
              <label className="block text-xs text-slate-400 mb-1">
                Full Name
              </label>
              <input
                type="text"
                required
                value={fullName}
                onChange={(e) => setFullName(e.target.value)}
                className="w-full rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 text-sm text-slate-100"
              />
            </div>
          )}

          <div>
            <label className="block text-xs text-slate-400 mb-1">
              Email Address
            </label>
            <input
              type="email"
              required
              value={email}
              onChange={(e) => setEmail(e.target.value)}
              placeholder="yash@example.com"
              className="w-full rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 text-sm text-slate-100"
            />
          </div>

          <div>
            <label className="block text-xs text-slate-400 mb-1">
              Password (min 8 chars)
            </label>
            <input
              type="password"
              required
              minLength={8}
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              className="w-full rounded-lg bg-elevated border border-borderSubtle px-3 py-2.5 text-sm text-slate-100"
            />
          </div>

          {error && (
            <div className="p-3 rounded-lg bg-red-950/50 border border-red-800/60 text-xs text-red-300">
              {error}
            </div>
          )}

          <button
            type="submit"
            disabled={submitting}
            className="w-full flex items-center justify-center gap-2 py-2.5 rounded-lg bg-ocean-600 hover:bg-ocean-500 text-white text-sm font-medium transition-colors"
          >
            {submitting ? (
              <Loader2 className="w-4 h-4 animate-spin" />
            ) : (
              <ArrowRight className="w-4 h-4" />
            )}
            <span>
              {mode === "register"
                ? "Initialize Candidate Workspace"
                : "Sign In"}
            </span>
          </button>
        </form>
      </div>
    </div>
  );
}
