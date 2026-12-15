"use client";

import React, {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useRef,
  useState,
} from "react";
import { useRouter, usePathname } from "next/navigation";
import { User } from "@/types";
import { apiFetch, getStoredToken, isApiError, setStoredToken } from "./api";
import { SessionUnavailablePanel } from "@/components/auth/SessionUnavailablePanel";

export type SessionStatus =
  | "checking"
  | "authenticated"
  | "unauthenticated"
  | "unavailable";

interface AuthContextValue {
  user: User | null;
  loading: boolean;
  sessionStatus: SessionStatus;
  sessionError: string | null;
  loginWithToken: (token: string, user: User) => void;
  logout: () => Promise<void>;
  refreshUser: () => Promise<void>;
}

type AuthLookupOutcome =
  | { kind: "no_token" }
  | { kind: "authenticated"; token: string; user: User }
  | { kind: "auth_rejected"; token: string }
  | { kind: "unavailable"; token: string; message: string };

type ApplyLookupOutcome = (
  outcome: AuthLookupOutcome,
  generation: number,
) => void;

const AuthContext = createContext<AuthContextValue | undefined>(undefined);

const SESSION_UNAVAILABLE_MESSAGE =
  "The server is temporarily unavailable. Your sign-in was not cleared. Retry when the connection is restored.";

function classifyAuthMeFailure(err: unknown, token: string): AuthLookupOutcome {
  // Only a confirmed HTTP 401 from /auth/me is authentication rejection.
  // Network failures, 403, 5xx, and other errors are session-unavailable.
  if (isApiError(err) && err.kind === "http" && err.status === 401) {
    return { kind: "auth_rejected", token };
  }

  return {
    kind: "unavailable",
    token,
    message: SESSION_UNAVAILABLE_MESSAGE,
  };
}

async function lookupAuthenticatedUser(): Promise<AuthLookupOutcome> {
  const token = getStoredToken();
  if (!token) {
    return { kind: "no_token" };
  }

  try {
    const me = await apiFetch<User>("/auth/me");
    return { kind: "authenticated", token, user: me };
  } catch (err: unknown) {
    return classifyAuthMeFailure(err, token);
  }
}

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [user, setUser] = useState<User | null>(null);
  const [loading, setLoading] = useState(true);
  const [sessionStatus, setSessionStatus] = useState<SessionStatus>("checking");
  const [sessionError, setSessionError] = useState<string | null>(null);
  const [retrying, setRetrying] = useState(false);
  const router = useRouter();
  const pathname = usePathname();
  const generationRef = useRef<number>(0);
  const applyLookupOutcomeRef = useRef<ApplyLookupOutcome>(() => {});

  const applyLookupOutcome = useCallback<ApplyLookupOutcome>(
    (outcome, generation) => {
      // 1) Same-tab staleness: ignore obsolete generations entirely.
      if (generationRef.current !== generation) {
        return;
      }

      const currentToken = getStoredToken();

      // 2) Cross-tab token consistency for every outcome.
      // Token-bound results must still match storage. no_token must still see
      // an empty store. If storage moved on, discard and revalidate (or sign out).
      if (outcome.kind === "no_token") {
        if (currentToken) {
          const revalidateGeneration = ++generationRef.current;
          setSessionStatus("checking");
          setSessionError(null);
          setLoading(true);
          setRetrying(false);
          void lookupAuthenticatedUser().then((nextOutcome) => {
            applyLookupOutcomeRef.current(nextOutcome, revalidateGeneration);
          });
          return;
        }
      } else if (outcome.token !== currentToken) {
        if (currentToken) {
          const revalidateGeneration = ++generationRef.current;
          setSessionStatus("checking");
          setSessionError(null);
          setLoading(true);
          setRetrying(false);
          void lookupAuthenticatedUser().then((nextOutcome) => {
            applyLookupOutcomeRef.current(nextOutcome, revalidateGeneration);
          });
          return;
        }
        // Storage cleared while this lookup was in flight.
        setUser(null);
        setSessionStatus("unauthenticated");
        setSessionError(null);
        setLoading(false);
        setRetrying(false);
        return;
      }

      if (outcome.kind === "authenticated") {
        setUser(outcome.user);
        setSessionStatus("authenticated");
        setSessionError(null);
        setLoading(false);
        setRetrying(false);
        return;
      }

      if (outcome.kind === "auth_rejected") {
        // Token still matches the rejected request: clear localStorage only.
        // Do NOT call POST /auth/logout (cookie race with a newer login).
        setStoredToken(null);
        setUser(null);
        setSessionStatus("unauthenticated");
        setSessionError(null);
        setLoading(false);
        setRetrying(false);
        return;
      }

      if (outcome.kind === "unavailable") {
        // Preserve token. Do not set user. Do not call logout.
        setUser(null);
        setSessionStatus("unavailable");
        setSessionError(outcome.message);
        setLoading(false);
        setRetrying(false);
        return;
      }

      // no_token (storage still empty)
      setUser(null);
      setSessionStatus("unauthenticated");
      setSessionError(null);
      setLoading(false);
      setRetrying(false);
    },
    [],
  );

  useEffect(() => {
    applyLookupOutcomeRef.current = applyLookupOutcome;
  }, [applyLookupOutcome]);

  const refreshUser = useCallback(async (): Promise<void> => {
    const generation = ++generationRef.current;
    setRetrying(true);
    setLoading(true);

    // UI during retry depends on prior status:
    // - unavailable: keep unavailable panel (Retry disabled via retrying/loading)
    // - unauthenticated with a token to revalidate: show checking gate
    // - authenticated: keep rendering protected children
    const token = getStoredToken();
    if (sessionStatus === "unauthenticated" && token) {
      setSessionStatus("checking");
      setSessionError(null);
    }

    const outcome = await lookupAuthenticatedUser();
    applyLookupOutcome(outcome, generation);
  }, [applyLookupOutcome, sessionStatus]);

  useEffect(() => {
    let mounted = true;
    const generation = ++generationRef.current;

    void lookupAuthenticatedUser().then((outcome) => {
      if (!mounted) {
        return;
      }
      applyLookupOutcome(outcome, generation);
    });

    return () => {
      mounted = false;
    };
  }, [applyLookupOutcome]);

  useEffect(() => {
    if (loading) return;
    if (sessionStatus === "unavailable") return;
    if (sessionStatus === "checking") return;
    if (!user && pathname !== "/login") {
      router.push("/login");
    }
  }, [loading, user, pathname, router, sessionStatus]);

  const loginWithToken = (token: string, loggedInUser: User) => {
    generationRef.current += 1;
    setStoredToken(token);
    setUser(loggedInUser);
    setSessionStatus("authenticated");
    setSessionError(null);
    setLoading(false);
    setRetrying(false);
    if (!loggedInUser.onboarding_completed) {
      router.push("/onboarding");
    } else {
      router.push("/dashboard");
    }
  };

  const logout = async (): Promise<void> => {
    // User-initiated logout: clear local state immediately, then best-effort
    // server cookie clear. Network failure must not block local sign-out.
    generationRef.current += 1;
    setStoredToken(null);
    setUser(null);
    setSessionStatus("unauthenticated");
    setSessionError(null);
    setLoading(false);
    setRetrying(false);
    router.push("/login");
    try {
      await apiFetch("/auth/logout", { method: "POST" });
    } catch {
      // Backend unavailable: local session already cleared.
    }
  };

  const handleRetry = useCallback(() => {
    if (retrying || loading) return;
    void refreshUser();
  }, [retrying, loading, refreshUser]);

  // /login stays reachable. Protected routes never render children until
  // authentication is confirmed. Pathname is not changed on unavailable, so a
  // successful retry re-renders the original route.
  const isLoginRoute = pathname === "/login";

  let body: React.ReactNode;
  if (isLoginRoute) {
    body = children;
  } else if (sessionStatus === "authenticated") {
    body = children;
  } else if (sessionStatus === "checking") {
    body = (
      <div className="min-h-screen flex items-center justify-center bg-obsidian text-sm text-slate-400">
        Verifying session...
      </div>
    );
  } else if (sessionStatus === "unavailable") {
    body = (
      <SessionUnavailablePanel
        message={sessionError}
        retrying={retrying || loading}
        onRetry={handleRetry}
      />
    );
  } else {
    // unauthenticated on a protected route — do not render protected children
    body = (
      <div className="min-h-screen flex items-center justify-center bg-obsidian text-sm text-slate-400">
        Redirecting to sign in...
      </div>
    );
  }

  return (
    <AuthContext.Provider
      value={{
        user,
        loading,
        sessionStatus,
        sessionError,
        loginWithToken,
        logout,
        refreshUser,
      }}
    >
      {body}
    </AuthContext.Provider>
  );
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error("useAuth must be used inside AuthProvider");
  return ctx;
}
