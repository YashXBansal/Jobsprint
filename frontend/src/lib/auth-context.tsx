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
import { apiFetch, getStoredToken, setStoredToken } from "./api";

interface AuthContextValue {
  user: User | null;
  loading: boolean;
  loginWithToken: (token: string, user: User) => void;
  logout: () => Promise<void>;
  refreshUser: () => Promise<void>;
}

interface AuthLookupResult {
  token: string | null;
  user: User | null;
  failed: boolean;
}

const AuthContext = createContext<AuthContextValue | undefined>(undefined);

async function lookupAuthenticatedUser(): Promise<AuthLookupResult> {
  const token = getStoredToken();
  if (!token) {
    return { token: null, user: null, failed: false };
  }

  try {
    const me = await apiFetch<User>("/auth/me");
    return { token, user: me, failed: false };
  } catch {
    return { token, user: null, failed: true };
  }
}

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [user, setUser] = useState<User | null>(null);
  const [loading, setLoading] = useState(true);
  const router = useRouter();
  const pathname = usePathname();
  const generationRef = useRef<number>(0);

  const applyLookupResult = useCallback(
    (result: AuthLookupResult, generation: number) => {
      if (generationRef.current !== generation) {
        return;
      }

      if (result.failed && result.token && getStoredToken() === result.token) {
        setStoredToken(null);
      }

      setUser(result.user);
      setLoading(false);
    },
    [],
  );

  const refreshUser = useCallback(async (): Promise<void> => {
    const generation = ++generationRef.current;
    const result = await lookupAuthenticatedUser();
    applyLookupResult(result, generation);
  }, [applyLookupResult]);

  useEffect(() => {
    let mounted = true;
    const generation = ++generationRef.current;

    void lookupAuthenticatedUser().then((result) => {
      if (!mounted) {
        return;
      }
      applyLookupResult(result, generation);
    });

    return () => {
      mounted = false;
    };
  }, [applyLookupResult]);

  useEffect(() => {
    if (!loading && !user && pathname !== "/login") {
      router.push("/login");
    }
  }, [loading, user, pathname, router]);

  const loginWithToken = (token: string, loggedInUser: User) => {
    generationRef.current += 1;
    setStoredToken(token);
    setUser(loggedInUser);
    setLoading(false);
    if (!loggedInUser.onboarding_completed) {
      router.push("/onboarding");
    } else {
      router.push("/dashboard");
    }
  };

  const logout = async (): Promise<void> => {
    const logoutPromise = apiFetch("/auth/logout", { method: "POST" }).catch(
      () => {
        // ignore network failure during logout
      },
    );
    generationRef.current += 1;
    setStoredToken(null);
    setUser(null);
    setLoading(false);
    router.push("/login");
    await logoutPromise;
  };

  return (
    <AuthContext.Provider
      value={{ user, loading, loginWithToken, logout, refreshUser }}
    >
      {children}
    </AuthContext.Provider>
  );
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error("useAuth must be used inside AuthProvider");
  return ctx;
}
