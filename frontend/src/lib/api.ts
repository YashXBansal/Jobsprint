const API_BASE =
  process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/api/v1";

export type ApiErrorKind = "http" | "network";

/**
 * Typed API failure. Extends Error so existing `err instanceof Error` and
 * message-based handling continue to work. Callers that need status/kind can
 * use `isApiError`.
 */
export class ApiError extends Error {
  readonly status: number | null;
  readonly kind: ApiErrorKind;

  constructor(
    message: string,
    options: { kind: ApiErrorKind; status?: number | null },
  ) {
    super(message);
    this.name = "ApiError";
    this.kind = options.kind;
    this.status = options.status ?? null;
  }
}

export function isApiError(err: unknown): err is ApiError {
  return err instanceof ApiError;
}

export function getStoredToken(): string | null {
  if (typeof window === "undefined") return null;
  return localStorage.getItem("jobsprint_token");
}

export function setStoredToken(token: string | null): void {
  if (typeof window === "undefined") return;
  if (token) {
    localStorage.setItem("jobsprint_token", token);
  } else {
    localStorage.removeItem("jobsprint_token");
  }
}

function formatErrorDetail(detail: unknown, fallback: string): string {
  if (typeof detail === "string") {
    const trimmed = detail.trim();
    return trimmed || fallback;
  }

  if (Array.isArray(detail)) {
    const parts = detail
      .map((item) => {
        if (typeof item === "string") {
          return item.trim();
        }
        if (item && typeof item === "object") {
          const record = item as Record<string, unknown>;
          const msg = typeof record.msg === "string" ? record.msg.trim() : "";
          const loc = Array.isArray(record.loc)
            ? record.loc
                .filter(
                  (part): part is string | number =>
                    typeof part === "string" || typeof part === "number",
                )
                .map(String)
                .filter((part) => part !== "body")
                .join(".")
            : "";
          if (msg && loc) {
            return `${loc}: ${msg}`;
          }
          if (msg) {
            return msg;
          }
          try {
            return JSON.stringify(item);
          } catch {
            return "";
          }
        }
        return "";
      })
      .filter(Boolean);
    return parts.length > 0 ? parts.join("; ") : fallback;
  }

  if (detail && typeof detail === "object") {
    const record = detail as Record<string, unknown>;
    if (typeof record.message === "string" && record.message.trim()) {
      return record.message.trim();
    }
    if (typeof record.detail === "string" && record.detail.trim()) {
      return record.detail.trim();
    }
    try {
      const serialized = JSON.stringify(detail);
      return serialized && serialized !== "{}" ? serialized : fallback;
    } catch {
      return fallback;
    }
  }

  return fallback;
}

export async function apiFetch<T>(
  path: string,
  options: RequestInit = {},
): Promise<T> {
  const token = getStoredToken();
  const headers = new Headers(options.headers || {});
  if (token) {
    headers.set("Authorization", `Bearer ${token}`);
  }
  if (!(options.body instanceof FormData) && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }

  let response: Response;
  try {
    response = await fetch(`${API_BASE}${path}`, {
      ...options,
      headers,
      credentials: "include",
    });
  } catch {
    throw new ApiError("Unable to reach the server. Please try again.", {
      kind: "network",
      status: null,
    });
  }

  if (!response.ok) {
    const fallbackMessage = `Request failed (${response.status})`;
    let message = fallbackMessage;
    try {
      const errData = await response.json();
      if (errData && typeof errData === "object" && "detail" in errData) {
        message = formatErrorDetail(
          (errData as { detail?: unknown }).detail,
          fallbackMessage,
        );
      }
    } catch {
      // ignore json parse errors
    }
    throw new ApiError(message, {
      kind: "http",
      status: response.status,
    });
  }

  return response.json() as Promise<T>;
}

export { API_BASE };
