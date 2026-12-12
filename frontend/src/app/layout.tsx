import type { Metadata } from "next";
import "./globals.css";
import { AuthProvider } from "@/lib/auth-context";

export const metadata: Metadata = {
  title: "JobSprint — Autonomous AI Job Search & Application Agent",
  description:
    "Personal AI job discovery, suitability evaluation, resume tailoring, and assisted application platform.",
};

export default function RootLayout({
  children,
}: {
  children: React.ReactNode;
}) {
  return (
    // Suppress the root attribute mismatch caused by an externally injected
    // browser/runtime attribute before React hydrates the document.
    <html lang="en" className="dark" suppressHydrationWarning>
      <body className="min-h-screen bg-obsidian text-slate-100 antialiased">
        <AuthProvider>{children}</AuthProvider>
      </body>
    </html>
  );
}
