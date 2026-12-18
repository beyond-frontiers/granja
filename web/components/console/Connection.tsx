"use client";

import { useEffect, useState } from "react";

import type { useConsole } from "@/hooks/useConsole";

const labels = {
  connecting: "connecting…",
  available: "available",
  stale: "stale — operator API unavailable; run outcome unknown while disconnected",
  rejected: "console credential rejected (configuration)",
  missing: "not available"
};

type Props = Pick<ReturnType<typeof useConsole>, "status" | "fetchedAt"> & { version?: number };

export function Connection({ status, fetchedAt, version }: Props) {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 1_000);
    return () => clearInterval(timer);
  }, []);

  return (
    <section className="rounded-lg border border-app-border bg-app-panel p-4">
      <p role="status" className={status === "stale" ? "border-l-4 border-amber-300 bg-amber-950 p-3 text-amber-200" : ""}>
        {labels[status]}
      </p>
      {fetchedAt !== undefined && (
        <p className="mt-2 text-sm text-app-muted">
          {version !== undefined && `Snapshot version ${version} · `}
          fetched {Math.max(0, Math.floor((now - fetchedAt) / 1_000))} seconds ago
        </p>
      )}
    </section>
  );
}
