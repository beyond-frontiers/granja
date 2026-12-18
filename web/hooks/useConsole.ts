"use client";

import { useQuery } from "@tanstack/react-query";

async function readConsole<T>(path: string, signal: AbortSignal) {
  const response = await fetch(`/api/console/${path}`, { cache: "no-store", signal });
  // A definitive denial replaces the snapshot. Only transient errors retain it.
  if (response.status === 401) return { status: "rejected" } as const;
  if (response.status === 404) return { status: "missing" } as const;
  if (response.status !== 200) throw new Error("operator API unavailable");
  const data: T = await response.json();
  return { status: "available", data } as const;
}

export function useConsole<T>(path: string) {
  const query = useQuery({
    queryKey: ["console", path],
    queryFn: ({ signal }) => readConsole<T>(path, signal),
    // Browser connectivity events do not indicate loopback availability.
    networkMode: "always",
    refetchInterval: 5_000,
    retry: false
  });
  const data = query.data?.status === "available" ? query.data.data : undefined;
  const status = query.isError ? "stale" : query.data?.status ?? "connecting";
  return { data, status, fetchedAt: data ? query.dataUpdatedAt : undefined } as const;
}
