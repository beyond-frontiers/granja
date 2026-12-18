"use client";

import Link from "next/link";

import { Connection } from "@/components/console/Connection";
import { useConsole } from "@/hooks/useConsole";

export default function RunPage({ params }: { params: { id: string } }) {
  const { data, status, fetchedAt } = useConsole<{ version: number }>(`runs/${encodeURIComponent(params.id)}`);
  return (
    <main className="mx-auto max-w-6xl space-y-4 p-5">
      <Link href="/factory" className="text-blue-300 underline">Factory</Link>
      <h1 className="break-all text-2xl font-semibold">Run {params.id}</h1>
      <Connection status={status} fetchedAt={fetchedAt} version={data?.version} />
    </main>
  );
}
