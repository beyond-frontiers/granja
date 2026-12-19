"use client";

import Link from "next/link";

import { Connection } from "@/components/console/Connection";
import { Run, type RunDetail } from "@/components/console/Run";
import { useConsole } from "@/hooks/useConsole";

export default function RunPage({ params }: { params: { id: string } }) {
  const { data, status, fetchedAt } = useConsole<RunDetail>(`runs/${encodeURIComponent(params.id)}`);
  return (
    <main className="mx-auto max-w-6xl space-y-4 p-5">
      <nav aria-label="Console" className="flex gap-4">
        <Link href="/factory" className="text-blue-300 underline">Factory</Link>
        <Link href="/runs" className="text-blue-300 underline">Runs</Link>
      </nav>
      <h1 className="break-all text-2xl font-semibold">Run {params.id}</h1>
      <Connection status={status} fetchedAt={fetchedAt} version={data?.version} />
      {data && <Run run={data} />}
    </main>
  );
}
