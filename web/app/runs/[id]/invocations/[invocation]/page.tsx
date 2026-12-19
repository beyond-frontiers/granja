"use client";

import Link from "next/link";

import { Connection } from "@/components/console/Connection";
import { Invocation, type InvocationDetail } from "@/components/console/Invocation";
import { useConsole } from "@/hooks/useConsole";

export default function InvocationPage({ params }: { params: { id: string; invocation: string } }) {
  const path = `runs/${encodeURIComponent(params.id)}/invocations/${encodeURIComponent(params.invocation)}`;
  const { data, status, fetchedAt } = useConsole<InvocationDetail>(path);
  return (
    <main className="mx-auto max-w-6xl space-y-4 p-5">
      <nav aria-label="Console" className="flex gap-4">
        <Link href="/factory" className="text-blue-300 underline">Factory</Link>
        <Link href="/runs" className="text-blue-300 underline">Runs</Link>
        <Link href={`/runs/${encodeURIComponent(params.id)}`} className="text-blue-300 underline">Run {params.id}</Link>
      </nav>
      <h1 className="break-all text-2xl font-semibold">Invocation {params.invocation}</h1>
      <Connection status={status} fetchedAt={fetchedAt} />
      {data && <Invocation detail={data} />}
    </main>
  );
}
