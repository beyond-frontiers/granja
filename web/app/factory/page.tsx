"use client";

import Link from "next/link";

import { Connection } from "@/components/console/Connection";
import { Factory, type FactoryView } from "@/components/console/Factory";
import { useConsole } from "@/hooks/useConsole";

export default function FactoryPage() {
  const { status, fetchedAt, data } = useConsole<FactoryView>("factory");
  return (
    <main className="mx-auto max-w-6xl space-y-4 p-5">
      <h1 className="text-2xl font-semibold">Factory</h1>
      <Connection status={status} fetchedAt={fetchedAt} />
      {data && <Factory view={data} />}
      {/* After the factory content so the first Tab still reaches the first effect disclosure. */}
      <nav aria-label="Console" className="flex gap-4">
        <Link href="/factory" className="text-blue-300 underline">Factory</Link>
        <Link href="/runs" className="text-blue-300 underline">Runs</Link>
      </nav>
    </main>
  );
}
