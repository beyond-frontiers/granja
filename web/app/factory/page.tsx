"use client";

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
    </main>
  );
}
