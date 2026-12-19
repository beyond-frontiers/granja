"use client";

import Link from "next/link";

import { Connection } from "@/components/console/Connection";
import { FactsTable, panel } from "@/components/console/Factory";
import { useConsole } from "@/hooks/useConsole";

type RunList = {
  message: string;
  runs: { run_id: string; state: string; phase: string; project_id: string; version: number; updated_at: string; summary: string }[];
};

export default function RunsPage() {
  const { data, status, fetchedAt } = useConsole<RunList>("runs");
  return (
    <main className="mx-auto max-w-6xl space-y-4 p-5">
      <nav aria-label="Console">
        <Link href="/factory" className="text-blue-300 underline">Factory</Link>
      </nav>
      <h1 className="text-2xl font-semibold">Runs</h1>
      <Connection status={status} fetchedAt={fetchedAt} />
      {data && (
        <section id="runs" className={panel}>
          {data.message && <p id="runs-message">{data.message}</p>}
          {data.runs.length > 0 && (
            <FactsTable label="Runs" columns={["Run", "State", "Phase", "Project", "Version", "Updated", "Summary"]}
              rows={data.runs.map(run => ({
                key: run.run_id,
                cells: [
                  <Link key="run" href={`/runs/${encodeURIComponent(run.run_id)}`} className="text-blue-300 underline">{run.run_id}</Link>,
                  run.state, run.phase, run.project_id, String(run.version), run.updated_at, run.summary
                ]
              }))} />
          )}
        </section>
      )}
    </main>
  );
}
