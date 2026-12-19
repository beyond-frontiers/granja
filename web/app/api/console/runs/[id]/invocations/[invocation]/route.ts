import { operatorRead } from "@/lib/operator";

export const dynamic = "force-dynamic";

export function GET(_request: Request, { params }: { params: { id: string; invocation: string } }) {
  return operatorRead(`runs/${encodeURIComponent(params.id)}/invocations/${encodeURIComponent(params.invocation)}`);
}
