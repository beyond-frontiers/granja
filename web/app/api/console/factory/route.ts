import { operatorRead } from "@/lib/operator";

export const dynamic = "force-dynamic";

export function GET() {
  return operatorRead("factory");
}
