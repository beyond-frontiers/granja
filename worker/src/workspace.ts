import { execFile } from "node:child_process";
import { promisify } from "node:util";

const run = promisify(execFile);

export async function git(workspace: string, args: string[], env: Record<string, string> = {}): Promise<string> {
  const { stdout } = await run("git", ["-C", workspace, ...args], { env: { ...process.env, GIT_CONFIG_NOSYSTEM: "1", ...env } });
  return stdout.trim();
}

export function workTip(workspace: string): Promise<string> {
  return git(workspace, ["rev-parse", "--verify", "refs/heads/work"]);
}
