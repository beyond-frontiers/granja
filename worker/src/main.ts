// The worker process the Go supervisor (internal/piworker) starts for one
// invocation, with its storage directory as the only argument. It sends ready,
// checks each start's manifest against its digest (channel.ts), and runs the
// invocation's durable conversation (conversation.ts). Any input it cannot
// accept ends it with a non-zero code, uninterpreted.
//
// It holds no model provider: paid execution is blocked (TASK-009 D7), so a
// run here ends unanswered (no_model) before any model request. A provider is
// added only with a Go-held gateway, in a later approved task; whatever is
// added goes through DurableRun, which meters every provider.
import { isAbsolute } from "node:path";
import { WorkerChannel } from "./channel.ts";
import { DurableRun } from "./conversation.ts";
import { InvalidManifest, parseManifest } from "./manifest.ts";

const storageDir = process.argv[2] ?? "";
const channel = new WorkerChannel();
const run = new DurableRun(channel, { storageDir, providers: [], meter: channel });

channel.serve({
  start: (manifest, start) => {
    if (!isAbsolute(storageDir)) return channel.fatal("internal", "the worker has no absolute storage directory argument");
    try {
      run.start(parseManifest(manifest), start.operationId, start.invocationId);
    } catch (error) {
      if (!(error instanceof InvalidManifest)) throw error;
      channel.fatal("internal", `the manifest cannot run: ${error.message}`);
    }
  },
  abort: () => run.abort(),
  close: () => run.close(),
});
