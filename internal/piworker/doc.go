// Package piworker runs the Node.js Pi Durable worker in the repository's
// worker/ directory for one role invocation. The worker's toolchain is pinned:
// Node.js (worker/.node-version), its npm packages (worker/package.json) and
// its lockfile (worker/package-lock.json, hash in testdata/worker-lock.sha256).
// Changing any of them is a dependency change that needs the user's approval.
//
// A Supervisor starts one worker process per invocation (TASK-009 proposal
// §3–§4): it owns the invocation's storage directory through owner.lock and
// binding.json, gives the worker an allowlisted environment and its own
// process group, and talks to it over stdin/stdout with the strict schema v1
// codec in protocol.go. Each grant answering a worker's reserve is sent from
// inside Meter.Call (the repository's paid-call boundary; proposal §7), so it
// follows the committed reservation; a deny (unpriced model, no meter, or a
// reservation Call refused) is sent without one. A settle is settled known
// only for a provider-billed cost. The worker is trusted to reserve before
// each model request and to report its settle truthfully: this package
// enforces neither (proposal §7.5, D7), and paid execution stays blocked.
//
// The worker keeps its conversation in Pi Durable's own storage (pi.sqlite in
// the storage directory). It reports attached once a start's submission
// exists (the start's operation ID is Pi's requestId, so a repeated start
// finds the same submission), completion phases, and aborted after an abort
// that includes owned background work. Phases are observations: workers
// report, they never decide acceptance, and nothing in this package derives a
// run decision from them. A worker that cannot open its storage ends with the
// value VerdictUnsafeRecovery, which changes no run state.
package piworker
