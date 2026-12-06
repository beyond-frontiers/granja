-- Internal acceptance records only; no legacy task/worker scheduling references.
CREATE TABLE IF NOT EXISTS implementation_runs (
    id TEXT PRIMARY KEY NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued',
    request BLOB NOT NULL,
    request_digest TEXT NOT NULL,
    policy BLOB NOT NULL,
    policy_snapshot BLOB NOT NULL,
    limits BLOB NOT NULL,
    accepted_at TEXT NOT NULL,
    deadline TEXT NOT NULL,
    receipt BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS implementation_run_keys (
    caller_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    run_id TEXT NOT NULL UNIQUE REFERENCES implementation_runs(id),
    PRIMARY KEY (caller_id, idempotency_key)
);
