-- Invocations and allowance uses (TASK-006 proposal §5, slice 006b). Invocation
-- kind and allowance kind are Go-validated vocabularies; legality and the limit
-- arithmetic are Go's, integrity is SQL's. Re-run on every start, so every
-- statement is idempotent and no existing table is altered.
CREATE TABLE IF NOT EXISTS implementation_invocations (
    run_id TEXT NOT NULL REFERENCES implementation_runs(id),
    invocation_id TEXT NOT NULL,         -- opaque stable ID; the attempt ID for kind 'implementer'
    kind TEXT NOT NULL,                  -- Go-validated: planning | implementer | evaluation
    gate TEXT,                           -- evaluation only: canonical gate key
    started_version INTEGER NOT NULL, started_at TEXT NOT NULL,
    deadline_at TEXT NOT NULL,           -- min(started_at + phase limit, run deadline); never updated
    PRIMARY KEY (run_id, invocation_id));

CREATE TABLE IF NOT EXISTS implementation_allowance_uses (
    run_id TEXT NOT NULL REFERENCES implementation_runs(id),
    allowance TEXT NOT NULL,             -- Go-validated: planning_attempt | evaluation_retry (013 may add kinds)
    scope_key TEXT NOT NULL,             -- '' run-wide, or the gate key
    ordinal INTEGER NOT NULL CHECK (ordinal >= 1),
    use_id TEXT NOT NULL,                -- invocation ID
    used_version INTEGER NOT NULL,
    PRIMARY KEY (run_id, allowance, scope_key, ordinal),
    UNIQUE (run_id, allowance, scope_key, use_id));

-- A terminal run takes no invocation and no allowance use.
CREATE TRIGGER IF NOT EXISTS implementation_invocations_terminal
BEFORE INSERT ON implementation_invocations
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run takes no invocations');
END;

CREATE TRIGGER IF NOT EXISTS implementation_allowance_uses_terminal
BEFORE INSERT ON implementation_allowance_uses
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run takes no allowance uses');
END;

-- Invocations and allowance uses are append-only, so crash and retry cannot
-- reset an allowance or a stored deadline.
CREATE TRIGGER IF NOT EXISTS implementation_invocations_no_update
BEFORE UPDATE ON implementation_invocations
BEGIN
    SELECT RAISE(ABORT, 'run invocations are append-only');
END;

CREATE TRIGGER IF NOT EXISTS implementation_invocations_no_delete
BEFORE DELETE ON implementation_invocations
BEGIN
    SELECT RAISE(ABORT, 'run invocations are append-only');
END;

CREATE TRIGGER IF NOT EXISTS implementation_allowance_uses_no_update
BEFORE UPDATE ON implementation_allowance_uses
BEGIN
    SELECT RAISE(ABORT, 'run allowance uses are append-only');
END;

CREATE TRIGGER IF NOT EXISTS implementation_allowance_uses_no_delete
BEFORE DELETE ON implementation_allowance_uses
BEGIN
    SELECT RAISE(ABORT, 'run allowance uses are append-only');
END;
