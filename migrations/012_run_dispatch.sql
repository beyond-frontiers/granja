-- Dispatch claims and effect intents (TASK-007 proposal §2, §3, §4a, §6; slice
-- 007b). A claim is one dispatcher owner's fenced right to drive one begun
-- invocation; an effect is one external operation on an invocation (its start
-- or its abort), recorded before the connector call. States, kinds, end causes
-- and observations are Go-validated vocabularies; legality and the capacity
-- arithmetic are Go's, integrity is SQL's. Only 001–009 objects are referenced,
-- so this file also applies to a database without 010 and 011. Re-run on every
-- start, so every statement is idempotent and no existing table is altered.
CREATE TABLE IF NOT EXISTS implementation_claims (
    claim_id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES implementation_runs(id),
    invocation_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch >= 1),   -- the fencing token: 1 at Claim, +1 per takeover
    owner TEXT NOT NULL,                         -- the dispatcher instance ID; not a credential
    state TEXT NOT NULL,                         -- Go-validated: active | ended | revoked
    end_cause TEXT,                              -- Go-validated: aborted | start_failed | process_ended | taken_over | run_stopped
    claimed_at TEXT NOT NULL, renewed_at TEXT, lease_expires_at TEXT NOT NULL,
    claimed_version INTEGER NOT NULL, ended_version INTEGER,
    FOREIGN KEY (run_id, invocation_id) REFERENCES implementation_invocations(run_id, invocation_id),
    UNIQUE (run_id, invocation_id, epoch));

-- Serial work within a run: at most one active claim per run. A schema backstop;
-- Go refuses a second claim first (ErrRunBusy).
CREATE UNIQUE INDEX IF NOT EXISTS implementation_claims_one_active
    ON implementation_claims (run_id) WHERE state = 'active';

CREATE TABLE IF NOT EXISTS implementation_effects (
    operation_id TEXT PRIMARY KEY NOT NULL,      -- server-generated; the connector's idempotency key
    run_id TEXT NOT NULL REFERENCES implementation_runs(id),
    invocation_id TEXT NOT NULL,
    claim_id TEXT NOT NULL REFERENCES implementation_claims(claim_id), -- the claim that created the intent; provenance, never a fence
    kind TEXT NOT NULL,                          -- Go-validated: start | abort
    manifest_sha256 TEXT,                        -- start only
    state TEXT NOT NULL,                         -- Go-validated: intended | dispatched | succeeded | failed | cancelled | unknown
    connector TEXT NOT NULL,                     -- the bound connector; an abort copies its start's
    workspace_ref TEXT,                          -- start only; opaque
    environment_ref TEXT,                        -- connector-assigned ID, written only in the outcome commit
    intended_version INTEGER NOT NULL, dispatched_at TEXT, outcome_at TEXT,
    outcome_version INTEGER,                     -- the outcome commit's run version; NULL for a stopped run's abort outcome (RecordShutdown writes no version)
    outcome_detail TEXT,                         -- Go-validated: the event that produced the outcome: running | exited | refused | gone | indeterminate | cancel; not connector diagnostics
    FOREIGN KEY (run_id, invocation_id) REFERENCES implementation_invocations(run_id, invocation_id),
    UNIQUE (run_id, invocation_id, kind));

-- Duplicate-key guards, as 010 does for the 005–008 tables: REPLACE and INSERT
-- OR REPLACE would otherwise delete the row they collide with without firing a
-- delete trigger. Each raises the text SQLite gives a plain INSERT for its
-- constraint. An insert that names no rowid sees NEW.rowid = -1 and passes.
CREATE TRIGGER IF NOT EXISTS implementation_claims_rowid_once
BEFORE INSERT ON implementation_claims
WHEN EXISTS (SELECT 1 FROM implementation_claims WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_claims.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_claims_claim_once
BEFORE INSERT ON implementation_claims
WHEN EXISTS (SELECT 1 FROM implementation_claims WHERE claim_id = NEW.claim_id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_claims.claim_id');
END;

CREATE TRIGGER IF NOT EXISTS implementation_claims_epoch_once
BEFORE INSERT ON implementation_claims
WHEN EXISTS (SELECT 1 FROM implementation_claims
    WHERE run_id = NEW.run_id AND invocation_id = NEW.invocation_id AND epoch = NEW.epoch)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_claims.run_id, implementation_claims.invocation_id, implementation_claims.epoch');
END;

-- The partial index implementation_claims_one_active: a second active claim would
-- otherwise replace the run's current one.
CREATE TRIGGER IF NOT EXISTS implementation_claims_one_active_once
BEFORE INSERT ON implementation_claims
WHEN NEW.state = 'active' AND EXISTS (SELECT 1 FROM implementation_claims
    WHERE run_id = NEW.run_id AND state = 'active')
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_claims.run_id');
END;

-- A terminal run takes no claim. Its claims were revoked by the stop's commit,
-- before its control row became terminal.
CREATE TRIGGER IF NOT EXISTS implementation_claims_terminal_insert
BEFORE INSERT ON implementation_claims
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run takes no claims');
END;

-- Renewal sets lease_expires_at and renewed_at; ending or revoking sets state,
-- end_cause and ended_version. Nothing else of a claim changes.
CREATE TRIGGER IF NOT EXISTS implementation_claims_key_immutable
BEFORE UPDATE ON implementation_claims
WHEN NEW.claim_id IS NOT OLD.claim_id OR NEW.run_id IS NOT OLD.run_id OR NEW.invocation_id IS NOT OLD.invocation_id
    OR NEW.epoch IS NOT OLD.epoch OR NEW.owner IS NOT OLD.owner OR NEW.claimed_at IS NOT OLD.claimed_at
    OR NEW.claimed_version IS NOT OLD.claimed_version OR NEW.rowid IS NOT OLD.rowid
BEGIN
    SELECT RAISE(ABORT, 'a claim keeps its claim_id, run_id, invocation_id, epoch, owner, claimed_at, claimed_version and rowid');
END;

-- Only an active claim changes, so an ended or revoked claim is frozen and no
-- claim becomes active by UPDATE.
CREATE TRIGGER IF NOT EXISTS implementation_claims_forward_only
BEFORE UPDATE ON implementation_claims
WHEN OLD.state <> 'active'
BEGIN
    SELECT RAISE(ABORT, 'an ended or revoked claim never changes');
END;

CREATE TRIGGER IF NOT EXISTS implementation_claims_terminal_update
BEFORE UPDATE ON implementation_claims
WHEN (SELECT state FROM implementation_run_control WHERE run_id = OLD.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed')
    OR (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run''s claims are immutable');
END;

CREATE TRIGGER IF NOT EXISTS implementation_claims_no_delete
BEFORE DELETE ON implementation_claims
BEGIN
    SELECT RAISE(ABORT, 'claims are never deleted');
END;

CREATE TRIGGER IF NOT EXISTS implementation_effects_rowid_once
BEFORE INSERT ON implementation_effects
WHEN EXISTS (SELECT 1 FROM implementation_effects WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_effects.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_effects_operation_once
BEFORE INSERT ON implementation_effects
WHEN EXISTS (SELECT 1 FROM implementation_effects WHERE operation_id = NEW.operation_id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_effects.operation_id');
END;

CREATE TRIGGER IF NOT EXISTS implementation_effects_kind_once
BEFORE INSERT ON implementation_effects
WHEN EXISTS (SELECT 1 FROM implementation_effects
    WHERE run_id = NEW.run_id AND invocation_id = NEW.invocation_id AND kind = NEW.kind)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_effects.run_id, implementation_effects.invocation_id, implementation_effects.kind');
END;

-- A terminal run takes no effect: the stop's own commit writes its aborts before
-- the control row becomes terminal.
CREATE TRIGGER IF NOT EXISTS implementation_effects_terminal_insert
BEFORE INSERT ON implementation_effects
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run takes no effects');
END;

-- Dispatch sets state and dispatched_at; an outcome sets state, outcome_at,
-- outcome_version, outcome_detail and environment_ref. Nothing else changes.
CREATE TRIGGER IF NOT EXISTS implementation_effects_key_immutable
BEFORE UPDATE ON implementation_effects
WHEN NEW.operation_id IS NOT OLD.operation_id OR NEW.run_id IS NOT OLD.run_id
    OR NEW.invocation_id IS NOT OLD.invocation_id OR NEW.claim_id IS NOT OLD.claim_id OR NEW.kind IS NOT OLD.kind
    OR NEW.manifest_sha256 IS NOT OLD.manifest_sha256 OR NEW.connector IS NOT OLD.connector
    OR NEW.workspace_ref IS NOT OLD.workspace_ref OR NEW.intended_version IS NOT OLD.intended_version
    OR NEW.rowid IS NOT OLD.rowid
BEGIN
    SELECT RAISE(ABORT, 'an effect keeps its operation_id, run_id, invocation_id, claim_id, kind, manifest_sha256, connector, workspace_ref, intended_version and rowid');
END;

-- An outcome is recorded once and freezes the row, environment_ref included;
-- dispatched_at, once set, never changes.
CREATE TRIGGER IF NOT EXISTS implementation_effects_outcome_once
BEFORE UPDATE ON implementation_effects
WHEN OLD.outcome_at IS NOT NULL
    OR (OLD.dispatched_at IS NOT NULL AND NEW.dispatched_at IS NOT OLD.dispatched_at)
BEGIN
    SELECT RAISE(ABORT, 'an effect''s dispatch and outcome are recorded once');
END;

-- A terminal run's start effects never change. Its abort effects still progress
-- (D7): any dispatcher with their connector records their dispatch and outcome.
CREATE TRIGGER IF NOT EXISTS implementation_effects_terminal_update
BEFORE UPDATE ON implementation_effects
WHEN OLD.kind IS NOT 'abort' AND (
    (SELECT state FROM implementation_run_control WHERE run_id = OLD.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed')
    OR (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed'))
BEGIN
    SELECT RAISE(ABORT, 'terminal run''s start effects are immutable');
END;

CREATE TRIGGER IF NOT EXISTS implementation_effects_no_delete
BEFORE DELETE ON implementation_effects
BEGIN
    SELECT RAISE(ABORT, 'effects are never deleted');
END;
