-- Run position, version and stop record (TASK-005 proposal §4.1). Go owns
-- transition legality; these triggers own integrity. Re-run on every start, so
-- every statement is idempotent and no existing table is altered.
CREATE TABLE IF NOT EXISTS implementation_run_control (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES implementation_runs(id),
    version INTEGER NOT NULL CHECK (version >= 1),
    state TEXT NOT NULL CHECK (state IN ('queued','running','succeeded','blocked','budget_exhausted','failed')),
    phase TEXT NOT NULL CHECK (phase IN ('queued','preparing','planning','implementing','integrating','testing','reviewing','publishing_pr','waiting_for_ci','done')),
    spec_status TEXT NOT NULL DEFAULT 'pending' CHECK (spec_status IN ('pending','ready','blocked')),
    plan_origin TEXT NOT NULL DEFAULT 'pending' CHECK (plan_origin IN ('pending','supplied','generated')),
    base_commit TEXT, candidate_head TEXT,
    stop_code TEXT, stop_message TEXT, stop_phase TEXT, stop_task_id TEXT, stop_attempt_id TEXT,
    updated_at TEXT NOT NULL,
    CHECK ((state='queued' AND phase='queued')
        OR (state='running' AND phase NOT IN ('queued','done'))
        OR (state IN ('succeeded','blocked','budget_exhausted','failed') AND phase='done')),
    CHECK ((stop_code IS NULL) = (state NOT IN ('blocked','budget_exhausted','failed')))
);

CREATE TABLE IF NOT EXISTS implementation_transitions (
    run_id TEXT NOT NULL REFERENCES implementation_runs(id),
    version INTEGER NOT NULL,
    command TEXT NOT NULL, event TEXT NOT NULL,
    from_state TEXT NOT NULL, from_phase TEXT NOT NULL, to_state TEXT NOT NULL, to_phase TEXT NOT NULL,
    task_id TEXT, attempt_id TEXT, evidence_ids TEXT NOT NULL, -- JSON array
    at TEXT NOT NULL,
    PRIMARY KEY (run_id, version)
);

-- Before 005 nothing wrote a state other than the admission default 'queued'.
INSERT OR IGNORE INTO implementation_run_control (run_id, version, state, phase, updated_at)
    SELECT id, 1, state, 'queued', accepted_at FROM implementation_runs WHERE state = 'queued';

-- T1: the control row is created inside Admit's own transaction.
CREATE TRIGGER IF NOT EXISTS implementation_run_control_admitted
AFTER INSERT ON implementation_runs
BEGIN
    INSERT INTO implementation_run_control (run_id, version, state, phase, updated_at)
    VALUES (NEW.id, 1, 'queued', 'queued', NEW.accepted_at);
END;

-- T2: every change advances the version by one and matches its transition record,
-- which therefore has to be written first.
CREATE TRIGGER IF NOT EXISTS implementation_run_control_lock_step
BEFORE UPDATE ON implementation_run_control
WHEN NEW.version IS NOT OLD.version + 1 OR NOT EXISTS (
    SELECT 1 FROM implementation_transitions t
    WHERE t.run_id = OLD.run_id AND t.version = NEW.version
        AND t.from_state = OLD.state AND t.from_phase = OLD.phase
        AND t.to_state = NEW.state AND t.to_phase = NEW.phase)
BEGIN
    SELECT RAISE(ABORT, 'run control changes only with its transition record');
END;

-- T3: a terminal run never changes.
CREATE TRIGGER IF NOT EXISTS implementation_run_control_terminal
BEFORE UPDATE ON implementation_run_control
WHEN OLD.state IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run control is immutable');
END;

-- T4: base, spec status and plan origin are set once; a stop may still block the spec.
-- candidate_head is deliberately not protected here (its rule lives in Go).
CREATE TRIGGER IF NOT EXISTS implementation_run_control_once_set
BEFORE UPDATE ON implementation_run_control
WHEN (OLD.base_commit IS NOT NULL AND NEW.base_commit IS NOT OLD.base_commit)
    OR (OLD.plan_origin IS NOT 'pending' AND NEW.plan_origin IS NOT OLD.plan_origin)
    OR (OLD.spec_status IS NOT 'pending' AND NEW.spec_status IS NOT OLD.spec_status
        AND NOT (NEW.spec_status = 'blocked' AND NEW.state IN ('succeeded','blocked','budget_exhausted','failed')))
BEGIN
    SELECT RAISE(ABORT, 'run control fact is set once');
END;

-- T5: the transition log is append-only and control rows are never deleted.
CREATE TRIGGER IF NOT EXISTS implementation_transitions_no_update
BEFORE UPDATE ON implementation_transitions
BEGIN
    SELECT RAISE(ABORT, 'run transitions are append-only');
END;

CREATE TRIGGER IF NOT EXISTS implementation_transitions_no_delete
BEFORE DELETE ON implementation_transitions
BEGIN
    SELECT RAISE(ABORT, 'run transitions are append-only');
END;

CREATE TRIGGER IF NOT EXISTS implementation_run_control_no_delete
BEFORE DELETE ON implementation_run_control
BEGIN
    SELECT RAISE(ABORT, 'run control is never deleted');
END;

-- T6: implementation_runs.state mirrors the control row and nothing else moves it.
CREATE TRIGGER IF NOT EXISTS implementation_run_control_mirror_state
AFTER UPDATE OF state ON implementation_run_control
BEGIN
    UPDATE implementation_runs SET state = NEW.state WHERE id = NEW.run_id;
END;

CREATE TRIGGER IF NOT EXISTS implementation_runs_state_mirrors_control
BEFORE UPDATE OF state ON implementation_runs
WHEN NEW.state IS NOT (SELECT state FROM implementation_run_control WHERE run_id = NEW.id)
BEGIN
    SELECT RAISE(ABORT, 'implementation_runs.state mirrors run control');
END;
