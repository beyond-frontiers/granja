-- Attempt workspaces (TASK-008 proposal §2, §7, §8, §9; slice 008d). One row per
-- implementer attempt whose working copy Granja prepares: the intent (recorded
-- before the directory exists, with the prerequisite heads and the input commit
-- it is built from), its readiness, the import of the attempt's reported
-- candidate and its removal. State is a Go-validated vocabulary (preparing |
-- ready | removed); identity, order and the removal rule are SQL's too. These
-- rows are written outside the run control commit: no version, no transition,
-- not part of the snapshot. Only 001–009 objects and 012's claims and effects
-- are referenced. Re-run on every start, so every statement is idempotent and
-- no existing table is altered.
CREATE TABLE IF NOT EXISTS implementation_workspaces (
    run_id TEXT NOT NULL REFERENCES implementation_runs(id),
    attempt_id TEXT NOT NULL REFERENCES implementation_attempts(id),  -- an implementer attempt
    task_id TEXT NOT NULL,
    workspace_ref TEXT NOT NULL,                 -- ws/v1/<run_id>/<attempt_id>; derived, immutable
    state TEXT NOT NULL,                         -- Go-validated: preparing | ready | removed
    prerequisites TEXT NOT NULL,                 -- JSON [{task_id, attempt_id, head}] in plan order; set with the intent
    input_commit TEXT NOT NULL,                  -- the integrated input; set with the intent, immutable
    candidate_commit TEXT, imported_at TEXT,     -- set once, together
    prepared_version INTEGER NOT NULL, prepared_at TEXT NOT NULL,
    removed_at TEXT,
    PRIMARY KEY (run_id, attempt_id),
    FOREIGN KEY (run_id, task_id) REFERENCES implementation_tasks(run_id, task_id));

-- Duplicate-key guards, as 010, 012 and 013 do: REPLACE and INSERT OR REPLACE
-- would otherwise delete the row they collide with without firing a delete
-- trigger. Each raises the text SQLite gives a plain INSERT for its constraint.
-- An insert that names no rowid sees NEW.rowid = -1 and passes.
CREATE TRIGGER IF NOT EXISTS implementation_workspaces_rowid_once
BEFORE INSERT ON implementation_workspaces
WHEN EXISTS (SELECT 1 FROM implementation_workspaces WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_workspaces.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_workspaces_key_once
BEFORE INSERT ON implementation_workspaces
WHEN EXISTS (SELECT 1 FROM implementation_workspaces WHERE run_id = NEW.run_id AND attempt_id = NEW.attempt_id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_workspaces.run_id, implementation_workspaces.attempt_id');
END;

-- The intent is recorded before the workspace exists: a row starts preparing,
-- with nothing imported or removed, so neither the import nor the removal rule
-- below can be skipped by inserting a finished row.
CREATE TRIGGER IF NOT EXISTS implementation_workspaces_insert_preparing
BEFORE INSERT ON implementation_workspaces
WHEN NEW.state IS NOT 'preparing' OR NEW.candidate_commit IS NOT NULL OR NEW.imported_at IS NOT NULL
    OR NEW.removed_at IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'a workspace is recorded preparing, with nothing imported or removed');
END;

-- A terminal run takes no workspace: nothing is prepared for it any more.
CREATE TRIGGER IF NOT EXISTS implementation_workspaces_terminal_insert
BEFORE INSERT ON implementation_workspaces
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run takes no workspaces');
END;

-- Readiness sets state; the import sets candidate_commit and imported_at; the
-- removal sets state and removed_at. Nothing recorded with the intent changes.
CREATE TRIGGER IF NOT EXISTS implementation_workspaces_key_immutable
BEFORE UPDATE ON implementation_workspaces
WHEN NEW.run_id IS NOT OLD.run_id OR NEW.attempt_id IS NOT OLD.attempt_id OR NEW.task_id IS NOT OLD.task_id
    OR NEW.workspace_ref IS NOT OLD.workspace_ref OR NEW.prerequisites IS NOT OLD.prerequisites
    OR NEW.input_commit IS NOT OLD.input_commit OR NEW.prepared_version IS NOT OLD.prepared_version
    OR NEW.prepared_at IS NOT OLD.prepared_at OR NEW.rowid IS NOT OLD.rowid
BEGIN
    SELECT RAISE(ABORT, 'a workspace keeps its run_id, attempt_id, task_id, workspace_ref, prerequisites, input_commit, prepared_version, prepared_at and rowid');
END;

-- preparing → ready → removed, or preparing → removed; removed_at is set exactly
-- when the row becomes removed, and a removed row never changes.
CREATE TRIGGER IF NOT EXISTS implementation_workspaces_forward_only
BEFORE UPDATE ON implementation_workspaces
WHEN OLD.state IS 'removed'
    OR (NEW.state IS NOT OLD.state AND NOT ((OLD.state IS 'preparing' AND NEW.state IN ('ready', 'removed'))
        OR (OLD.state IS 'ready' AND NEW.state IS 'removed')))
    OR (NEW.state IS 'removed') IS NOT (NEW.removed_at IS NOT NULL)
BEGIN
    SELECT RAISE(ABORT, 'a workspace moves preparing → ready → removed, sets removed_at with the removal and never changes once removed');
END;

-- The import is recorded once: candidate_commit and imported_at, together.
CREATE TRIGGER IF NOT EXISTS implementation_workspaces_import_once
BEFORE UPDATE ON implementation_workspaces
WHEN (NEW.candidate_commit IS NOT OLD.candidate_commit OR NEW.imported_at IS NOT OLD.imported_at)
    AND (OLD.candidate_commit IS NOT NULL OR OLD.imported_at IS NOT NULL
        OR NEW.candidate_commit IS NULL OR NEW.imported_at IS NULL)
BEGIN
    SELECT RAISE(ABORT, 'a workspace import is recorded once, candidate_commit and imported_at together');
END;

-- Only the attempt's own recorded candidate (C5) is ever imported.
CREATE TRIGGER IF NOT EXISTS implementation_workspaces_import_candidate
BEFORE UPDATE ON implementation_workspaces
WHEN NEW.candidate_commit IS NOT NULL AND NEW.candidate_commit IS NOT OLD.candidate_commit
    AND NEW.candidate_commit IS NOT (SELECT candidate_commit FROM implementation_attempts WHERE id = NEW.attempt_id)
BEGIN
    SELECT RAISE(ABORT, 'a workspace imports its attempt''s recorded candidate commit');
END;

-- Removal in exactly the two cases of proposal §8. The attempt's invocation is
-- the attempt itself (an implementer invocation's ID is its attempt's ID).
-- (1) No agent ever ran: no start effect and none can come (the attempt is not
--     active, or the run is terminal); or the start was cancelled (never sent);
--     or it failed (refused by the connector) with no abort or a succeeded one.
--     A failed start whose abort is intended, dispatched, failed or unknown is
--     not in this case: the abort is decided first (TASK-007 D14).
-- (2) The agent is confirmed ended and its result is imported. "Confirmed
--     ended" repeats repository.AgentConfirmedEnded, which reads a start
--     trace, so a start effect exists: a succeeded abort; or, with no abort, a
--     failed start or a latest claim ended process_ended.
-- A condition that reads no row evaluates to NULL, which coalesce turns into
-- "not allowed": the guard fails closed.
CREATE TRIGGER IF NOT EXISTS implementation_workspaces_removal
BEFORE UPDATE ON implementation_workspaces
WHEN NEW.state IS 'removed' AND OLD.state IS NOT 'removed' AND NOT coalesce((
    (NOT EXISTS (SELECT 1 FROM implementation_effects
            WHERE run_id = OLD.run_id AND invocation_id = OLD.attempt_id AND kind = 'start')
        AND ((SELECT state FROM implementation_attempts WHERE id = OLD.attempt_id) IS NOT 'active'
            OR (SELECT state FROM implementation_run_control WHERE run_id = OLD.run_id)
                IN ('succeeded','blocked','budget_exhausted','failed')))
    OR EXISTS (SELECT 1 FROM implementation_effects start
        WHERE start.run_id = OLD.run_id AND start.invocation_id = OLD.attempt_id AND start.kind = 'start'
            AND (start.state = 'cancelled'
                OR (start.state = 'failed' AND coalesce((SELECT abort.state FROM implementation_effects abort
                    WHERE abort.run_id = OLD.run_id AND abort.invocation_id = OLD.attempt_id AND abort.kind = 'abort'),
                    'succeeded') = 'succeeded')))
    OR (OLD.imported_at IS NOT NULL AND EXISTS (SELECT 1 FROM implementation_effects
            WHERE run_id = OLD.run_id AND invocation_id = OLD.attempt_id AND kind = 'start') AND CASE
        WHEN EXISTS (SELECT 1 FROM implementation_effects
                WHERE run_id = OLD.run_id AND invocation_id = OLD.attempt_id AND kind = 'abort')
            THEN (SELECT state FROM implementation_effects
                WHERE run_id = OLD.run_id AND invocation_id = OLD.attempt_id AND kind = 'abort') = 'succeeded'
        ELSE EXISTS (SELECT 1 FROM implementation_effects
                WHERE run_id = OLD.run_id AND invocation_id = OLD.attempt_id AND kind = 'start' AND state = 'failed')
            OR (SELECT state || ' ' || coalesce(end_cause, '') FROM implementation_claims
                WHERE run_id = OLD.run_id AND invocation_id = OLD.attempt_id ORDER BY epoch DESC LIMIT 1) IS 'ended process_ended'
        END)), 0)
BEGIN
    SELECT RAISE(ABORT, 'a workspace is removed only when no agent ever ran in it, or its agent is confirmed ended and its result imported');
END;

-- On a terminal run the only updates are the import and the removal, so a
-- stopped run's work stays reviewable and removable (as its aborts still
-- progress, TASK-007 D7) but no workspace becomes ready.
CREATE TRIGGER IF NOT EXISTS implementation_workspaces_terminal_update
BEFORE UPDATE ON implementation_workspaces
WHEN ((SELECT state FROM implementation_run_control WHERE run_id = OLD.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed')
    OR (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed'))
    AND NOT (NEW.state IS OLD.state AND NEW.removed_at IS OLD.removed_at)
    AND NOT (NEW.state IS 'removed' AND NEW.candidate_commit IS OLD.candidate_commit AND NEW.imported_at IS OLD.imported_at)
BEGIN
    SELECT RAISE(ABORT, 'terminal run''s workspaces take only an import or a removal');
END;

CREATE TRIGGER IF NOT EXISTS implementation_workspaces_no_delete
BEFORE DELETE ON implementation_workspaces
BEGIN
    SELECT RAISE(ABORT, 'workspaces are never deleted');
END;
