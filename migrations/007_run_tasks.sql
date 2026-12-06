-- Tasks and implementer attempts (TASK-005 proposal §4.3). Attempt role, state and
-- end cause are Go-validated vocabularies; legality is Go's, integrity is SQL's.
-- Re-run on every start, so every statement is idempotent and no existing table
-- is altered.
CREATE TABLE IF NOT EXISTS implementation_tasks (
    run_id TEXT NOT NULL REFERENCES implementation_runs(id),
    task_id TEXT NOT NULL, title TEXT NOT NULL, position INTEGER NOT NULL,
    depends_on TEXT NOT NULL, check_ids TEXT NOT NULL,           -- JSON arrays copied from the validated plan unit
    state TEXT NOT NULL CHECK (state IN ('pending','implementing','testing','integrating','done','blocked')),
    PRIMARY KEY (run_id, task_id));

CREATE TABLE IF NOT EXISTS implementation_attempts (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL, task_id TEXT NOT NULL,
    role TEXT NOT NULL,                   -- Go-validated; 005 creates 'implementer' only
    ordinal INTEGER NOT NULL CHECK (ordinal >= 1),
    state TEXT NOT NULL,                  -- Go-validated, §2.4
    candidate_commit TEXT, end_cause TEXT,   -- end_cause Go-validated (C6 causes)
    started_version INTEGER NOT NULL, ended_version INTEGER,   -- versions produced by the creating / terminal-state commit
    FOREIGN KEY (run_id, task_id) REFERENCES implementation_tasks(run_id, task_id),
    UNIQUE (run_id, task_id, role, ordinal));

-- The single source of a task's current attempt: at most one active attempt.
CREATE UNIQUE INDEX IF NOT EXISTS implementation_attempts_one_active
    ON implementation_attempts (run_id, task_id) WHERE state = 'active';

-- T3: a terminal run's tasks and attempts never change, and no row joins one.
CREATE TRIGGER IF NOT EXISTS implementation_tasks_terminal_insert
BEFORE INSERT ON implementation_tasks
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run''s tasks and attempts are immutable');
END;

CREATE TRIGGER IF NOT EXISTS implementation_tasks_terminal_update
BEFORE UPDATE ON implementation_tasks
WHEN (SELECT state FROM implementation_run_control WHERE run_id = OLD.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed')
    OR (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run''s tasks and attempts are immutable');
END;

CREATE TRIGGER IF NOT EXISTS implementation_attempts_terminal_insert
BEFORE INSERT ON implementation_attempts
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run''s tasks and attempts are immutable');
END;

CREATE TRIGGER IF NOT EXISTS implementation_attempts_terminal_update
BEFORE UPDATE ON implementation_attempts
WHEN (SELECT state FROM implementation_run_control WHERE run_id = OLD.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed')
    OR (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run''s tasks and attempts are immutable');
END;

-- An attempt's reported candidate commit is written once.
CREATE TRIGGER IF NOT EXISTS implementation_attempts_candidate_once
BEFORE UPDATE OF candidate_commit ON implementation_attempts
WHEN OLD.candidate_commit IS NOT NULL AND NEW.candidate_commit IS NOT OLD.candidate_commit
BEGIN
    SELECT RAISE(ABORT, 'attempt candidate commit is set once');
END;

-- T5: tasks and attempts are never deleted.
CREATE TRIGGER IF NOT EXISTS implementation_tasks_no_delete
BEFORE DELETE ON implementation_tasks
BEGIN
    SELECT RAISE(ABORT, 'implementation tasks are never deleted');
END;

CREATE TRIGGER IF NOT EXISTS implementation_attempts_no_delete
BEFORE DELETE ON implementation_attempts
BEGIN
    SELECT RAISE(ABORT, 'implementation attempts are never deleted');
END;

-- Binding items (table in 006, written once by C3): a terminal run's items never
-- change and it takes none, like evidence items.
CREATE TRIGGER IF NOT EXISTS implementation_binding_items_terminal
BEFORE INSERT ON implementation_binding_items
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run''s binding items are immutable');
END;

CREATE TRIGGER IF NOT EXISTS implementation_binding_items_terminal_update
BEFORE UPDATE ON implementation_binding_items
WHEN (SELECT state FROM implementation_run_control WHERE run_id = OLD.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed')
    OR (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
        IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run''s binding items are immutable');
END;
