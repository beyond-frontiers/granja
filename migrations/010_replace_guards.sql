-- Duplicate-key guards for the 005–008 tables (TASK-017). REPLACE and INSERT
-- OR REPLACE resolve a uniqueness conflict by deleting the conflicting rows
-- without firing their delete triggers (recursive_triggers is off), so the
-- no-delete triggers of 005–008 never see them; an upsert's DO UPDATE fires the
-- no-update triggers, which tasks and attempts do not have. Each trigger below
-- rejects an insert that meets an existing key, as 009 does for
-- implementation_spend: one per primary key, UNIQUE constraint and unique
-- index, and one per table for the implicit rowid, because an insert naming an
-- existing rowid overwrites that row in place even when its declared keys are
-- new. An insert that names no rowid sees NEW.rowid = -1 (SQLite's placeholder
-- before it assigns the rowid), so these guards pass it unless a row sits at
-- rowid -1. Only direct SQL that names a non-positive rowid can put one there,
-- and every later insert into that table then fails with its rowid message:
-- this fails closed, and exempting -1 would reopen the cross-row delete.
--
-- Each guard but run_control's run_id guard raises the text SQLite itself
-- gives a plain INSERT for that constraint, so a plain duplicate INSERT fails
-- with the same text as before (its extended code becomes
-- SQLITE_CONSTRAINT_TRIGGER); INSERT OR IGNORE now aborts too. No Go path
-- inserts into these tables with a conflict clause. Re-run on every start, so
-- every statement is idempotent and no existing table is altered.
--
-- implementation_binding_items is not guarded: it has no delete trigger, so a
-- REPLACE can do nothing to its items that a plain DELETE and INSERT cannot,
-- and its terminal trigger already rejects any insert on a terminal run.

CREATE TRIGGER IF NOT EXISTS implementation_run_control_rowid_once
BEFORE INSERT ON implementation_run_control
WHEN EXISTS (SELECT 1 FROM implementation_run_control WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_run_control.rowid');
END;

-- 005's backfill re-inserts the identical version-1 row of every queued run on
-- every start, so an insert equal to the existing row in every column is let
-- through to the primary key, which handles it as before 010 (the backfill's
-- OR IGNORE skips it); an insert with any other content is rejected. A queued
-- run's control row changed by direct SQL therefore makes every start fail at
-- 005 with this message.
CREATE TRIGGER IF NOT EXISTS implementation_run_control_run_id_once
BEFORE INSERT ON implementation_run_control
WHEN EXISTS (SELECT 1 FROM implementation_run_control c WHERE c.run_id = NEW.run_id
    AND (c.version IS NOT NEW.version OR c.state IS NOT NEW.state OR c.phase IS NOT NEW.phase
        OR c.spec_status IS NOT NEW.spec_status OR c.plan_origin IS NOT NEW.plan_origin
        OR c.base_commit IS NOT NEW.base_commit OR c.candidate_head IS NOT NEW.candidate_head
        OR c.stop_code IS NOT NEW.stop_code OR c.stop_message IS NOT NEW.stop_message
        OR c.stop_phase IS NOT NEW.stop_phase OR c.stop_task_id IS NOT NEW.stop_task_id
        OR c.stop_attempt_id IS NOT NEW.stop_attempt_id OR c.updated_at IS NOT NEW.updated_at))
BEGIN
    SELECT RAISE(ABORT, 'run control is written once; only an identical re-insert is ignored');
END;

CREATE TRIGGER IF NOT EXISTS implementation_transitions_rowid_once
BEFORE INSERT ON implementation_transitions
WHEN EXISTS (SELECT 1 FROM implementation_transitions WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_transitions.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_transitions_version_once
BEFORE INSERT ON implementation_transitions
WHEN EXISTS (SELECT 1 FROM implementation_transitions
    WHERE run_id = NEW.run_id AND version = NEW.version)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_transitions.run_id, implementation_transitions.version');
END;

CREATE TRIGGER IF NOT EXISTS implementation_evidence_rowid_once
BEFORE INSERT ON implementation_evidence
WHEN EXISTS (SELECT 1 FROM implementation_evidence WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_evidence.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_evidence_id_once
BEFORE INSERT ON implementation_evidence
WHEN EXISTS (SELECT 1 FROM implementation_evidence WHERE id = NEW.id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_evidence.id');
END;

CREATE TRIGGER IF NOT EXISTS implementation_evidence_version_once
BEFORE INSERT ON implementation_evidence
WHEN EXISTS (SELECT 1 FROM implementation_evidence
    WHERE run_id = NEW.run_id AND recorded_version = NEW.recorded_version)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_evidence.run_id, implementation_evidence.recorded_version');
END;

CREATE TRIGGER IF NOT EXISTS implementation_evidence_items_rowid_once
BEFORE INSERT ON implementation_evidence_items
WHEN EXISTS (SELECT 1 FROM implementation_evidence_items WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_evidence_items.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_evidence_items_target_once
BEFORE INSERT ON implementation_evidence_items
WHEN EXISTS (SELECT 1 FROM implementation_evidence_items
    WHERE evidence_id = NEW.evidence_id AND target_type = NEW.target_type AND target_id = NEW.target_id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_evidence_items.evidence_id, implementation_evidence_items.target_type, implementation_evidence_items.target_id');
END;

-- Tasks and attempts keep their legitimate UPDATEs: these guards are BEFORE INSERT only.
CREATE TRIGGER IF NOT EXISTS implementation_tasks_rowid_once
BEFORE INSERT ON implementation_tasks
WHEN EXISTS (SELECT 1 FROM implementation_tasks WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_tasks.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_tasks_task_once
BEFORE INSERT ON implementation_tasks
WHEN EXISTS (SELECT 1 FROM implementation_tasks WHERE run_id = NEW.run_id AND task_id = NEW.task_id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_tasks.run_id, implementation_tasks.task_id');
END;

CREATE TRIGGER IF NOT EXISTS implementation_attempts_rowid_once
BEFORE INSERT ON implementation_attempts
WHEN EXISTS (SELECT 1 FROM implementation_attempts WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_attempts.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_attempts_id_once
BEFORE INSERT ON implementation_attempts
WHEN EXISTS (SELECT 1 FROM implementation_attempts WHERE id = NEW.id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_attempts.id');
END;

CREATE TRIGGER IF NOT EXISTS implementation_attempts_ordinal_once
BEFORE INSERT ON implementation_attempts
WHEN EXISTS (SELECT 1 FROM implementation_attempts
    WHERE run_id = NEW.run_id AND task_id = NEW.task_id AND role = NEW.role AND ordinal = NEW.ordinal)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_attempts.run_id, implementation_attempts.task_id, implementation_attempts.role, implementation_attempts.ordinal');
END;

-- The partial index implementation_attempts_one_active: a second active attempt
-- would otherwise replace the task's current one.
CREATE TRIGGER IF NOT EXISTS implementation_attempts_one_active_once
BEFORE INSERT ON implementation_attempts
WHEN NEW.state = 'active' AND EXISTS (SELECT 1 FROM implementation_attempts
    WHERE run_id = NEW.run_id AND task_id = NEW.task_id AND state = 'active')
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_attempts.run_id, implementation_attempts.task_id');
END;

CREATE TRIGGER IF NOT EXISTS implementation_invocations_rowid_once
BEFORE INSERT ON implementation_invocations
WHEN EXISTS (SELECT 1 FROM implementation_invocations WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_invocations.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_invocations_invocation_once
BEFORE INSERT ON implementation_invocations
WHEN EXISTS (SELECT 1 FROM implementation_invocations
    WHERE run_id = NEW.run_id AND invocation_id = NEW.invocation_id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_invocations.run_id, implementation_invocations.invocation_id');
END;

CREATE TRIGGER IF NOT EXISTS implementation_allowance_uses_rowid_once
BEFORE INSERT ON implementation_allowance_uses
WHEN EXISTS (SELECT 1 FROM implementation_allowance_uses WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_allowance_uses.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_allowance_uses_ordinal_once
BEFORE INSERT ON implementation_allowance_uses
WHEN EXISTS (SELECT 1 FROM implementation_allowance_uses
    WHERE run_id = NEW.run_id AND allowance = NEW.allowance AND scope_key = NEW.scope_key AND ordinal = NEW.ordinal)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_allowance_uses.run_id, implementation_allowance_uses.allowance, implementation_allowance_uses.scope_key, implementation_allowance_uses.ordinal');
END;

CREATE TRIGGER IF NOT EXISTS implementation_allowance_uses_use_once
BEFORE INSERT ON implementation_allowance_uses
WHEN EXISTS (SELECT 1 FROM implementation_allowance_uses
    WHERE run_id = NEW.run_id AND allowance = NEW.allowance AND scope_key = NEW.scope_key AND use_id = NEW.use_id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_allowance_uses.run_id, implementation_allowance_uses.allowance, implementation_allowance_uses.scope_key, implementation_allowance_uses.use_id');
END;
