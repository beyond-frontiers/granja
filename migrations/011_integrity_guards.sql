-- Integrity guards for direct SQL (TASK-018), after 010's duplicate-key guards.
-- REPLACE conflict resolution, in INSERT OR REPLACE and in UPDATE OR REPLACE,
-- deletes the rows a statement collides with without firing their delete
-- triggers (recursive_triggers is off). 010 refuses inserts that meet an
-- existing key; an UPDATE that changes a key or the rowid can collide the same
-- way, and one that moves a row to a free rowid succeeds even without OR
-- REPLACE. Each guard below is a BEFORE trigger that raises ABORT before the
-- conflict is resolved, so an UPDATE guard refuses UPDATE, OR REPLACE, OR
-- IGNORE, OR FAIL and OR ROLLBACK alike, an INSERT guard refuses INSERT,
-- REPLACE, OR REPLACE, OR IGNORE and ON CONFLICT DO UPDATE alike, and the table
-- is left unchanged. No Go writer changes a guarded column or names a rowid;
-- each guard lists the writes it leaves alone. Re-run on every start, so every
-- statement is idempotent and no existing table is altered. The two INSERT
-- guards are on spend rows and binding items, which 005's backfill does not
-- write; the rest are UPDATE and DELETE triggers.
--
-- Transitions, evidence, evidence items, invocations and allowance uses need
-- nothing here: their blanket no-update triggers already abort every UPDATE
-- before any conflict is resolved.

-- An insert naming an existing spend row's rowid with a new call ID passes 009's
-- reserved_once and would overwrite that row in place. As 010's rowid guards, it
-- raises the text SQLite gives a plain INSERT, and an insert that names no rowid
-- passes.
CREATE TRIGGER IF NOT EXISTS implementation_spend_rowid_once
BEFORE INSERT ON implementation_spend
WHEN EXISTS (SELECT 1 FROM implementation_spend WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_spend.rowid');
END;

-- 009's settle_once already keeps every key column and allows only one
-- settlement; only the rowid could still move, together with a settlement. The
-- settlement UPDATE (state, observed_cents, settled_version) is unaffected.
CREATE TRIGGER IF NOT EXISTS implementation_spend_rowid_immutable
BEFORE UPDATE ON implementation_spend
WHEN NEW.rowid IS NOT OLD.rowid
BEGIN
    SELECT RAISE(ABORT, 'a spend row keeps its rowid');
END;

-- 005's lock_step ties every change to its transition record but nothing kept
-- run_id: UPDATE OR REPLACE setting another run's run_id or rowid deletes that
-- run's control row. The command UPDATE never sets run_id.
CREATE TRIGGER IF NOT EXISTS implementation_run_control_key_immutable
BEFORE UPDATE ON implementation_run_control
WHEN NEW.run_id IS NOT OLD.run_id OR NEW.rowid IS NOT OLD.rowid
BEGIN
    SELECT RAISE(ABORT, 'run control keeps its run_id and rowid');
END;

-- A task moved onto another task's key or rowid deletes that task under OR
-- REPLACE. The task UPDATE sets state only.
CREATE TRIGGER IF NOT EXISTS implementation_tasks_key_immutable
BEFORE UPDATE ON implementation_tasks
WHEN NEW.run_id IS NOT OLD.run_id OR NEW.task_id IS NOT OLD.task_id OR NEW.rowid IS NOT OLD.rowid
BEGIN
    SELECT RAISE(ABORT, 'a task keeps its run_id, task_id and rowid');
END;

-- An attempt moved onto another attempt's id, (run_id, task_id, role, ordinal)
-- or rowid deletes that attempt under OR REPLACE. The report UPDATE sets state
-- and candidate_commit; ending an attempt sets state, ended_version and end_cause.
CREATE TRIGGER IF NOT EXISTS implementation_attempts_key_immutable
BEFORE UPDATE ON implementation_attempts
WHEN NEW.id IS NOT OLD.id OR NEW.run_id IS NOT OLD.run_id OR NEW.task_id IS NOT OLD.task_id
    OR NEW.role IS NOT OLD.role OR NEW.ordinal IS NOT OLD.ordinal OR NEW.rowid IS NOT OLD.rowid
BEGIN
    SELECT RAISE(ABORT, 'an attempt keeps its id, run_id, task_id, role, ordinal and rowid');
END;

-- The partial index implementation_attempts_one_active stops a plain UPDATE
-- that makes a second attempt of a task active, but UPDATE OR REPLACE resolves
-- it by deleting the task's active attempt. Refused with the index's own text,
-- as 010's one_active_once. Making an ended attempt active while its task has
-- no active attempt collides with nothing and is left to Go: attempts become
-- active only when inserted, and no Go UPDATE sets 'active'.
CREATE TRIGGER IF NOT EXISTS implementation_attempts_one_active_update
BEFORE UPDATE ON implementation_attempts
WHEN NEW.state = 'active' AND OLD.state IS NOT 'active' AND EXISTS (SELECT 1 FROM implementation_attempts
    WHERE run_id = NEW.run_id AND task_id = NEW.task_id AND state = 'active')
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_attempts.run_id, implementation_attempts.task_id');
END;

-- Binding items are written once by C3 and are what a final proof must verify.
-- 010 left them out because nothing refused deleting them; this trigger does,
-- on any run, and the three guards after it close the REPLACE routes that
-- delete a different item without firing it. A REPLACE of an existing item on a
-- running run still deletes it without firing this trigger and re-inserts the
-- identical item at a new rowid; 007 refuses that on a terminal run. 007's
-- terminal triggers look only at the inserted or updated row's run, never at the
-- item a REPLACE deletes, so without the three guards a statement on a running
-- run could remove a terminal run's item. Direct SQL may
-- still insert a running run's items without naming an existing rowid and
-- update them to a key no other item holds, as before; 007 refuses both on a
-- terminal run.
CREATE TRIGGER IF NOT EXISTS implementation_binding_items_no_delete
BEFORE DELETE ON implementation_binding_items
BEGIN
    SELECT RAISE(ABORT, 'binding items are never deleted');
END;

-- An insert naming an existing item's rowid with a new key would overwrite that
-- item in place, whichever run it belongs to. As 010's rowid guards, it raises
-- the text SQLite gives a plain INSERT, and an insert that names no rowid
-- passes. C3's INSERT names none.
CREATE TRIGGER IF NOT EXISTS implementation_binding_items_rowid_once
BEFORE INSERT ON implementation_binding_items
WHEN EXISTS (SELECT 1 FROM implementation_binding_items WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_binding_items.rowid');
END;

-- An item moved onto another item's rowid deletes that item under OR REPLACE.
-- No Go statement updates binding items.
CREATE TRIGGER IF NOT EXISTS implementation_binding_items_rowid_immutable
BEFORE UPDATE ON implementation_binding_items
WHEN NEW.rowid IS NOT OLD.rowid
BEGIN
    SELECT RAISE(ABORT, 'a binding item keeps its rowid');
END;

-- An item moved onto another item's (run_id, target_type, target_id) deletes
-- that item under OR REPLACE. Refused with the primary key's own text, which a
-- plain UPDATE already gets; a key no other item holds, or the item's own, passes.
CREATE TRIGGER IF NOT EXISTS implementation_binding_items_key_once
BEFORE UPDATE ON implementation_binding_items
WHEN EXISTS (SELECT 1 FROM implementation_binding_items WHERE run_id = NEW.run_id
    AND target_type = NEW.target_type AND target_id = NEW.target_id AND rowid IS NOT OLD.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_binding_items.run_id, implementation_binding_items.target_type, implementation_binding_items.target_id');
END;
