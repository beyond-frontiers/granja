-- Spend ledger (TASK-006 proposal §5, slice 006c): one reservation per paid
-- call. Spend state is a Go-validated vocabulary; legality and the limit
-- arithmetic are Go's, integrity is SQL's. Re-run on every start, so every
-- statement is idempotent and no existing table is altered.
CREATE TABLE IF NOT EXISTS implementation_spend (
    run_id TEXT NOT NULL, invocation_id TEXT NOT NULL, call_id TEXT NOT NULL,
    reserved_cents INTEGER NOT NULL CHECK (reserved_cents BETWEEN 1 AND 9007199254740991),
    state TEXT NOT NULL,                 -- Go-validated: reserved | settled_known | settled_unknown
    observed_cents INTEGER CHECK (observed_cents IS NULL OR observed_cents BETWEEN 0 AND 9007199254740991),
    reserved_version INTEGER NOT NULL, settled_version INTEGER,
    PRIMARY KEY (run_id, invocation_id, call_id),
    FOREIGN KEY (run_id, invocation_id) REFERENCES implementation_invocations(run_id, invocation_id));

-- A paid call is reserved once. Checked before the primary key, so INSERT OR
-- REPLACE (which deletes the old row without firing delete triggers) cannot
-- overwrite a reservation or a settled row either.
CREATE TRIGGER IF NOT EXISTS implementation_spend_reserved_once
BEFORE INSERT ON implementation_spend
WHEN EXISTS (SELECT 1 FROM implementation_spend
    WHERE run_id = NEW.run_id AND invocation_id = NEW.invocation_id AND call_id = NEW.call_id)
BEGIN
    SELECT RAISE(ABORT, 'a paid call is reserved once');
END;

-- A terminal run takes no reservation, and its rows never change.
CREATE TRIGGER IF NOT EXISTS implementation_spend_terminal_insert
BEFORE INSERT ON implementation_spend
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run takes no spend change');
END;

CREATE TRIGGER IF NOT EXISTS implementation_spend_terminal_update
BEFORE UPDATE ON implementation_spend
WHEN (SELECT state FROM implementation_run_control WHERE run_id = OLD.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run takes no spend change');
END;

-- A reservation settles once, from reserved to a settled state, keeping the
-- reservation it settles; settled rows are immutable. There is no release.
CREATE TRIGGER IF NOT EXISTS implementation_spend_settle_once
BEFORE UPDATE ON implementation_spend
WHEN OLD.state <> 'reserved'
    OR NEW.state NOT IN ('settled_known','settled_unknown')
    OR NEW.run_id IS NOT OLD.run_id
    OR NEW.invocation_id IS NOT OLD.invocation_id
    OR NEW.call_id IS NOT OLD.call_id
    OR NEW.reserved_cents IS NOT OLD.reserved_cents
    OR NEW.reserved_version IS NOT OLD.reserved_version
BEGIN
    SELECT RAISE(ABORT, 'a reservation settles once, keeping its reservation');
END;

CREATE TRIGGER IF NOT EXISTS implementation_spend_no_delete
BEFORE DELETE ON implementation_spend
BEGIN
    SELECT RAISE(ABORT, 'spend rows are never deleted');
END;
