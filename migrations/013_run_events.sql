-- Deduplicated events (TASK-007 proposal §3, §6; slice 007c). One row per event
-- DeliverEvent committed: its identity (run, producer, producer-minted event ID),
-- the SHA-256 of its content and the outcome a redelivery replays. A rejected
-- delivery writes no row. Producers and commands are Go-validated vocabularies;
-- identity and immutability are SQL's. Only 001–009 objects are referenced, so
-- this file also applies to a database without 010–012. Re-run on every start,
-- so every statement is idempotent and no existing table is altered.
CREATE TABLE IF NOT EXISTS implementation_events (
    run_id TEXT NOT NULL REFERENCES implementation_runs(id),
    producer TEXT NOT NULL,                      -- Go-built from the channel: invocation:<invocation_id> | dispatcher
    event_id TEXT NOT NULL,                      -- minted by the producer
    content_sha256 TEXT NOT NULL,                -- lowercase hex SHA-256 of {command, payload}; no version, no epoch
    command TEXT NOT NULL,                       -- Go-validated: report_attempt | fail_attempt | record_evidence
    outcome_version INTEGER NOT NULL,            -- the run version the event's commit produced
    outcome TEXT NOT NULL,                       -- JSON the replay returns: the successor attempt or the evidence ID
    PRIMARY KEY (run_id, producer, event_id));

-- Duplicate-key guards, as 010 and 012 do: REPLACE and INSERT OR REPLACE would
-- otherwise delete the row they collide with without firing a delete trigger.
-- Each raises the text SQLite gives a plain INSERT for its constraint. An insert
-- that names no rowid sees NEW.rowid = -1 and passes.
CREATE TRIGGER IF NOT EXISTS implementation_events_rowid_once
BEFORE INSERT ON implementation_events
WHEN EXISTS (SELECT 1 FROM implementation_events WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_events.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_events_event_once
BEFORE INSERT ON implementation_events
WHEN EXISTS (SELECT 1 FROM implementation_events
    WHERE run_id = NEW.run_id AND producer = NEW.producer AND event_id = NEW.event_id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_events.run_id, implementation_events.producer, implementation_events.event_id');
END;

-- A terminal run takes no event. An event whose command stops the run writes its
-- row before the control row becomes terminal, in the same commit.
CREATE TRIGGER IF NOT EXISTS implementation_events_terminal_insert
BEFORE INSERT ON implementation_events
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run takes no events');
END;

-- Events are append-only. The blanket UPDATE guard also refuses key and rowid
-- moves (011's header).
CREATE TRIGGER IF NOT EXISTS implementation_events_no_update
BEFORE UPDATE ON implementation_events
BEGIN
    SELECT RAISE(ABORT, 'run events are append-only');
END;

CREATE TRIGGER IF NOT EXISTS implementation_events_no_delete
BEFORE DELETE ON implementation_events
BEGIN
    SELECT RAISE(ABORT, 'run events are append-only');
END;
