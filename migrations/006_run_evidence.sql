-- Evidence, evidence items and binding items (TASK-005 proposal §4.2). Evidence
-- purpose, producer, result and item target type are Go-validated vocabularies.
-- Re-run on every start, so every statement is idempotent and no existing table
-- is altered.
CREATE TABLE IF NOT EXISTS implementation_binding_items (
    run_id TEXT NOT NULL REFERENCES implementation_runs(id),
    target_type TEXT NOT NULL CHECK (target_type IN ('scope','decision','constraint')),
    target_id TEXT NOT NULL, PRIMARY KEY (run_id, target_type, target_id));

CREATE TABLE IF NOT EXISTS implementation_evidence (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES implementation_runs(id),
    purpose TEXT NOT NULL,                -- Go-validated, §3.1
    producer_role TEXT NOT NULL,          -- Go-validated, §3.1
    task_id TEXT, attempt_id TEXT,
    base_commit TEXT, candidate_head TEXT,
    result TEXT NOT NULL,                 -- Go-validated: pass | fail | unavailable
    artifact_sha256 TEXT NOT NULL CHECK (length(artifact_sha256) = 71 AND substr(artifact_sha256,1,7) = 'sha256:'),
    detail BLOB NOT NULL,                 -- purpose-specific JSON (pr_url, required_ci, accounting, …)
    recorded_version INTEGER NOT NULL,
    UNIQUE (run_id, recorded_version));   -- one evidence row per commit, so "latest" is unambiguous

CREATE TABLE IF NOT EXISTS implementation_evidence_items (
    evidence_id TEXT NOT NULL REFERENCES implementation_evidence(id),
    target_type TEXT NOT NULL,            -- Go-validated: scope | decision | constraint | check
    target_id TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('verified','mismatch','not_verified')),
    PRIMARY KEY (evidence_id, target_type, target_id));

-- T3: a terminal run takes no evidence. UPDATE is refused for every run by T5.
CREATE TRIGGER IF NOT EXISTS implementation_evidence_terminal
BEFORE INSERT ON implementation_evidence
WHEN (SELECT state FROM implementation_run_control WHERE run_id = NEW.run_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run takes no evidence');
END;

CREATE TRIGGER IF NOT EXISTS implementation_evidence_items_terminal
BEFORE INSERT ON implementation_evidence_items
WHEN (SELECT c.state FROM implementation_evidence e
        JOIN implementation_run_control c ON c.run_id = e.run_id
        WHERE e.id = NEW.evidence_id)
    IN ('succeeded','blocked','budget_exhausted','failed')
BEGIN
    SELECT RAISE(ABORT, 'terminal run takes no evidence');
END;

-- T5: evidence and its items are append-only.
CREATE TRIGGER IF NOT EXISTS implementation_evidence_no_update
BEFORE UPDATE ON implementation_evidence
BEGIN
    SELECT RAISE(ABORT, 'run evidence is append-only');
END;

CREATE TRIGGER IF NOT EXISTS implementation_evidence_no_delete
BEFORE DELETE ON implementation_evidence
BEGIN
    SELECT RAISE(ABORT, 'run evidence is append-only');
END;

CREATE TRIGGER IF NOT EXISTS implementation_evidence_items_no_update
BEFORE UPDATE ON implementation_evidence_items
BEGIN
    SELECT RAISE(ABORT, 'run evidence items are append-only');
END;

CREATE TRIGGER IF NOT EXISTS implementation_evidence_items_no_delete
BEFORE DELETE ON implementation_evidence_items
BEGIN
    SELECT RAISE(ABORT, 'run evidence items are append-only');
END;
