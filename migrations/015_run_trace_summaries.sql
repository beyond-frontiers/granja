-- Advisory only. The first relayed message wins, including a rejection.
-- Unlike events, a summary can arrive after its claim or run has ended.
CREATE TABLE IF NOT EXISTS implementation_trace_summaries (
    run_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    claim_epoch INTEGER NOT NULL,
    trace_schema TEXT,
    semconv TEXT,
    status TEXT NOT NULL,
    reason TEXT,
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64 AND content_sha256 NOT GLOB '*[^0-9a-f]*'),
    summary BLOB,
    received_at TEXT NOT NULL,
    PRIMARY KEY (run_id, invocation_id),
    FOREIGN KEY (run_id, invocation_id) REFERENCES implementation_invocations(run_id, invocation_id),
    FOREIGN KEY (run_id, invocation_id, claim_epoch) REFERENCES implementation_claims(run_id, invocation_id, epoch),
    CHECK ((status = 'accepted' AND reason IS NULL AND trace_schema IS NOT NULL AND semconv IS NOT NULL
            AND typeof(summary) = 'blob' AND length(summary) BETWEEN 1 AND 262144)
        OR (status = 'rejected' AND reason IS NOT NULL AND reason IN ('oversized','malformed','unknown_schema','free_text')
            AND trace_schema IS NULL AND semconv IS NULL AND summary IS NULL)));

-- As in 013, guard both ways REPLACE could silently delete an existing row.
CREATE TRIGGER IF NOT EXISTS implementation_trace_summaries_rowid_once
BEFORE INSERT ON implementation_trace_summaries
WHEN EXISTS (SELECT 1 FROM implementation_trace_summaries WHERE rowid = NEW.rowid)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_trace_summaries.rowid');
END;

CREATE TRIGGER IF NOT EXISTS implementation_trace_summaries_invocation_once
BEFORE INSERT ON implementation_trace_summaries
WHEN EXISTS (SELECT 1 FROM implementation_trace_summaries
    WHERE run_id = NEW.run_id AND invocation_id = NEW.invocation_id)
BEGIN
    SELECT RAISE(ABORT, 'UNIQUE constraint failed: implementation_trace_summaries.run_id, implementation_trace_summaries.invocation_id');
END;

CREATE TRIGGER IF NOT EXISTS implementation_trace_summaries_no_update
BEFORE UPDATE ON implementation_trace_summaries
BEGIN
    SELECT RAISE(ABORT, 'trace summaries are append-only');
END;

CREATE TRIGGER IF NOT EXISTS implementation_trace_summaries_no_delete
BEFORE DELETE ON implementation_trace_summaries
BEGIN
    SELECT RAISE(ABORT, 'trace summaries are append-only');
END;
