package repository

import (
	"bytes"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const traceTable = "implementation_trace_summaries"

func acceptedTrace(t *testing.T) TraceSummaryRecord {
	t.Helper()
	raw, err := os.ReadFile("../observation/testdata/valid-no-calls.json")
	if err != nil {
		t.Fatal(err)
	}
	return TraceSummaryRecord{Status: "accepted", TraceSchema: "1", Semconv: "semantic-conventions-genai@v0.1.0",
		ContentSHA256: contentDigest(string(raw)), Summary: raw}
}

func requireTrace(t *testing.T, db *sql.DB, claim *DispatchClaim, want TraceSummaryRecord, received time.Time) {
	t.Helper()
	ctx := admissionContext(t)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	got, err := loadTraceSummary(ctx, tx, claim.RunID, claim.InvocationID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.TraceSummaryRecord, want) || got.ClaimEpoch != claim.Epoch || !got.ReceivedAt.Equal(received) {
		t.Fatalf("stored trace: %+v, want %+v epoch %d received %v", got, want, claim.Epoch, received)
	}
	if got.Status == "accepted" && contentDigest(string(got.Summary)) != got.ContentSHA256 {
		t.Fatal("digest does not match stored bytes")
	}
}

func TestTraceSummaryReplay(t *testing.T) {
	f := newBudgetFixture(t)
	accepted := acceptedTrace(t)
	oversized := append(bytes.Repeat([]byte(" "), 262144), accepted.Summary...)
	rejected := TraceSummaryRecord{Status: "rejected", Reason: "oversized", ContentSHA256: contentDigest(string(oversized))}
	for _, first := range []TraceSummaryRecord{accepted, rejected} {
		t.Run(first.Status, func(t *testing.T) {
			run, x, claim := f.startedImplementer(t, first.Status, "")
			ctx := admissionContext(t)
			received := f.now
			if got, err := f.control.RecordTraceSummary(ctx, claim.Fence(), first); err != nil || got != TraceStored {
				t.Fatalf("first write: %v, %v", got, err)
			}
			requireTrace(t, f.db, claim, first, received)
			f.now = f.now.Add(time.Minute)
			next := run.takeOver(t, x.ID, "owner-2")
			if got, err := f.control.RecordTraceSummary(ctx, next.Fence(), first); err != nil || got != TraceReplay {
				t.Fatalf("replay: %v, %v", got, err)
			}
			other := accepted
			other.Summary = bytes.TrimSpace(other.Summary)
			other.ContentSHA256 = contentDigest(string(other.Summary))
			if got, err := f.control.RecordTraceSummary(ctx, next.Fence(), other); err != nil || got != TraceConflict {
				t.Fatalf("different digest: %v, %v", got, err)
			}
			requireTrace(t, f.db, claim, first, received)
		})
	}
}

func TestTraceSummaryForeignKeys(t *testing.T) {
	f := newBudgetFixture(t)
	_, _, claim := f.startedImplementer(t, "foreign-keys", "")
	ctx := admissionContext(t)
	// The claim FK alone would also reject a missing invocation. Check that
	// both composite references exist, in addition to exercising enforcement.
	var links string
	err := f.db.QueryRowContext(ctx, `SELECT group_concat(link, ',') FROM (
		SELECT "table" || ':' || "from" || '=' || "to" AS link
		FROM pragma_foreign_key_list('implementation_trace_summaries') ORDER BY "table", seq)`).Scan(&links)
	const want = "implementation_claims:run_id=run_id,implementation_claims:invocation_id=invocation_id,implementation_claims:claim_epoch=epoch," +
		"implementation_invocations:run_id=run_id,implementation_invocations:invocation_id=invocation_id"
	if err != nil || links != want {
		t.Fatalf("foreign keys: %s, %v", links, err)
	}
	configured, err := f.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer configured.Close()
	missing, wrongEpoch := claim.Fence(), claim.Fence()
	missing.InvocationID = "missing"
	wrongEpoch.Epoch++
	for _, fence := range []ClaimFence{missing, wrongEpoch} {
		_, err := f.control.RecordTraceSummary(ctx, fence, acceptedTrace(t))
		var cause *sqlite.Error
		if !errors.As(err, &cause) || cause.Code() != sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY || f.db.Stats().OpenConnections < 2 {
			t.Fatalf("want foreign key refusal on second connection for %+v; got %v, stats %+v", fence, err, f.db.Stats())
		}
	}
	if rows := tableRows(t, f.db, traceTable); len(rows) != 0 {
		t.Fatalf("unexpected rows %v", rows)
	}
}

func TestTraceSummaryRowShape(t *testing.T) {
	f := newBudgetFixture(t)
	_, _, claim := f.startedImplementer(t, "row-shape", "")
	ctx := admissionContext(t)
	valid := acceptedTrace(t)
	rejected := TraceSummaryRecord{Status: "rejected", Reason: "malformed", ContentSHA256: contentDigest("{}")}
	for name, change := range map[string]func(*TraceSummaryRecord){
		"missing bytes":        func(r *TraceSummaryRecord) { r.Summary = nil },
		"oversize":             func(r *TraceSummaryRecord) { r.Summary = make([]byte, 262145) },
		"accepted with reason": func(r *TraceSummaryRecord) { r.Reason = "malformed" },
		"missing digest":       func(r *TraceSummaryRecord) { r.ContentSHA256 = "" },
		"unknown status":       func(r *TraceSummaryRecord) { r.Status = "unknown" },
		"rejected with bytes":  func(r *TraceSummaryRecord) { *r = rejected; r.Summary = valid.Summary },
		"missing reason":       func(r *TraceSummaryRecord) { *r = rejected; r.Reason = "" },
		"unknown reason":       func(r *TraceSummaryRecord) { *r = rejected; r.Reason = "other" },
	} {
		record := valid
		change(&record)
		_, err := f.control.RecordTraceSummary(ctx, claim.Fence(), record)
		var cause *sqlite.Error
		if !errors.As(err, &cause) || cause.Code() != sqlite3.SQLITE_CONSTRAINT_CHECK {
			t.Fatalf("%s: want check constraint, got %v", name, err)
		}
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := loadTraceSummary(ctx, tx, claim.RunID, claim.InvocationID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("want no trace after failed writes, got %v", err)
	}
}

func TestTraceSummaryConcurrentWritersWait(t *testing.T) {
	f := newBudgetFixture(t)
	_, _, claim := f.startedImplementer(t, "locked", "")
	ctx := admissionContext(t)
	conn, err := f.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	tx, err := lockAdmission(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	record := acceptedTrace(t)
	type result struct {
		outcome TraceWriteOutcome
		err     error
	}
	writes := make(chan result, 2)
	for range 2 {
		go func() {
			outcome, err := f.control.RecordTraceSummary(ctx, claim.Fence(), record)
			writes <- result{outcome, err}
		}()
	}
	for f.db.Stats().InUse < 3 {
		select {
		case early := <-writes:
			t.Fatalf("returned while locked: %+v", early)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	select {
	case early := <-writes:
		t.Fatalf("returned while locked: %+v", early)
	case <-time.After(25 * time.Millisecond): // span several writer reservation retries
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	counts := map[TraceWriteOutcome]int{}
	for range 2 {
		write := <-writes
		if write.err != nil {
			t.Fatal(write.err)
		}
		counts[write.outcome]++
	}
	if counts[TraceStored] != 1 || counts[TraceReplay] != 1 {
		t.Fatalf("concurrent outcomes: %v", counts)
	}
	requireTrace(t, f.db, claim, record, f.now)
}

func TestTraceSummarySQLBoundary(t *testing.T) {
	err := filepath.WalkDir("../..", func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := entry.Name()
		if entry.IsDir() && (strings.HasPrefix(name, ".") && name != ".." || name == "node_modules") {
			return filepath.SkipDir
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || path == filepath.FromSlash("../../internal/repository/run_trace_summaries.go") {
			return nil
		}
		source, err := os.ReadFile(path)
		if bytes.Contains(bytes.ToLower(source), []byte(traceTable)) {
			t.Errorf("%s names %s", path, traceTable)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
