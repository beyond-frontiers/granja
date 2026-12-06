package repository

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/implementation"
)

const admissionRequest = `{"api_version":"granja/v1","target":{"project_id":"project"},"input":{"kind":"document","format":"markdown","content":"Implement the specified change."}}`

func admissionPolicy() AdmissionPolicy {
	limits := implementation.ResolvedLimits{
		MaxPlanningAttempts: 2, MaxTaskAttempts: 3,
		MaxFinalRepairRounds: 0, MaxEvaluationRetries: 0,
		ImplementationTimeoutSeconds: 120, EvaluationTimeoutSeconds: 60,
		RunTimeoutSeconds: 3600, ModelCostUSDCents: 100, CITimeoutSeconds: 60,
	}
	return AdmissionPolicy{
		ProfileID: "fixture", Revision: "revision-1",
		Snapshot: json.RawMessage("{ \n  \"roles\": {\"implementer\": \"<offline-fixture>\"}\n}"),
		Defaults: limits, Ceilings: limits,
	}
}

func admissionTime() time.Time {
	return time.Date(2026, 11, 7, 1, 2, 3, 456789012, time.FixedZone("fixture", -6*3600))
}

func admissionDB(t *testing.T, path string, migrate bool) *sql.DB {
	t.Helper()
	db, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if migrate {
		if err := RunMigrations(context.Background(), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func admissionContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func admissionCounts(t *testing.T, db *sql.DB, want int) {
	t.Helper()
	for _, table := range []string{"implementation_runs", "implementation_run_keys"} {
		var count int
		if err := db.QueryRowContext(admissionContext(t), "SELECT count(*) FROM "+table).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != want {
			t.Fatalf("%s has %d rows; want %d", table, count, want)
		}
	}
}

func mustAdmit(t *testing.T, repo *RunAdmissionRepository, caller, key string, body []byte, policy AdmissionPolicy, at time.Time) *RunAdmission {
	t.Helper()
	run, err := repo.Admit(admissionContext(t), caller, key, body, policy, at)
	if err != nil || run == nil {
		t.Fatalf("admit: run present=%v, error=%v", run != nil, err)
	}
	return run
}

func TestRunAdmissionReplayAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admission.db")
	db := admissionDB(t, path, true)
	policy := admissionPolicy()
	request := []byte(admissionRequest)
	originalPolicy := bytes.Clone(policy.Snapshot)
	first := mustAdmit(t, NewRunAdmissionRepository(db), "caller", "key", request, policy, admissionTime())
	digest, err := implementation.RequestDigest([]byte(admissionRequest))
	if err != nil {
		t.Fatal(err)
	}
	if first.Receipt.RunID == "" || first.Receipt.RequestDigest != digest || first.Receipt.State != implementation.RunStateQueued {
		t.Fatalf("incorrect initial receipt: %+v", first.Receipt)
	}
	if !first.Receipt.AcceptedAt.Equal(admissionTime()) || first.Receipt.AcceptedAt.Location() != time.UTC ||
		!first.Receipt.Deadline.Equal(admissionTime().Add(time.Hour)) {
		t.Fatal("acceptance/deadline not pinned exactly, including nanoseconds")
	}
	if !bytes.Equal(first.Request, request) || first.Limits != policy.Defaults || !reflect.DeepEqual(first.Policy, policy) {
		t.Fatal("original bytes/policy/effective limits not returned")
	}
	request[0] = '!'
	policy.Snapshot[0] = '!'
	if string(first.Request) != admissionRequest || !bytes.Equal(first.Policy.Snapshot, originalPolicy) {
		t.Fatal("returned record aliases mutable caller buffers")
	}

	var storedReceipt, storedRequest []byte
	var accepted, deadline, state string
	if err := db.QueryRow(`SELECT receipt, request, accepted_at, deadline, state FROM implementation_runs WHERE id = ?`, first.Receipt.RunID).
		Scan(&storedReceipt, &storedRequest, &accepted, &deadline, &state); err != nil {
		t.Fatal(err)
	}
	expectedReceipt, _ := json.Marshal(first.Receipt)
	if !bytes.Equal(storedReceipt, expectedReceipt) || string(storedRequest) != admissionRequest || state != "queued" ||
		accepted != first.Receipt.AcceptedAt.Format(time.RFC3339Nano) || deadline != first.Receipt.Deadline.Format(time.RFC3339Nano) {
		t.Fatal("persisted receipt/request/timestamps/state differ from accepted values")
	}
	// Discarding the reply models a lost acknowledgment. No caller state is needed
	// when a new process/handle subsequently retries the same key.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = admissionDB(t, path, false)
	repo := NewRunAdmissionRepository(db)
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, []byte(admissionRequest), "", "  "); err != nil {
		t.Fatal(err)
	}
	// Even unusable current policy/time cannot reinterpret an existing binding.
	replayed := mustAdmit(t, repo, "caller", "key", pretty.Bytes(), AdmissionPolicy{}, time.Time{})
	if !reflect.DeepEqual(first, replayed) {
		t.Fatal("reopen/equivalent JSON did not replay the complete original record")
	}
	replayed.Request[0] = '!'
	replayed.Policy.Snapshot[0] = '!'
	again := mustAdmit(t, repo, "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime().Add(24*time.Hour))
	if !reflect.DeepEqual(first, again) {
		t.Fatal("replay buffer mutation or new clock/policy changed retained record")
	}
	changed := []byte(strings.Replace(admissionRequest, "specified change", "different change", 1))
	if run, err := repo.Admit(admissionContext(t), "caller", "key", changed, AdmissionPolicy{}, time.Time{}); run != nil || !errors.Is(err, ErrRunAdmissionConflict) {
		t.Fatalf("changed content: record present=%v, error=%v", run != nil, err)
	}
	admissionCounts(t, db, 1)
}

func TestRunAdmissionIdentityScopes(t *testing.T) {
	db := admissionDB(t, filepath.Join(t.TempDir(), "admission.db"), true)
	repo := NewRunAdmissionRepository(db)
	ids := map[string]bool{}
	for _, identity := range [][2]string{{"a", "key"}, {"b", "key"}, {"a", "KEY"}, {"a", " key "}, {" a ", "key"}} {
		run := mustAdmit(t, repo, identity[0], identity[1], []byte(admissionRequest), admissionPolicy(), admissionTime())
		if ids[run.Receipt.RunID] {
			t.Fatal("distinct opaque caller/key scopes reused a run")
		}
		ids[run.Receipt.RunID] = true
	}
	admissionCounts(t, db, 5)
}

func TestRunAdmissionConcurrentHandles(t *testing.T) {
	for _, conflicting := range []bool{false, true} {
		t.Run(fmt.Sprintf("conflicting=%v", conflicting), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "admission.db")
			db := admissionDB(t, path, true)
			const contenders = 12
			type outcome struct {
				run  *RunAdmission
				err  error
				body []byte
			}
			results := make([]outcome, contenders)
			start := make(chan struct{})
			var wg sync.WaitGroup
			ctx := admissionContext(t)
			for i := range results {
				handle := admissionDB(t, path, false)
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					body := []byte(admissionRequest)
					if conflicting && i%2 == 1 {
						body = []byte(strings.Replace(admissionRequest, "specified change", "other change", 1))
					}
					policy := admissionPolicy()
					policy.Revision = fmt.Sprint(i)
					<-start
					run, err := NewRunAdmissionRepository(handle).Admit(ctx, "caller", "key", body, policy, admissionTime().Add(time.Duration(i)*time.Minute))
					results[i] = outcome{run, err, body}
				}(i)
			}
			close(start)
			wg.Wait()
			var winner *RunAdmission
			accepted := 0
			for _, result := range results {
				if result.err != nil {
					if !conflicting || !errors.Is(result.err, ErrRunAdmissionConflict) || result.run != nil {
						t.Fatalf("unexpected contender error: %v", result.err)
					}
					continue
				}
				accepted++
				if result.run == nil {
					t.Fatal("nil successful record")
				}
				if winner == nil {
					winner = result.run
				}
				if !reflect.DeepEqual(result.run, winner) || !bytes.Equal(result.body, winner.Request) {
					t.Fatal("equivalent contenders observed different winners")
				}
			}
			want := contenders
			if conflicting {
				want /= 2
			}
			if accepted != want {
				t.Fatalf("accepted %d, want %d", accepted, want)
			}
			admissionCounts(t, db, 1)
		})
	}
}

func TestRunAdmissionFailureAtomicity(t *testing.T) {
	for _, atCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("commit=%v", atCommit), func(t *testing.T) {
			db := admissionDB(t, filepath.Join(t.TempDir(), "admission.db"), true)
			trigger := `CREATE TRIGGER fail_binding BEFORE INSERT ON implementation_run_keys BEGIN SELECT RAISE(ABORT, 'fixture failure'); END`
			if atCommit {
				trigger = `CREATE TABLE commit_guard (missing_id TEXT REFERENCES implementation_runs(id) DEFERRABLE INITIALLY DEFERRED);
				CREATE TRIGGER fail_binding AFTER INSERT ON implementation_run_keys BEGIN INSERT INTO commit_guard VALUES ('missing'); END`
			}
			if _, err := db.Exec(trigger); err != nil {
				t.Fatal(err)
			}
			// Force the pool's connection to lack the one-time initialization.
			if _, err := db.Exec(`PRAGMA foreign_keys = OFF`); err != nil {
				t.Fatal(err)
			}
			repo := NewRunAdmissionRepository(db)
			run, err := repo.Admit(admissionContext(t), "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime())
			if err == nil || run != nil {
				t.Fatal("failed transaction reported acceptance")
			}
			wantError := "fixture failure"
			if atCommit {
				wantError = "FOREIGN KEY constraint failed"
			}
			if !strings.Contains(err.Error(), wantError) {
				t.Fatalf("wrong failure path: %v", err)
			}
			admissionCounts(t, db, 0)
			if _, err := db.Exec(`DROP TRIGGER fail_binding`); err != nil {
				t.Fatal(err)
			}
			mustAdmit(t, repo, "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime())
			admissionCounts(t, db, 1)
		})
	}
}

func TestRunAdmissionCancellationAndStorageErrors(t *testing.T) {
	faults := &admissionFaults{}
	db := admissionFaultDB(t, filepath.Join(t.TempDir(), "admission.db"), faults)
	repo := NewRunAdmissionRepository(db)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if run, err := repo.Admit(ctx, "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime()); run != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled request: present=%v error=%v", run != nil, err)
	}
	lock, err := db.BeginTx(admissionContext(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := lock.Exec(`UPDATE implementation_runs SET id = id WHERE 0`); err != nil {
		t.Fatal(err)
	}
	// A pooled connection may have a legacy busy handler that waits much
	// longer than this request's deadline. Admission must still cancel promptly.
	pooled, err := db.Conn(admissionContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pooled.ExecContext(admissionContext(t), `PRAGMA busy_timeout = 2000`); err != nil {
		t.Fatal(err)
	}
	if err := pooled.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if run, err := repo.Admit(ctx, "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime()); run != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lock cancellation: present=%v error=%v", run != nil, err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("lock wait ignored context deadline")
	}
	var restoredTimeout int
	if err := db.QueryRowContext(admissionContext(t), `PRAGMA busy_timeout`).Scan(&restoredTimeout); err != nil {
		t.Fatal(err)
	}
	// Cancellation may leave native rollback completion uncertain. A freshly
	// opened replacement has the default timeout; require observed close proof
	// rather than mistaking that for a leaked setting on the original connection.
	if restoredTimeout != 2000 && !(restoredTimeout == 0 && faults.closed.Load() > 0) {
		t.Fatalf("busy handler neither restored nor connection discarded: timeout=%d closes=%d", restoredTimeout, faults.closed.Load())
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	admissionCounts(t, db, 0)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if run, err := repo.Admit(admissionContext(t), "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime()); run != nil || err == nil {
		t.Fatal("closed database reported acceptance")
	}
}

func TestRunAdmissionInvalidMetadata(t *testing.T) {
	type input struct {
		caller, key string
		body        []byte
		policy      AdmissionPolicy
		at          time.Time
	}
	cases := map[string]func(*input){
		"blank caller":     func(v *input) { v.caller = " \t" },
		"blank key":        func(v *input) { v.key = "\n" },
		"invalid request":  func(v *input) { v.body = []byte(`{}`) },
		"missing profile":  func(v *input) { v.policy.ProfileID = "" },
		"missing revision": func(v *input) { v.policy.Revision = "" },
		"nil policy":       func(v *input) { v.policy.Snapshot = nil },
		"malformed policy": func(v *input) { v.policy.Snapshot = []byte(`{`) },
		"null policy":      func(v *input) { v.policy.Snapshot = []byte(`null`) },
		"array policy":     func(v *input) { v.policy.Snapshot = []byte(`[]`) },
		"invalid limits":   func(v *input) { v.policy.Defaults.MaxTaskAttempts = 0 },
		"invalid ceiling":  func(v *input) { v.policy.Ceilings.MaxEvaluationRetries = -1 },
		"missing clock":    func(v *input) { v.at = time.Time{} },
		"invalid year":     func(v *input) { v.at = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC) },
		"unrepresentable deadline": func(v *input) {
			v.policy.Defaults.RunTimeoutSeconds = 9007199254740991
			v.policy.Ceilings.RunTimeoutSeconds = 9007199254740991
		},
		"wrong selected profile": func(v *input) {
			v.body = []byte(strings.Replace(admissionRequest, `"target":`, `"factory_profile_id":"other","target":`, 1))
		},
		"request exceeds policy": func(v *input) {
			v.body = []byte(strings.Replace(admissionRequest, `"target":`, `"limits":{"max_task_attempts":4},"target":`, 1))
		},
	}
	db := admissionDB(t, filepath.Join(t.TempDir(), "admission.db"), true)
	repo := NewRunAdmissionRepository(db)
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			v := input{"caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime()}
			mutate(&v)
			if run, err := repo.Admit(admissionContext(t), v.caller, v.key, v.body, v.policy, v.at); run != nil || err == nil {
				t.Fatal("invalid admission metadata was accepted")
			}
			admissionCounts(t, db, 0)
		})
	}
}

func TestRunAdmissionResolvedOverrideAndLargeDeadline(t *testing.T) {
	db := admissionDB(t, filepath.Join(t.TempDir(), "admission.db"), true)
	policy := admissionPolicy()
	policy.Defaults.RunTimeoutSeconds = 40000000000 // Beyond time.Duration's range, within RFC3339.
	policy.Ceilings.RunTimeoutSeconds = policy.Defaults.RunTimeoutSeconds
	body := []byte(strings.Replace(admissionRequest, `"target":`, `"limits":{"max_task_attempts":1},"target":`, 1))
	run := mustAdmit(t, NewRunAdmissionRepository(db), "caller", "key", body, policy, admissionTime())
	if run.Limits.MaxTaskAttempts != 1 || run.Policy.Defaults.MaxTaskAttempts != 3 ||
		run.Receipt.Deadline.Unix()-run.Receipt.AcceptedAt.Unix() != 40000000000 || run.Receipt.Deadline.Nanosecond() != run.Receipt.AcceptedAt.Nanosecond() {
		t.Fatal("request override or large deadline was truncated/clamped")
	}
}

func TestRunAdmissionMigrationCompatibility(t *testing.T) {
	db := setupTestDB(t)
	seedProject(t, db, "legacy-project")
	seedEpic(t, db, "legacy-epic", "legacy-project")
	for range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
	}
	var title, status, content string
	if err := db.QueryRow(`SELECT title, status, prd_content FROM epics WHERE id = 'legacy-epic'`).Scan(&title, &status, &content); err != nil {
		t.Fatal(err)
	}
	if title != "Test Epic" || status != "growing" || content != "# PRD" {
		t.Fatal("legacy data changed")
	}
	admissionCounts(t, db, 0)
}
