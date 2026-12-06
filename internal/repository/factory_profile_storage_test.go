package repository

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFactoryProfileInvalidUTF8Identities(t *testing.T) {
	bad := string([]byte{0xff})
	for name, mutate := range map[string]func(*AdmissionPolicy){
		"profile-id": func(p *AdmissionPolicy) { p.ProfileID = bad },
		"revision":   func(p *AdmissionPolicy) { p.Revision = bad },
		"snapshot":   func(p *AdmissionPolicy) { p.Snapshot = []byte("{\"name\":\"" + bad + "\"}") },
	} {
		t.Run(name, func(t *testing.T) {
			db := admissionDB(t, filepath.Join(t.TempDir(), "profiles.db"), true)
			repo := profileRegistry(t, db, nil)
			policy := admissionPolicy()
			mutate(&policy)
			if err := repo.Publish(admissionContext(t), policy); err == nil {
				t.Error("malformed UTF-8 publication accepted")
			}
			profileCount(t, db, 0)
		})
	}
	db := admissionDB(t, filepath.Join(t.TempDir(), "config.db"), true)
	for _, config := range []map[string]ProjectProfiles{
		{bad: {}},
		{"project": {DefaultProfileID: bad, Revisions: map[string]string{bad: "v1"}}},
		{"project": {Revisions: map[string]string{"fixture": bad}}},
	} {
		if repo, err := NewFactoryProfileRepository(db, config); repo != nil || err == nil {
			t.Error("malformed UTF-8 project reference accepted")
		}
	}
}

func TestFactoryProfileSQLiteWaitAttribution(t *testing.T) {
	native := errors.New("fixture native interrupted")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := waitForImplementationWrite(ctx, native); !errors.Is(err, context.Canceled) || !errors.Is(err, native) {
		t.Fatalf("cancellation attribution lost a cause: %v", err)
	}
	if err := waitForImplementationWrite(context.Background(), native); err != native {
		t.Fatal("arbitrary non-contention error was retried or replaced")
	}
}

func TestFactoryProfileBusyPublication(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profiles.db")
	faults := &admissionFaults{}
	db := admissionFaultDB(t, path, faults)
	repo := profileRegistry(t, db, profileConfig("revision-1"))
	lock, err := db.BeginTx(admissionContext(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := lock.Exec(`UPDATE factory_profile_revisions SET profile_id = profile_id WHERE 0`); err != nil {
		t.Fatal(err)
	}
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
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := repo.Publish(ctx, admissionPolicy()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("busy publication did not cancel: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("publication retained native busy wait")
	}
	var timeout int
	if err := db.QueryRowContext(admissionContext(t), `PRAGMA busy_timeout`).Scan(&timeout); err != nil {
		t.Fatal(err)
	}
	if timeout != 2000 && !(timeout == 0 && faults.closed.Load() > 0) {
		t.Fatalf("borrowed setting leaked: timeout=%d closes=%d", timeout, faults.closed.Load())
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	profileCount(t, db, 0)
	publishProfile(t, repo, admissionPolicy())
	profileCount(t, db, 1)
}

func TestFactoryProfilePublicationSQLFailure(t *testing.T) {
	db := admissionDB(t, filepath.Join(t.TempDir(), "profiles.db"), true)
	repo := profileRegistry(t, db, nil)
	if _, err := db.Exec(`CREATE TRIGGER reject_profile AFTER INSERT ON factory_profile_revisions BEGIN SELECT RAISE(ABORT, 'fixture publication failure'); END`); err != nil {
		t.Fatal(err)
	}
	if err := repo.Publish(admissionContext(t), admissionPolicy()); err == nil || !strings.Contains(err.Error(), "fixture publication failure") {
		t.Fatalf("wrong SQL failure path: %v", err)
	}
	profileCount(t, db, 0)
	admissionCounts(t, db, 0)
	if _, err := db.Exec(`DROP TRIGGER reject_profile`); err != nil {
		t.Fatal(err)
	}
	publishProfile(t, repo, admissionPolicy())
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := repo.Publish(admissionContext(t), admissionPolicy()); err == nil {
		t.Fatal("closed DB reported publication")
	}
}

func TestFactoryProfileCorruptRetainedPolicy(t *testing.T) {
	valid, err := json.Marshal(admissionPolicy())
	if err != nil {
		t.Fatal(err)
	}
	for name, metadata := range map[string][]byte{
		"invalid-json":   []byte(`{`),
		"wrong-identity": []byte(`{"profile_id":"other","revision":"revision-1"}`),
		"invalid-limits": []byte(strings.Replace(string(valid), `"max_task_attempts":3`, `"max_task_attempts":0`, 1)),
	} {
		t.Run(name, func(t *testing.T) {
			db := admissionDB(t, filepath.Join(t.TempDir(), "profiles.db"), true)
			if _, err := db.Exec(`INSERT INTO factory_profile_revisions (profile_id, revision, policy, snapshot) VALUES ('fixture', 'revision-1', ?, ?)`, metadata, []byte(`{}`)); err != nil {
				t.Fatal(err)
			}
			repo := profileRegistry(t, db, profileConfig("revision-1"))
			if run, err := repo.Admit(admissionContext(t), "caller", "key", []byte(admissionRequest), admissionTime()); run != nil || err == nil {
				t.Fatal("corrupt registry policy admitted a run")
			}
			if err := repo.Publish(admissionContext(t), admissionPolicy()); err == nil {
				t.Fatal("publication silently repaired/replaced corrupt identity")
			}
			profileCount(t, db, 1)
			admissionCounts(t, db, 0)
		})
	}
}
