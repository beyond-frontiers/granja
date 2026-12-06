package repository

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"granja/internal/authority"
)

func TestCredentialCommitFailureDiscardsConnection(t *testing.T) {
	for _, operation := range []string{"issue", "revoke", "rotate"} {
		t.Run(operation, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "credentials.db")
			now := admissionTime()
			repo := credentialRepo(t, path, func() time.Time { return now })
			repo.db.SetMaxOpenConns(1)
			old := issueCredential(t, repo, credentialGrant(now))
			independent := admissionDB(t, path, false)
			fixture := `CREATE TABLE credential_commit_parent(id INTEGER PRIMARY KEY);
CREATE TABLE credential_commit_probe(ref INTEGER REFERENCES credential_commit_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TRIGGER credential_commit_failure AFTER INSERT ON factory_credentials BEGIN INSERT INTO credential_commit_probe VALUES (123); END;`
			if operation == "revoke" {
				fixture = strings.Replace(fixture, "AFTER INSERT ON factory_credentials", "AFTER UPDATE ON factory_credentials WHEN NEW.revoked=1", 1)
			}
			if _, err := repo.db.Exec(fixture); err != nil {
				t.Fatal(err)
			}
			var issued *IssuedCredential
			var err error
			switch operation {
			case "issue":
				issued, err = repo.Issue(admissionContext(t), credentialGrant(now))
			case "revoke":
				err = repo.Revoke(admissionContext(t), old.ID)
			case "rotate":
				issued, err = repo.Rotate(admissionContext(t), old.ID, now.Add(2*time.Hour))
			}
			if issued != nil || err == nil || !strings.Contains(err.Error(), "commit ") {
				t.Fatal("native commit failure did not return only failure", err)
			}
			var total, active, probes int
			if err := independent.QueryRow(`SELECT count(*),sum(CASE WHEN revoked=0 THEN 1 ELSE 0 END) FROM factory_credentials`).Scan(&total, &active); err != nil {
				t.Fatal(err)
			}
			if err := independent.QueryRow(`SELECT count(*) FROM credential_commit_probe`).Scan(&probes); err != nil {
				t.Fatal(err)
			}
			if total != 1 || active != 1 || probes != 0 {
				t.Fatalf("uncommitted changes survived: rows=%d active=%d probes=%d", total, active, probes)
			}
			if _, err := repo.Authenticate(admissionContext(t), old.Token); err != nil {
				t.Fatal("old credential changed by failed commit")
			}
			if _, err := independent.Exec(`DROP TRIGGER credential_commit_failure`); err != nil {
				t.Fatal(err)
			}
			if replacement, err := repo.Rotate(admissionContext(t), old.ID, now.Add(2*time.Hour)); err != nil || replacement == nil {
				t.Fatal("native transaction retained or writer leaked", err)
			}
		})
	}
}

func TestCredentialContendedWriteCancellation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.db")
	now := admissionTime()
	faults := &admissionFaults{}
	db := admissionFaultDB(t, path, faults)
	repo, err := NewCredentialRepository(db, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	repo.db.SetMaxOpenConns(1)
	old := issueCredential(t, repo, credentialGrant(now))
	if _, err := repo.db.Exec(`PRAGMA busy_timeout=2000`); err != nil {
		t.Fatal(err)
	}
	independent := admissionDB(t, path, false)
	writer, err := independent.BeginTx(admissionContext(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.Exec(`UPDATE implementation_runs SET id=id WHERE 0`); err != nil {
		t.Fatal(err)
	}
	for _, operation := range []string{"issue", "revoke", "rotate"} {
		t.Run(operation, func(t *testing.T) {
			if _, err := repo.db.Exec(`PRAGMA busy_timeout=2000`); err != nil {
				t.Fatal(err)
			}
			closedBefore := faults.closed.Load()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			start := time.Now()
			var issued *IssuedCredential
			var err error
			switch operation {
			case "issue":
				issued, err = repo.Issue(ctx, credentialGrant(now))
			case "revoke":
				err = repo.Revoke(ctx, old.ID)
			case "rotate":
				issued, err = repo.Rotate(ctx, old.ID, now.Add(2*time.Hour))
			}
			if issued != nil || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
				t.Fatal("contended credential write outlived cancellation or returned secret", err)
			}
			// Cancellation may discard an uncertain native transaction. A fresh
			// connection has SQLite's default 0, not the destroyed handle's 2000.
			wantTimeout := 2000
			if faults.closed.Load() > closedBefore {
				wantTimeout = 0
			}
			var timeout int
			if probeErr := repo.db.QueryRow(`PRAGMA busy_timeout`).Scan(&timeout); probeErr != nil || timeout != wantTimeout {
				t.Fatalf("busy handler not restored or connection not discarded: timeout=%d want=%d query_error=%v operation_error=%v", timeout, wantTimeout, probeErr, err)
			}
		})
	}
	if err := writer.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Authenticate(admissionContext(t), old.Token); err != nil {
		t.Fatal("canceled write altered old credential")
	}
	issueCredential(t, repo, credentialGrant(now))
}

func TestCredentialInterruptedBeginAndSetter(t *testing.T) {
	for _, stage := range []string{"begin", "setter"} {
		t.Run(stage, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "credentials.db")
			now := admissionTime()
			faults := &admissionFaults{}
			var fail atomic.Bool
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			faults.cancel = cancel
			var db *sql.DB
			if stage == "begin" {
				db = sql.OpenDB(factoryBeginConnector{admissionConnector{path: path, faults: faults}, &fail, cancel})
			} else {
				db = sql.OpenDB(admissionConnector{path: path, faults: faults})
			}
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxOpenConns(1)
			if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`PRAGMA busy_timeout=2000`); err != nil {
				t.Fatal(err)
			}
			repo, err := NewCredentialRepository(db, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			if stage == "begin" {
				fail.Store(true)
			} else {
				faults.cancelSetter.Store(true)
			}
			issued, err := repo.Issue(ctx, credentialGrant(now))
			if issued != nil || !errors.Is(err, context.Canceled) {
				t.Fatal("interrupted connection setup issued credential", err)
			}
			if stage == "begin" {
				if !errors.Is(err, errFactoryBeginInterrupted) || faults.closed.Load() == 0 {
					t.Fatal("uncertain native BEGIN pooled or cause lost")
				}
			} else {
				var timeout int
				if err := db.QueryRow(`PRAGMA busy_timeout`).Scan(&timeout); err != nil || timeout != 2000 {
					t.Fatal("effect-before-error busy setter not restored")
				}
			}
			var count int
			if err := db.QueryRow(`SELECT count(*) FROM factory_credentials`).Scan(&count); err != nil || count != 0 {
				t.Fatal("interrupted issue persisted row")
			}
			issueCredential(t, repo, credentialGrant(now))
		})
	}
}

func TestCredentialUnknownExpiredCorruptAndImmutable(t *testing.T) {
	now := admissionTime()
	repo := credentialRepo(t, filepath.Join(t.TempDir(), "credentials.db"), func() time.Time { return now })
	old := issueCredential(t, repo, credentialGrant(now))
	if _, err := repo.Rotate(admissionContext(t), "missing", now.Add(time.Hour)); !errors.Is(err, ErrCredentialInactive) {
		t.Fatal("missing rotation source accepted")
	}
	now = now.Add(time.Hour)
	if issued, err := repo.Rotate(admissionContext(t), old.ID, now.Add(time.Hour)); issued != nil || !errors.Is(err, ErrCredentialInactive) {
		t.Fatal("expired rotation source accepted")
	}
	now = now.Add(-time.Hour)
	for _, query := range []string{`UPDATE factory_credentials SET grant_json='{}'`, `UPDATE factory_credentials SET token_hash=zeroblob(32)`, `DELETE FROM factory_credentials`} {
		if _, err := repo.db.Exec(query); err == nil {
			t.Fatal("immutable credential data changed")
		}
	}
	// A malformed retained row is a storage fault, never a permissive fallback.
	if _, err := repo.db.Exec(`DROP TRIGGER factory_credentials_immutable; UPDATE factory_credentials SET grant_json='{'`); err != nil {
		t.Fatal(err)
	}
	if principal, err := repo.Authenticate(admissionContext(t), old.Token); principal != nil || err == nil {
		t.Fatal("corrupt credential authenticated")
	}
	if issued, err := repo.Rotate(admissionContext(t), old.ID, now.Add(time.Hour)); issued != nil || err == nil {
		t.Fatal("corrupt source rotated")
	}
	if _, err := NewCredentialRepository(repo.db, nil); err == nil {
		t.Fatal("missing clock accepted")
	}
	if _, err := NewCredentialRepository(nil, time.Now); err == nil {
		t.Fatal("missing database accepted")
	}
	bad := credentialGrant(now)
	bad.CallerScopes[0].Operations = []authority.Operation{authority.ReportAttempt}
	if issued, err := repo.Issue(admissionContext(t), bad); issued != nil || !errors.Is(err, authority.ErrInvalidGrant) {
		t.Fatal("cross-kind grant issued")
	}
}
