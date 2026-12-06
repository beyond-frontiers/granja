package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"granja/internal/authority"
)

var errCredentialCommitAck = errors.New("fixture lost credential commit acknowledgment")

type credentialAckConnector struct {
	admissionConnector
	fail *atomic.Bool
}

func (c credentialAckConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.admissionConnector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &credentialAckConn{admissionFaultConn: conn.(*admissionFaultConn), fail: c.fail}, nil
}

type credentialAckConn struct {
	*admissionFaultConn
	fail *atomic.Bool
}

func (c *credentialAckConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.admissionFaultConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &credentialAckTx{Tx: tx, fail: c.fail}, nil
}

type credentialAckTx struct {
	driver.Tx
	fail *atomic.Bool
}

func (tx *credentialAckTx) Commit() error {
	if err := tx.Tx.Commit(); err != nil {
		return err
	}
	if tx.fail.Swap(false) {
		return errCredentialCommitAck
	}
	return nil
}

func TestCredentialLostCommitAcknowledgment(t *testing.T) {
	for _, operation := range []string{"issue", "revoke", "rotate"} {
		t.Run(operation, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "credentials.db")
			now := admissionTime()
			faults := &admissionFaults{}
			var fail atomic.Bool
			db := sql.OpenDB(credentialAckConnector{admissionConnector{path: path, faults: faults}, &fail})
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxOpenConns(1)
			if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
				t.Fatal(err)
			}
			repo, err := NewCredentialRepository(db, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			old := issueCredential(t, repo, credentialGrant(now))
			closed := faults.closed.Load()
			fail.Store(true)
			var issued *IssuedCredential
			switch operation {
			case "issue":
				issued, err = repo.Issue(admissionContext(t), credentialGrant(now))
			case "revoke":
				err = repo.Revoke(admissionContext(t), old.ID)
			case "rotate":
				issued, err = repo.Rotate(admissionContext(t), old.ID, now.Add(2*time.Hour))
			}
			if issued != nil || !errors.Is(err, errCredentialCommitAck) {
				t.Fatal("lost acknowledgment returned success/secret or lost cause", err)
			}
			if faults.closed.Load() <= closed {
				t.Fatal("uncertain commit connection retained")
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			// The actual native commit survives close/reopen; errors must not be
			// treated as proof that old credentials remain valid or rows absent.
			observer := credentialRepo(t, path, func() time.Time { return now })
			var total, active int
			if err := observer.db.QueryRow(`SELECT count(*),sum(CASE WHEN revoked=0 THEN 1 ELSE 0 END) FROM factory_credentials`).Scan(&total, &active); err != nil {
				t.Fatal(err)
			}
			wantTotal, wantActive := 2, 1
			if operation == "issue" {
				wantActive = 2
			}
			if operation == "revoke" {
				wantTotal = 1
				wantActive = 0
			}
			if total != wantTotal || active != wantActive {
				t.Fatalf("committed outcome compensated/lost: rows=%d active=%d", total, active)
			}
			p, authErr := observer.Authenticate(admissionContext(t), old.Token)
			if operation == "issue" {
				if p == nil || authErr != nil {
					t.Fatal("failed issue changed source credential")
				}
			} else if p != nil || !errors.Is(authErr, authority.ErrUnauthenticated) {
				t.Fatal("committed revocation lost after failed acknowledgment")
			}
			if operation == "revoke" {
				if err := observer.Revoke(admissionContext(t), old.ID); err != nil {
					t.Fatal("idempotent revocation could not reconcile acknowledgment")
				}
			}
			if operation == "rotate" {
				if replacement, err := observer.Rotate(admissionContext(t), old.ID, now.Add(time.Hour)); replacement != nil || !errors.Is(err, ErrCredentialInactive) {
					t.Fatal("uncertain rotation retried into second usable secret")
				}
			}
		})
	}
}

func TestCredentialFailedRollbackDiscardsConnection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.db")
	now := admissionTime()
	faults := &admissionFaults{}
	db := admissionFaultDB(t, path, faults)
	repo, err := NewCredentialRepository(db, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	old := issueCredential(t, repo, credentialGrant(now))
	closed := faults.closed.Load()
	if _, err := db.Exec(`CREATE TRIGGER credential_revoke_failure BEFORE UPDATE ON factory_credentials WHEN NEW.revoked=1 BEGIN SELECT RAISE(ABORT,'fixture revoke failure'); END`); err != nil {
		t.Fatal(err)
	}
	faults.failRollback.Store(true)
	if replacement, err := repo.Rotate(admissionContext(t), old.ID, now.Add(time.Hour)); replacement != nil || err == nil {
		t.Fatal("failed rollback returned rotation success")
	}
	if faults.failRollback.Load() || faults.closed.Load() <= closed {
		t.Fatal("rollback failure not exercised or connection pooled")
	}
	observer := credentialRepo(t, path, func() time.Time { return now })
	var count int
	if err := observer.db.QueryRow(`SELECT count(*) FROM factory_credentials`).Scan(&count); err != nil || count != 1 {
		t.Fatal("uncommitted replacement retained")
	}
	if _, err := observer.Authenticate(admissionContext(t), old.Token); err != nil {
		t.Fatal("failed rollback altered old credential")
	}
	issueCredential(t, observer, credentialGrant(now))
}
