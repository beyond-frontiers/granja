package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"modernc.org/sqlite"
)

var errAdmissionRollbackFixture = errors.New("fixture native rollback failure")

// These faults wrap real SQLite, retaining its optional driver interfaces so
// database/sql's automatic cancellation cleanup behaves as in production.
type admissionFaults struct {
	failRollback atomic.Bool
	failBinding  atomic.Bool
	cancelSetter atomic.Bool
	cancel       context.CancelFunc
	rolledBack   chan struct{}
	closed       atomic.Int64
}

type admissionConnector struct {
	path   string
	faults *admissionFaults
}

func (c admissionConnector) Driver() driver.Driver { return &sqlite.Driver{} }
func (c admissionConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.Driver().Open(c.path)
	if err != nil {
		return nil, err
	}
	return &admissionFaultConn{Conn: conn, faults: c.faults}, nil
}

type admissionFaultConn struct {
	driver.Conn
	faults *admissionFaults
}

func (c *admissionFaultConn) Close() error {
	err := c.Conn.Close()
	if err == nil {
		c.faults.closed.Add(1)
	}
	return err
}

func (c *admissionFaultConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if strings.Contains(query, "INSERT INTO implementation_run_keys") && c.faults.failBinding.Swap(false) {
		return nil, errors.New("fixture binding write failure")
	}
	result, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
	if err == nil && query == "PRAGMA busy_timeout = 0" && c.faults.cancelSetter.Swap(false) {
		// The native PRAGMA succeeded before the driver reported cancellation.
		c.faults.cancel()
		return nil, context.Canceled
	}
	return result, err
}
func (c *admissionFaultConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}
func (c *admissionFaultConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &admissionFaultTx{Tx: tx, faults: c.faults}, nil
}
func (c *admissionFaultConn) ResetSession(ctx context.Context) error {
	return c.Conn.(driver.SessionResetter).ResetSession(ctx)
}
func (c *admissionFaultConn) IsValid() bool { return c.Conn.(driver.Validator).IsValid() }

type admissionFaultTx struct {
	driver.Tx
	faults *admissionFaults
}

func (tx *admissionFaultTx) Rollback() error {
	if tx.faults.failRollback.Swap(false) {
		if tx.faults.rolledBack != nil {
			close(tx.faults.rolledBack)
		}
		return errAdmissionRollbackFixture
	}
	return tx.Tx.Rollback()
}

func admissionFaultDB(t *testing.T, path string, faults *admissionFaults) *sql.DB {
	t.Helper()
	db := sql.OpenDB(admissionConnector{path, faults})
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`PRAGMA journal_mode = WAL`); err != nil {
		t.Fatal(err)
	}
	if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestRunAdmissionFailedRollbackDiscardsConnection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admission.db")
	faults := &admissionFaults{}
	db := admissionFaultDB(t, path, faults)
	independent := admissionDB(t, path, false)
	faults.failBinding.Store(true)
	faults.failRollback.Store(true)
	run, err := NewRunAdmissionRepository(db).Admit(admissionContext(t), "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime())
	if run != nil || err == nil || !strings.Contains(err.Error(), "binding write failure") {
		t.Fatalf("primary failure lost: %v", err)
	}
	if faults.failRollback.Load() {
		t.Fatal("native rollback fault was not exercised")
	}
	admissionCounts(t, independent, 0)
	// An unclosed native transaction would keep SQLite's writer reservation.
	mustAdmit(t, NewRunAdmissionRepository(independent), "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime())
	admissionCounts(t, db, 1)
}

func TestRunAdmissionAutomaticRollbackFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admission.db")
	faults := &admissionFaults{rolledBack: make(chan struct{})}
	db := admissionFaultDB(t, path, faults)
	independent := admissionDB(t, path, false)
	if _, err := db.Exec(`CREATE TABLE rollback_probe (value TEXT)`); err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(admissionContext(t))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO rollback_probe VALUES ('uncommitted')`); err != nil {
		t.Fatal(err)
	}
	faults.failRollback.Store(true)
	cancel()
	select {
	case <-faults.rolledBack:
	case <-time.After(time.Second):
		t.Fatal("automatic rollback was not attempted")
	}
	if err := rollbackAdmission(ctx, conn, tx); !errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("expected automatic done state: %v", err)
	}
	if err := conn.PingContext(admissionContext(t)); !errors.Is(err, sql.ErrConnDone) {
		t.Fatalf("uncertain connection retained: %v", err)
	}
	var count int
	if err := independent.QueryRow(`SELECT count(*) FROM rollback_probe`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("uncommitted row retained: count=%d err=%v", count, err)
	}
	mustAdmit(t, NewRunAdmissionRepository(independent), "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime())
}

func TestRunAdmissionCanceledBusySetterRestoresSetting(t *testing.T) {
	faults := &admissionFaults{}
	db := admissionFaultDB(t, filepath.Join(t.TempDir(), "admission.db"), faults)
	if _, err := db.Exec(`PRAGMA busy_timeout = 2000`); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	faults.cancel = cancel
	faults.cancelSetter.Store(true)
	run, err := NewRunAdmissionRepository(db).Admit(ctx, "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime())
	if run != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("setter cancellation reported acceptance: %v", err)
	}
	var timeout int
	if err := db.QueryRow(`PRAGMA busy_timeout`).Scan(&timeout); err != nil || timeout != 2000 {
		t.Fatalf("busy handler not restored: timeout=%d err=%v", timeout, err)
	}
	admissionCounts(t, db, 0)
}
