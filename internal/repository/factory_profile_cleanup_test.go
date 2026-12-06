package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
)

var errFactoryBeginInterrupted = errors.New("fixture native BEGIN interrupted")

type factoryBeginConnector struct {
	admissionConnector
	fail   *atomic.Bool
	cancel context.CancelFunc
}

func (c factoryBeginConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.admissionConnector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &factoryBeginConn{admissionFaultConn: conn.(*admissionFaultConn), fail: c.fail, cancel: c.cancel}, nil
}

type factoryBeginConn struct {
	*admissionFaultConn
	fail   *atomic.Bool
	cancel context.CancelFunc
}

func (c *factoryBeginConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.admissionFaultConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	if c.fail.Swap(false) {
		// BEGIN really succeeded, but the driver reports interruption without
		// giving database/sql a transaction handle for explicit rollback.
		c.cancel()
		return nil, errFactoryBeginInterrupted
	}
	return tx, nil
}

func TestFactoryProfileInterruptedBeginDiscardsConnection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profiles.db")
	faults := &admissionFaults{}
	var fail atomic.Bool
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db := sql.OpenDB(factoryBeginConnector{admissionConnector{path: path, faults: faults}, &fail, cancel})
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`PRAGMA journal_mode = WAL`); err != nil {
		t.Fatal(err)
	}
	if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
		t.Fatal(err)
	}
	repo := profileRegistry(t, db, profileConfig("revision-1"))
	publishProfile(t, repo, admissionPolicy())
	fail.Store(true)
	run, err := repo.Admit(ctx, "caller", "key", []byte(admissionRequest), admissionTime())
	if run != nil || !errors.Is(err, context.Canceled) || !errors.Is(err, errFactoryBeginInterrupted) {
		t.Errorf("interrupted BEGIN lost a cause or reported acceptance: %v", err)
	}
	if faults.closed.Load() == 0 {
		t.Error("connection with unacknowledged native BEGIN returned to pool")
	}
	admissionCounts(t, db, 0)
	profileAdmit(t, repo, "key", []byte(admissionRequest))
	admissionCounts(t, db, 1)
}
