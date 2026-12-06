package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// Native busy handlers can outlive ExecContext cancellation. Both publication
// and admission own contention waits in Go and restore the borrowed setting.
func borrowImplementationConnection(ctx context.Context, db *sql.DB) (*sql.Conn, func(), error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	var busyTimeout int
	if err := conn.QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	release := func() {
		defer conn.Close()
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := conn.ExecContext(cleanup, fmt.Sprintf(`PRAGMA busy_timeout = %d`, busyTimeout)); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}
	// Register cleanup before a setter that may take effect then report cancel.
	if _, err := conn.ExecContext(ctx, `PRAGMA busy_timeout = 0`); err != nil {
		release()
		return nil, nil, err
	}
	// OpenSQLite's one-time PRAGMA does not cover new pool connections.
	if _, err := conn.ExecContext(ctx, `PRAGMA foreign_keys = ON`); err != nil {
		release()
		return nil, nil, err
	}
	return conn, release, nil
}

// Only SQLite writer contention is retryable here, never arbitrary SQL errors.
func waitForImplementationWrite(ctx context.Context, err error) error {
	// SQLite can report SQLITE_INTERRUPT rather than wrapping ctx.Err(). Keep
	// the native cause while making deadline/cancellation attribution stable.
	if canceled := ctx.Err(); canceled != nil {
		return errors.Join(err, canceled)
	}
	var busy *sqlite.Error
	if !errors.As(err, &busy) || busy.Code()&0xff != sqlite3.SQLITE_BUSY {
		return err
	}
	timer := time.NewTimer(5 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
