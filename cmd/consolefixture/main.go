// Command consolefixture creates disposable test data for the operator console.
// Run from the repository root: consolefixture seed NEW_DB; consolefixture advance DB.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"granja/internal/implementation"
	"granja/internal/repository"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if len(args) != 2 || (args[0] != "seed" && args[0] != "advance") || strings.TrimSpace(args[1]) == "" || strings.ContainsAny(args[1], "?#") || strings.HasPrefix(args[1], "file:") {
		return errors.New("usage: consolefixture seed NEW_DB | advance DB")
	}
	path, err := filepath.Abs(args[1])
	if err != nil {
		return err
	}
	ctx := context.Background()
	if args[0] == "advance" {
		// Open without creation or migrations, even if the caller mistyped the path.
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errors.New("expected a fixture database file")
		}
		u := url.URL{Scheme: "file", Path: path, RawQuery: "mode=rw"}
		db, err := sql.Open("sqlite", u.String())
		if err != nil {
			return err
		}
		defer db.Close()
		control, err := repository.NewRunControlRepository(db, time.Now)
		if err != nil {
			return err
		}
		return shutdown(ctx, control, implementation.Observed(implementation.EffectObservationGone))
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	db, err := repository.OpenSQLite(path)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := repository.RunMigrations(ctx, db, "migrations"); err != nil {
		return err
	}
	ids, err := seed(ctx, db, path)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(ids)
}

const shutdownID = "console-fixture-shutdown"

func shutdown(ctx context.Context, control *repository.RunControlRepository, event implementation.EffectEvent) error {
	pending, err := control.PendingWork(ctx)
	if err != nil {
		return err
	}
	var operation string
	for _, effect := range pending.Effects {
		if effect.RunTerminal && effect.InvocationID == shutdownID && effect.Kind == "abort" && effect.Connector == "console-fixture" {
			if operation != "" {
				return errors.New("ambiguous fixture shutdown")
			}
			operation = effect.OperationID
		}
	}
	if operation == "" {
		return errors.New("no pending fixture shutdown")
	}
	return control.RecordShutdown(ctx, operation, event)
}
