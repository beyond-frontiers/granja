// Command operator manages factory.observe credentials in a migrated GRANJA_DB_PATH.
// Issue and rotate print only the credential ID. Load the new private file into
// the console server's environment without logging its contents.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"granja/internal/authority"
	"granja/internal/repository"
)

const usage = `usage: set GRANJA_DB_PATH to the migrated server database, then run:
  operator issue NEW_TOKEN_FILE
  operator rotate ID NEW_TOKEN_FILE
  operator revoke ID
Issue and rotate print the ID and write a 24-hour token to a new private file.`

func main() {
	if err := run(context.Background(), os.Getenv("GRANJA_DB_PATH"), os.Args[1:], os.Stdout, time.Now); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, path string, args []string, out io.Writer, now func() time.Time) error {
	if path == "" || len(args) == 0 {
		return errors.New(usage)
	}
	action := args[0]
	argCount := map[string]int{"issue": 2, "rotate": 3, "revoke": 2}
	if len(args) != argCount[action] {
		return errors.New(usage)
	}

	// Never echo arguments, driver diagnostics or file paths to logs.
	db, err := repository.OpenSQLite(path)
	if err != nil {
		return errors.New("cannot open credential database")
	}
	defer db.Close()
	store, err := repository.NewCredentialRepository(db, now)
	if err != nil {
		return errors.New("cannot initialize credential store")
	}
	if action != "issue" {
		// Migration 004 makes IDs and grants immutable and forbids deletion.
		// A concurrent revocation cannot retarget this ID to another kind.
		var raw []byte
		var grant authority.Grant
		err := db.QueryRowContext(ctx, `SELECT grant_json FROM factory_credentials WHERE id=?`, args[1]).Scan(&raw)
		if err != nil || json.Unmarshal(raw, &grant) != nil || grant.Kind != authority.Operator {
			return errors.New("cannot verify operator credential")
		}
	}
	failed := errors.New("credential change failed; commit outcome may be unknown")
	if action == "revoke" {
		if store.Revoke(ctx, args[1]) != nil {
			return failed
		}
		return nil
	}

	// Reserve the destination before potentially invalidating the old token.
	file, err := os.OpenFile(args[len(args)-1], os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return errors.New("cannot create private token file")
	}
	expires := now().Add(24 * time.Hour)
	var issued *repository.IssuedCredential
	if action == "issue" {
		issued, err = store.Issue(ctx, authority.Grant{
			SubjectID: "operator", Kind: authority.Operator, ExpiresAt: expires,
			OperatorScope: &authority.OperatorScope{Operations: []authority.Operation{authority.ObserveFactory}},
		})
	} else {
		issued, err = store.Rotate(ctx, args[1], expires)
	}
	if err != nil {
		file.Close()
		os.Remove(file.Name())
		return failed
	}
	_, writeErr := file.WriteString(issued.Token)
	closeErr := file.Close()
	if _, err := fmt.Fprintln(out, issued.ID); err != nil {
		return errors.New("credential committed but ID output failed")
	}
	if writeErr != nil || closeErr != nil {
		return errors.New("token delivery failed; revoke the printed ID")
	}
	return nil
}
