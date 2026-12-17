package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"granja/internal/authority"
	"granja/internal/repository"
)

func TestOperatorCommand(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "g.db")
	db, err := repository.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := repository.RunMigrations(ctx, db, "../../migrations"); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store, err := repository.NewCredentialRepository(db, clock)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	command := func(args ...string) error {
		out.Reset()
		return run(ctx, path, args, &out, clock)
	}
	reject := func(args ...string) {
		t.Helper()
		if command(args...) == nil || out.Len() != 0 {
			t.Fatal("unexpected command success or output")
		}
	}
	read := func(file string) (string, string) {
		t.Helper()
		info, err := os.Stat(file)
		if err != nil || info.Mode().Perm() != 0600 {
			t.Fatal("expected private token file")
		}
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		p, err := store.Authenticate(ctx, string(raw))
		if err != nil {
			t.Fatal("issued token rejected")
		}
		if out.String() != p.CredentialID+"\n" {
			t.Fatal("stdout must contain only credential ID")
		}
		g := p.Grant
		if g.Kind != authority.Operator || len(g.OperatorScope.Operations) != 1 || g.OperatorScope.Operations[0] != authority.ObserveFactory || !g.ExpiresAt.Equal(now.Add(24*time.Hour)) {
			t.Fatal("wrong operator scope or expiry")
		}
		return p.CredentialID, string(raw)
	}
	inactive := func(token string) {
		t.Helper()
		if _, err := store.Authenticate(ctx, token); !errors.Is(err, authority.ErrUnauthenticated) {
			t.Fatal("old token still accepted")
		}
	}
	first, second := filepath.Join(dir, "first"), filepath.Join(dir, "second")
	reject()
	reject("issue")
	reject("issue", first, "caller")
	reject("rotate", first)
	reject("revoke")
	reject("unknown", first)
	if err := command("issue", first); err != nil {
		t.Fatal(err)
	}
	id, token := read(first)
	reject("rotate", id, first)
	if data, err := os.ReadFile(first); err != nil || string(data) != token {
		t.Fatal("overwrote existing file")
	}
	now = now.Add(time.Hour)
	if err := command("rotate", id, second); err != nil {
		t.Fatal(err)
	}
	newID, replacement := read(second)
	inactive(token)
	if err := command("revoke", newID); err != nil || out.Len() != 0 {
		t.Fatal("revoke failed or produced output")
	}
	inactive(replacement)
	unused := filepath.Join(dir, "unused")
	reject("rotate", newID, unused)
	for _, g := range []authority.Grant{
		{Kind: authority.Caller, CallerScopes: []authority.CallerScope{{ProjectID: "p", ProfileID: "f", Operations: []authority.Operation{authority.ReadRun}}}},
		{Kind: authority.Worker, WorkerScope: &authority.WorkerScope{ProjectID: "p", ProfileID: "f", RunID: "r", TaskID: "t", AttemptID: "a", Operations: []authority.Operation{authority.ReportAttempt}}},
	} {
		g.SubjectID, g.ExpiresAt = "fixture", now.Add(time.Hour)
		other, err := store.Issue(ctx, g)
		if err != nil {
			t.Fatal(err)
		}
		for _, args := range [][]string{{"rotate", other.ID, unused}, {"revoke", other.ID}} {
			if command(args...) == nil || out.Len() != 0 {
				t.Fatalf("accepted %s %s", g.Kind, args[0])
			}
			if _, err := store.Authenticate(ctx, other.Token); err != nil {
				t.Fatal("changed non-operator credential")
			}
		}
	}
	if _, err := os.Stat(unused); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("left failed output behind")
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM factory_credentials").Scan(&count); err != nil || count != 4 {
		t.Fatal("unexpected credential count")
	}
	if err := command("revoke", token); err == nil || strings.Contains(err.Error()+out.String(), token) {
		t.Fatal("invalid ID echoed or accepted")
	}
}
