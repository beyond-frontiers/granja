package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"granja/internal/authority"
)

func credentialGrant(now time.Time) authority.Grant {
	return authority.Grant{SubjectID: "alice", Kind: authority.Caller, ExpiresAt: now.Add(time.Hour), CallerScopes: []authority.CallerScope{{ProjectID: "project", ProfileID: "fixture", Operations: []authority.Operation{authority.SubmitRun, authority.ReadRun, authority.ReadArtifact}}}}
}
func credentialRepo(t *testing.T, dbPath string, now func() time.Time) *CredentialRepository {
	t.Helper()
	repo, err := NewCredentialRepository(admissionDB(t, dbPath, true), now)
	if err != nil {
		t.Fatal(err)
	}
	return repo
}
func issueCredential(t *testing.T, repo *CredentialRepository, grant authority.Grant) *IssuedCredential {
	t.Helper()
	issued, err := repo.Issue(admissionContext(t), grant)
	if err != nil || issued == nil {
		t.Fatal("credential issuance failed", err)
	}
	return issued
}
func TestCredentialHashExpiryRevocationRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.db")
	now := admissionTime()
	clock := func() time.Time { return now }
	repo := credentialRepo(t, path, clock)
	grant := credentialGrant(now)
	issued := issueCredential(t, repo, grant)
	p, err := repo.Authenticate(admissionContext(t), issued.Token)
	if err != nil || p.Grant.SubjectID != "alice" {
		t.Fatal("issued credential not authenticated")
	}
	var verifier, stored []byte
	if err := repo.db.QueryRow(`SELECT token_hash, grant_json FROM factory_credentials WHERE id = ?`, issued.ID).Scan(&verifier, &stored); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte(issued.Token))
	if !bytes.Equal(verifier, hash[:]) || bytes.Contains(stored, []byte(issued.Token)) {
		t.Fatal("credential secret persisted")
	}
	encoded, _ := json.Marshal(issued)
	if bytes.Contains(encoded, []byte(issued.Token)) || strings.Contains(fmt.Sprintf("%+v %#v", *issued, *issued), issued.Token) {
		t.Fatal("implicit credential formatting exposed secret")
	}
	grant.CallerScopes[0].Operations[0] = authority.ReportAttempt
	if _, err := repo.Authorize(admissionContext(t), issued.Token, authority.SubmitRun, authority.Target{ProjectID: "project", ProfileID: "fixture"}); err != nil {
		t.Fatal("stored grant aliases issuer memory")
	}
	now = p.Grant.ExpiresAt
	if p, err := repo.Authenticate(admissionContext(t), issued.Token); p != nil || !errors.Is(err, authority.ErrUnauthenticated) {
		t.Fatal("expiry equality authenticated")
	}
	now = admissionTime()
	other := credentialRepo(t, path, clock)
	if err := other.Revoke(admissionContext(t), issued.ID); err != nil {
		t.Fatal(err)
	}
	if err := other.Revoke(admissionContext(t), issued.ID); err != nil {
		t.Fatal("revocation not idempotent")
	}
	if p, err := repo.Authenticate(admissionContext(t), issued.Token); p != nil || !errors.Is(err, authority.ErrUnauthenticated) {
		t.Fatal("committed revocation not visible across handles")
	}
	if err := repo.db.Close(); err != nil {
		t.Fatal(err)
	}
	repo = credentialRepo(t, path, clock)
	if p, err := repo.Authenticate(admissionContext(t), issued.Token); p != nil || !errors.Is(err, authority.ErrUnauthenticated) {
		t.Fatal("revocation lost after reopen")
	}
	for _, token := range []string{"", "bad", "granja_" + strings.Repeat("a", 43), issued.Token + "=", " " + issued.Token} {
		if p, err := repo.Authenticate(admissionContext(t), token); p != nil || !errors.Is(err, authority.ErrUnauthenticated) {
			t.Fatal("malformed/unknown token authenticated")
		}
	}
}
func TestCredentialRotationConcurrent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials.db")
	now := admissionTime()
	clock := func() time.Time { return now }
	repo := credentialRepo(t, path, clock)
	old := issueCredential(t, repo, credentialGrant(now))
	const n = 8
	repos := make([]*CredentialRepository, n)
	for i := range repos {
		repos[i] = credentialRepo(t, path, clock)
	}
	issued := make([]*IssuedCredential, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	ctx := admissionContext(t)
	for i := range repos {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			issued[i], errs[i] = repos[i].Rotate(ctx, old.ID, now.Add(2*time.Hour))
		}(i)
	}
	close(start)
	wg.Wait()
	winners := 0
	for i, err := range errs {
		if err == nil {
			winners++
			p, e := repo.Authenticate(ctx, issued[i].Token)
			if e != nil || p.Grant.SubjectID != "alice" || !p.Grant.ExpiresAt.Equal(now.Add(2*time.Hour)) {
				t.Fatal("replacement invalid")
			}
			if len(p.Grant.CallerScopes) != 1 || p.Grant.CallerScopes[0].ProfileID != "fixture" {
				t.Fatal("rotation changed scope")
			}
		} else if issued[i] != nil || !errors.Is(err, ErrCredentialInactive) {
			t.Fatal("unexpected rotation loser", err)
		}
	}
	if winners != 1 {
		t.Fatalf("rotation winners=%d", winners)
	}
	if p, err := repo.Authenticate(ctx, old.Token); p != nil || !errors.Is(err, authority.ErrUnauthenticated) {
		t.Fatal("old credential survived rotation")
	}
	var total, active int
	if err := repo.db.QueryRow(`SELECT count(*),sum(CASE WHEN revoked=0 THEN 1 ELSE 0 END) FROM factory_credentials`).Scan(&total, &active); err != nil {
		t.Fatal(err)
	}
	if total != 2 || active != 1 {
		t.Fatalf("credential rows=%d active=%d", total, active)
	}
}
func TestCredentialFailuresAtomic(t *testing.T) {
	now := admissionTime()
	repo := credentialRepo(t, filepath.Join(t.TempDir(), "credentials.db"), func() time.Time { return now })
	old := issueCredential(t, repo, credentialGrant(now))
	if _, err := repo.db.Exec(`CREATE TRIGGER reject_rotation BEFORE UPDATE ON factory_credentials WHEN OLD.revoked=0 AND NEW.revoked=1 BEGIN SELECT RAISE(ABORT,'fixture rotation failure'); END`); err != nil {
		t.Fatal(err)
	}
	if issued, err := repo.Rotate(admissionContext(t), old.ID, now.Add(2*time.Hour)); issued != nil || err == nil {
		t.Fatal("failed rotation returned secret/success")
	}
	var count int
	if err := repo.db.QueryRow(`SELECT count(*) FROM factory_credentials`).Scan(&count); err != nil || count != 1 {
		t.Fatal("failed rotation left replacement row")
	}
	if _, err := repo.Authenticate(admissionContext(t), old.Token); err != nil {
		t.Fatal("failed rotation revoked old credential")
	}
	if _, err := repo.db.Exec(`DROP TRIGGER reject_rotation`); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if issued, err := repo.Issue(ctx, credentialGrant(now)); issued != nil || err == nil {
		t.Fatal("canceled issue reported success")
	}
	bad := credentialGrant(now)
	bad.ExpiresAt = time.Time{}
	if issued, err := repo.Issue(admissionContext(t), bad); issued != nil || err == nil {
		t.Fatal("missing expiry accepted")
	}
	if issued, err := repo.Rotate(admissionContext(t), old.ID, now); issued != nil || err == nil {
		t.Fatal("invalid replacement expiry accepted")
	}
	if _, err := repo.Authenticate(admissionContext(t), old.Token); err != nil {
		t.Fatal("invalid replacement modified old credential")
	}
	if _, err := repo.db.Exec(`UPDATE factory_credentials SET revoked=1 WHERE id=?`, old.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.db.Exec(`UPDATE factory_credentials SET revoked=0 WHERE id=?`, old.ID); err == nil {
		t.Fatal("revoked credential resurrected")
	}
	if err := repo.db.Close(); err != nil {
		t.Fatal(err)
	}
	if p, err := repo.Authenticate(admissionContext(t), old.Token); p != nil || err == nil {
		t.Fatal("closed store authenticated")
	}
}
