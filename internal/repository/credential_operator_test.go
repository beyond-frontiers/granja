package repository

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"granja/internal/authority"
)

func TestOperatorCredentialRoundTrip(t *testing.T) {
	now := admissionTime().UTC()
	repo := credentialRepo(t, filepath.Join(t.TempDir(), "credentials.db"), func() time.Time { return now })
	grant := authority.Grant{
		SubjectID: "observer", Kind: authority.Operator, ExpiresAt: now.Add(time.Hour),
		OperatorScope: &authority.OperatorScope{Operations: []authority.Operation{authority.ObserveFactory}},
	}
	issued := issueCredential(t, repo, grant)
	principal, err := repo.Authorize(admissionContext(t), issued.Token, authority.ObserveFactory, authority.Target{})
	if err != nil {
		t.Fatal(err)
	}
	if principal.CredentialID != issued.ID || !reflect.DeepEqual(principal.Grant, grant) {
		t.Fatal("stored operator grant did not round-trip")
	}
}
