package repository

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"granja/internal/authority"
)

func TestCredentialRotationPreservesCompleteGrant(t *testing.T) {
	now := admissionTime()
	caller := credentialGrant(now)
	caller.CallerScopes[0].Operations = []authority.Operation{authority.ReadRun}
	worker := authority.Grant{SubjectID: "worker", Kind: authority.Worker, ExpiresAt: now.Add(time.Hour), WorkerScope: &authority.WorkerScope{ProjectID: "project", ProfileID: "fixture", RunID: "run", TaskID: "task", AttemptID: "attempt", Operations: []authority.Operation{authority.ReportAttempt}}}
	for _, grant := range []authority.Grant{caller, worker} {
		t.Run(string(grant.Kind), func(t *testing.T) {
			repo := credentialRepo(t, filepath.Join(t.TempDir(), "credentials.db"), func() time.Time { return now })
			old := issueCredential(t, repo, grant)
			before, err := repo.Authenticate(admissionContext(t), old.Token)
			if err != nil {
				t.Fatal(err)
			}
			expiry := now.Add(2 * time.Hour)
			replacement, err := repo.Rotate(admissionContext(t), old.ID, expiry)
			if err != nil {
				t.Fatal(err)
			}
			after, err := repo.Authenticate(admissionContext(t), replacement.Token)
			if err != nil {
				t.Fatal(err)
			}
			before.Grant.ExpiresAt = expiry.UTC()
			if !reflect.DeepEqual(before.Grant, after.Grant) {
				t.Fatal("rotation changed authority beyond explicit expiry")
			}
			if old.Token == replacement.Token || old.ID == replacement.ID {
				t.Fatal("rotation reused credential material")
			}
		})
	}
}
