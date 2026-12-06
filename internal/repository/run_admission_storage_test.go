package repository

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunAdmissionInvalidRetainedJSON(t *testing.T) {
	for _, column := range []string{"policy", "limits", "receipt"} {
		t.Run(column, func(t *testing.T) {
			db := admissionDB(t, filepath.Join(t.TempDir(), "admission.db"), true)
			repo := NewRunAdmissionRepository(db)
			first := mustAdmit(t, repo, "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime())
			// A damaged retained record must produce an error, not be replaced or
			// certified from current defaults. Column names are fixed test literals.
			if _, err := db.Exec("UPDATE implementation_runs SET "+column+" = ? WHERE id = ?", []byte("{"), first.Receipt.RunID); err != nil {
				t.Fatal(err)
			}
			if run, err := repo.Admit(admissionContext(t), "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime()); run != nil || err == nil {
				t.Fatal("damaged retained JSON reported successful replay")
			}
			admissionCounts(t, db, 1)
		})
	}
}

func TestRunAdmissionMissingSchemaDoesNotRetry(t *testing.T) {
	db := admissionDB(t, filepath.Join(t.TempDir(), "unmigrated.db"), false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	run, err := NewRunAdmissionRepository(db).Admit(ctx, "caller", "key", []byte(admissionRequest), admissionPolicy(), admissionTime())
	if run != nil || err == nil || !strings.Contains(err.Error(), "no such table") {
		t.Fatalf("missing schema reported acceptance or a different failure: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("non-contention error was retried")
	}
}
