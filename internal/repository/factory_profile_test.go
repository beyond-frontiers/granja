package repository

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func profileConfig(revision string) map[string]ProjectProfiles {
	return map[string]ProjectProfiles{"project": {DefaultProfileID: "fixture", Revisions: map[string]string{"fixture": revision}}}
}

func profileRegistry(t *testing.T, db *sql.DB, config map[string]ProjectProfiles) *FactoryProfileRepository {
	t.Helper()
	repo, err := NewFactoryProfileRepository(db, config)
	if err != nil {
		t.Fatal(err)
	}
	return repo
}

func publishProfile(t *testing.T, repo *FactoryProfileRepository, profile AdmissionPolicy) {
	t.Helper()
	if err := repo.Publish(admissionContext(t), profile); err != nil {
		t.Fatal(err)
	}
}

func profileAdmit(t *testing.T, repo *FactoryProfileRepository, key string, body []byte) *RunAdmission {
	t.Helper()
	run, err := repo.Admit(admissionContext(t), "caller", key, body, admissionTime())
	if err != nil || run == nil {
		t.Fatalf("profile admission: present=%v error=%v", run != nil, err)
	}
	return run
}

func profileCount(t *testing.T, db *sql.DB, want int) {
	t.Helper()
	var count int
	if err := db.QueryRowContext(admissionContext(t), `SELECT count(*) FROM factory_profile_revisions`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("profile revisions: got %d, want %d", count, want)
	}
}

func TestFactoryProfilePinningAndReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profiles.db")
	db := admissionDB(t, path, true)
	config := profileConfig("revision-1")
	repo := profileRegistry(t, db, config)
	v1 := admissionPolicy()
	publishProfile(t, repo, v1)
	publishProfile(t, repo, v1)
	body := []byte(strings.Replace(admissionRequest, `"target":`, `"limits":{"max_task_attempts":2},"target":`, 1))
	first := profileAdmit(t, repo, "original", body)
	if !reflect.DeepEqual(first.Policy, v1) || first.Limits.MaxTaskAttempts != 2 {
		t.Fatal("default profile or effective override not pinned")
	}
	config["project"].Revisions["fixture"] = "missing"
	delete(config, "project")
	second := profileAdmit(t, repo, "copied-config", []byte(admissionRequest))
	if !reflect.DeepEqual(second.Policy, v1) {
		t.Fatal("registry aliases caller configuration")
	}

	v2 := admissionPolicy()
	v2.Revision = "revision-2"
	v2.Snapshot = []byte(`{"roles":{"implementer":"another-offline-fixture"}}`)
	v2.Defaults.MaxTaskAttempts = 1
	v2.Ceilings.MaxTaskAttempts = 1
	publishProfile(t, repo, v2)
	updated := profileRegistry(t, db, profileConfig("revision-2"))
	newRun := profileAdmit(t, updated, "new", []byte(admissionRequest))
	if !reflect.DeepEqual(newRun.Policy, v2) || newRun.Limits.MaxTaskAttempts != 1 {
		t.Fatal("new run did not select configured revision")
	}
	// New ceilings reject this body, but an already accepted key must replay
	// before consulting those ceilings (or selecting any current profile).
	replayed := profileAdmit(t, updated, "original", body)
	if !reflect.DeepEqual(first, replayed) {
		t.Fatal("policy update reinterpreted accepted binding")
	}
	if run, err := updated.Admit(admissionContext(t), "caller", "over-ceiling", body, admissionTime()); run != nil || err == nil {
		t.Fatal("new run bypassed new ceiling")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = admissionDB(t, path, false)
	denied := profileRegistry(t, db, nil)
	replayed, err := denied.Admit(admissionContext(t), "caller", "original", body, time.Time{})
	if err != nil || !reflect.DeepEqual(first, replayed) {
		t.Fatalf("reopen replay consulted removed config/clock: %v", err)
	}
	restored := profileAdmit(t, profileRegistry(t, db, profileConfig("revision-1")), "restored-profile", []byte(admissionRequest))
	if !reflect.DeepEqual(restored.Policy, v1) {
		t.Fatal("profile definition itself did not survive reopen exactly")
	}
	changed := []byte(strings.Replace(string(body), "specified change", "changed requirement", 1))
	if run, err := denied.Admit(admissionContext(t), "caller", "original", changed, time.Time{}); run != nil || !errors.Is(err, ErrRunAdmissionConflict) {
		t.Fatalf("removed config hid content conflict: %v", err)
	}
	profileCount(t, db, 2)
	admissionCounts(t, db, 4)
}

func TestFactoryProfileImmutablePublication(t *testing.T) {
	db := admissionDB(t, filepath.Join(t.TempDir(), "profiles.db"), true)
	repo := profileRegistry(t, db, profileConfig("revision-1"))
	policy := admissionPolicy()
	original := bytes.Clone(policy.Snapshot)
	publishProfile(t, repo, policy)
	policy.Snapshot[0] = '!'
	stored := profileAdmit(t, repo, "first", []byte(admissionRequest))
	if !bytes.Equal(stored.Policy.Snapshot, original) {
		t.Fatal("publication retained caller's mutable buffer")
	}
	for _, change := range []func(*AdmissionPolicy){
		func(p *AdmissionPolicy) { p.Snapshot = append(p.Snapshot, ' ') },
		func(p *AdmissionPolicy) { p.Defaults.MaxTaskAttempts = 2 },
		func(p *AdmissionPolicy) { p.Ceilings.ModelCostUSDCents++ },
	} {
		changed := admissionPolicy()
		change(&changed)
		if err := repo.Publish(admissionContext(t), changed); !errors.Is(err, ErrFactoryProfileConflict) {
			t.Fatalf("revision replaced or wrong error: %v", err)
		}
	}
	for _, query := range []string{`UPDATE factory_profile_revisions SET revision = 'changed'`, `DELETE FROM factory_profile_revisions`} {
		if _, err := db.Exec(query); err == nil {
			t.Fatal("immutable revision SQL mutation succeeded")
		}
	}
	profileCount(t, db, 1)
	if again := profileAdmit(t, repo, "again", []byte(admissionRequest)); !reflect.DeepEqual(again.Policy, stored.Policy) {
		t.Fatal("publication conflict/mutation changed definition")
	}
}

func TestFactoryProfileSelection(t *testing.T) {
	db := admissionDB(t, filepath.Join(t.TempDir(), "profiles.db"), true)
	config := profileConfig("revision-1")
	config["explicit-only"] = ProjectProfiles{Revisions: map[string]string{"fixture": "revision-1"}}
	config["unavailable"] = ProjectProfiles{DefaultProfileID: "fixture", Revisions: map[string]string{"fixture": "missing"}}
	config["permitted"] = ProjectProfiles{Revisions: map[string]string{"restricted": "revision-1"}}
	repo := profileRegistry(t, db, config)
	publishProfile(t, repo, admissionPolicy())
	restricted := admissionPolicy()
	restricted.ProfileID = "restricted"
	publishProfile(t, repo, restricted)
	explicit := strings.Replace(admissionRequest, `"target":`, `"factory_profile_id":"fixture","target":`, 1)
	run := profileAdmit(t, repo, "explicit", []byte(explicit))
	if run.Policy.Revision != "revision-1" {
		t.Fatal("explicit profile not selected")
	}
	explicitOnly := strings.Replace(explicit, `"project_id":"project"`, `"project_id":"explicit-only"`, 1)
	profileAdmit(t, repo, "explicit-only", []byte(explicitOnly))
	restrictedBody := strings.Replace(explicit, `"factory_profile_id":"fixture"`, `"factory_profile_id":"restricted"`, 1)
	permitted := strings.Replace(restrictedBody, `"project_id":"project"`, `"project_id":"permitted"`, 1)
	allowed := profileAdmit(t, repo, "permitted", []byte(permitted))
	if allowed.Policy.ProfileID != "restricted" {
		t.Fatal("published profile unavailable where allowed explicitly")
	}
	for name, body := range map[string]string{
		"published-but-denied": restrictedBody,
		"unknown-project":      strings.Replace(admissionRequest, `"project_id":"project"`, `"project_id":"unknown"`, 1),
		"unknown-profile":      strings.Replace(explicit, `"factory_profile_id":"fixture"`, `"factory_profile_id":"unknown"`, 1),
		"no-default":           strings.Replace(admissionRequest, `"project_id":"project"`, `"project_id":"explicit-only"`, 1),
		"missing-revision":     strings.Replace(admissionRequest, `"project_id":"project"`, `"project_id":"unavailable"`, 1),
	} {
		if run, err := repo.Admit(admissionContext(t), "caller", name, []byte(body), admissionTime()); run != nil || !errors.Is(err, ErrFactoryProfileUnavailable) {
			t.Fatalf("%s: present=%v error=%v", name, run != nil, err)
		}
	}
	injection := []byte(strings.Replace(admissionRequest, `"target":`, `"models":{"implementer":"caller-choice"},"target":`, 1))
	if run, err := repo.Admit(admissionContext(t), "caller", "injected", injection, admissionTime()); run != nil || err == nil {
		t.Fatal("caller supplied profile definition accepted")
	}
	admissionCounts(t, db, 3)
}

func TestFactoryProfileInvalidConfigurationAndPolicy(t *testing.T) {
	db := admissionDB(t, filepath.Join(t.TempDir(), "profiles.db"), true)
	for name, config := range map[string]map[string]ProjectProfiles{
		"blank-project":       {" ": {}},
		"blank-profile":       {"project": {Revisions: map[string]string{" ": "v1"}}},
		"blank-revision":      {"project": {Revisions: map[string]string{"fixture": " "}}},
		"default-not-allowed": {"project": {DefaultProfileID: "denied", Revisions: map[string]string{"fixture": "v1"}}},
		"blank-default":       {"project": {DefaultProfileID: " "}},
	} {
		if repo, err := NewFactoryProfileRepository(db, config); repo != nil || err == nil {
			t.Fatalf("%s config accepted", name)
		}
	}
	repo := profileRegistry(t, db, nil)
	for _, change := range []func(*AdmissionPolicy){
		func(p *AdmissionPolicy) { p.ProfileID = " " },
		func(p *AdmissionPolicy) { p.Revision = "" },
		func(p *AdmissionPolicy) { p.Snapshot = nil },
		func(p *AdmissionPolicy) { p.Snapshot = []byte(`null`) },
		func(p *AdmissionPolicy) { p.Snapshot = []byte(`[]`) },
		func(p *AdmissionPolicy) { p.Defaults.MaxTaskAttempts = 0 },
		func(p *AdmissionPolicy) { p.Ceilings.MaxFinalRepairRounds = -1 },
		func(p *AdmissionPolicy) { p.Defaults.ModelCostUSDCents++ },
	} {
		policy := admissionPolicy()
		change(&policy)
		if err := repo.Publish(admissionContext(t), policy); err == nil {
			t.Fatal("invalid publication accepted")
		}
	}
	profileCount(t, db, 0)
	admissionCounts(t, db, 0)
}

func TestFactoryProfileConcurrentHandles(t *testing.T) {
	for _, conflicting := range []bool{false, true} {
		t.Run(map[bool]string{false: "identical", true: "conflicting"}[conflicting], func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "profiles.db")
			db := admissionDB(t, path, true)
			const count = 10
			registries := make([]*FactoryProfileRepository, count)
			for i := range registries {
				registries[i] = profileRegistry(t, admissionDB(t, path, false), profileConfig("revision-1"))
			}
			start := make(chan struct{})
			errs := make([]error, count)
			var wg sync.WaitGroup
			ctx := admissionContext(t)
			for i := range registries {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					p := admissionPolicy()
					if conflicting && i%2 == 1 {
						p.Snapshot = []byte(`{"different":"offline-fixture"}`)
					}
					errs[i] = registries[i].Publish(ctx, p)
				}(i)
			}
			close(start)
			wg.Wait()
			succeeded := 0
			for _, err := range errs {
				if err == nil {
					succeeded++
				} else if !conflicting || !errors.Is(err, ErrFactoryProfileConflict) {
					t.Fatal(err)
				}
			}
			want := count
			if conflicting {
				want /= 2
			}
			if succeeded != want {
				t.Fatalf("publication successes=%d, want %d", succeeded, want)
			}
			profileCount(t, db, 1)
			runs := make([]*RunAdmission, count)
			for i := range registries {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					runs[i], errs[i] = registries[i].Admit(ctx, "caller", "key", []byte(admissionRequest), admissionTime())
				}(i)
			}
			wg.Wait()
			for i := range runs {
				if errs[i] != nil || !reflect.DeepEqual(runs[0], runs[i]) {
					t.Fatalf("different admission winners: %v", errs[i])
				}
			}
			admissionCounts(t, db, 1)
		})
	}
}

func TestFactoryProfileCancellationAndMigrations(t *testing.T) {
	db := admissionDB(t, filepath.Join(t.TempDir(), "profiles.db"), true)
	repo := profileRegistry(t, db, profileConfig("revision-1"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := repo.Publish(ctx, admissionPolicy()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled publication: %v", err)
	}
	profileCount(t, db, 0)
	publishProfile(t, repo, admissionPolicy())
	first := profileAdmit(t, repo, "key", []byte(admissionRequest))
	for range 2 {
		if err := RunMigrations(admissionContext(t), db, "../../migrations"); err != nil {
			t.Fatal(err)
		}
	}
	if again := profileAdmit(t, repo, "key", []byte(admissionRequest)); !reflect.DeepEqual(first, again) {
		t.Fatal("migration replay changed accepted record")
	}
	profileCount(t, db, 1)
}
