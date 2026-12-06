package repository

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"granja/internal/implementation"
)

var (
	ErrFactoryProfileConflict    = errors.New("profile revision already binds a different definition")
	ErrFactoryProfileUnavailable = errors.New("project profile selection is unavailable")
)

// ProjectProfiles is trusted server configuration, not request JSON or caller
// authentication. Revisions maps allowed profile IDs to exact published revisions;
// there is no implicit latest version. An empty default permits explicit selection
// only; an empty map denies all new runs for this project.
type ProjectProfiles struct {
	DefaultProfileID string
	Revisions        map[string]string
}

type FactoryProfileRepository struct {
	db       *sql.DB
	projects map[string]ProjectProfiles
}

// NewFactoryProfileRepository owns a copy of configuration, not the caller's DB.
// Replace the repository/configuration to change selection for future runs.
func NewFactoryProfileRepository(db *sql.DB, projects map[string]ProjectProfiles) (*FactoryProfileRepository, error) {
	owned := make(map[string]ProjectProfiles, len(projects))
	for projectID, config := range projects {
		if !validProfileIdentity(projectID) || (config.DefaultProfileID != "" && !validProfileIdentity(config.DefaultProfileID)) {
			return nil, errors.New("project profile configuration contains an invalid identity")
		}
		revisions := make(map[string]string, len(config.Revisions))
		for profileID, revision := range config.Revisions {
			if !validProfileIdentity(profileID) || !validProfileIdentity(revision) {
				return nil, errors.New("project profile configuration contains an invalid reference")
			}
			revisions[profileID] = revision
		}
		if config.DefaultProfileID != "" {
			if _, allowed := revisions[config.DefaultProfileID]; !allowed {
				return nil, errors.New("project default profile must be allowed explicitly")
			}
		}
		owned[projectID] = ProjectProfiles{DefaultProfileID: config.DefaultProfileID, Revisions: revisions}
	}
	return &FactoryProfileRepository{db: db, projects: owned}, nil
}

// Publish accepts a complete non-secret profile from the trusted factory owner.
// Opaque JSON is retained, not qualified for execution or scanned for credentials.
// A revision is byte-immutable; same identity/content is a safe retry, including
// when a prior INSERT committed but its acknowledgment was lost. No external
// effect or project configuration update follows publication.
func (r *FactoryProfileRepository) Publish(ctx context.Context, policy AdmissionPolicy) error {
	if err := validateAdmissionProfile(policy); err != nil {
		return err
	}
	policyJSON, err := json.Marshal(policy)
	if err != nil {
		return err
	}
	conn, release, err := borrowImplementationConnection(ctx, r.db)
	if err != nil {
		return err
	}
	defer release()
	for {
		_, err = conn.ExecContext(ctx, `INSERT INTO factory_profile_revisions (profile_id, revision, policy, snapshot)
			VALUES (?, ?, ?, ?) ON CONFLICT (profile_id, revision) DO NOTHING`,
			policy.ProfileID, policy.Revision, policyJSON, []byte(policy.Snapshot))
		if err == nil {
			break
		}
		if err := waitForImplementationWrite(ctx, err); err != nil {
			return fmt.Errorf("publish profile; retry the same identity if outcome is uncertain: %w", err)
		}
	}
	retained, err := readFactoryProfile(conn.QueryRowContext(ctx, selectFactoryProfile, policy.ProfileID, policy.Revision), policy.ProfileID, policy.Revision)
	if err != nil {
		return err
	}
	if !bytes.Equal(retained.Snapshot, policy.Snapshot) || retained.Defaults != policy.Defaults || retained.Ceilings != policy.Ceilings {
		return ErrFactoryProfileConflict
	}
	return nil
}

// Admit selects a policy only after the existing caller/key/digest lookup. Caller
// authentication and access rechecks remain external preconditions, including
// for replay; project allowlists here govern new runs, not retroactive revocation.
func (r *FactoryProfileRepository) Admit(ctx context.Context, caller, key string, request []byte, acceptedAt time.Time) (*RunAdmission, error) {
	return NewRunAdmissionRepository(r.db).admit(ctx, caller, key, request, AdmissionPolicy{}, acceptedAt, r)
}

func (r *FactoryProfileRepository) resolve(ctx context.Context, tx *sql.Tx, projectID, requestedID string) (AdmissionPolicy, error) {
	config, found := r.projects[projectID]
	if !found {
		return AdmissionPolicy{}, ErrFactoryProfileUnavailable
	}
	selected := requestedID
	if selected == "" {
		selected = config.DefaultProfileID
	}
	revision, allowed := config.Revisions[selected]
	if !allowed {
		return AdmissionPolicy{}, ErrFactoryProfileUnavailable
	}
	return readFactoryProfile(tx.QueryRowContext(ctx, selectFactoryProfile, selected, revision), selected, revision)
}

const selectFactoryProfile = `SELECT policy, snapshot FROM factory_profile_revisions WHERE profile_id = ? AND revision = ?`

func readFactoryProfile(row *sql.Row, profileID, revision string) (AdmissionPolicy, error) {
	var policy AdmissionPolicy
	var metadata []byte
	if err := row.Scan(&metadata, &policy.Snapshot); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return AdmissionPolicy{}, ErrFactoryProfileUnavailable
		}
		return AdmissionPolicy{}, err
	}
	if err := json.Unmarshal(metadata, &policy); err != nil {
		return AdmissionPolicy{}, fmt.Errorf("decode retained profile: %w", err)
	}
	if policy.ProfileID != profileID || policy.Revision != revision {
		return AdmissionPolicy{}, errors.New("retained profile identity differs from its key")
	}
	if err := validateAdmissionProfile(policy); err != nil {
		return AdmissionPolicy{}, err
	}
	return policy, nil
}

func validProfileIdentity(identity string) bool {
	return utf8.ValidString(identity) && strings.TrimSpace(identity) != ""
}

func validateAdmissionProfile(policy AdmissionPolicy) error {
	snapshot := bytes.TrimSpace(policy.Snapshot)
	if !validProfileIdentity(policy.ProfileID) || !validProfileIdentity(policy.Revision) ||
		!utf8.Valid(policy.Snapshot) || !json.Valid(snapshot) || len(snapshot) == 0 || snapshot[0] != '{' {
		return errors.New("admission requires a pinned profile ID, revision and JSON object snapshot")
	}
	_, err := implementation.ResolveRequestLimits(implementation.Request{}, policy.Defaults, policy.Ceilings)
	return err
}
