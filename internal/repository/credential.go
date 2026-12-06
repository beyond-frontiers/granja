package repository

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"granja/internal/authority"

	"github.com/google/uuid"
)

var ErrCredentialInactive = errors.New("credential is not active")

// CredentialRepository is an internal privileged issuance/revocation boundary.
// Its clock and grants must come from trusted server configuration, never payload.
// Revocation affects subsequent checks, not already authorized in-flight effects.
type CredentialRepository struct {
	db  *sql.DB
	now func() time.Time
}

func NewCredentialRepository(db *sql.DB, clock func() time.Time) (*CredentialRepository, error) {
	if db == nil || clock == nil {
		return nil, errors.New("credential store requires a database and server clock")
	}
	return &CredentialRepository{db: db, now: clock}, nil
}

// IssuedCredential returns secret material once. Explicitly extract Token for
// secure delivery; routine JSON/debug formatting deliberately redacts it.
type IssuedCredential struct {
	ID    string `json:"id"`
	Token string `json:"-"`
}

func (c IssuedCredential) String() string   { return "credential " + c.ID + " [secret redacted]" }
func (c IssuedCredential) GoString() string { return c.String() }

func newCredential() (*IssuedCredential, []byte, error) {
	var entropy [32]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return nil, nil, fmt.Errorf("generate credential: %w", err)
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return nil, nil, fmt.Errorf("generate credential id: %w", err)
	}
	issued := &IssuedCredential{ID: id.String(), Token: "granja_" + base64.RawURLEncoding.EncodeToString(entropy[:])}
	hash := sha256.Sum256([]byte(issued.Token))
	return issued, hash[:], nil
}
func credentialHash(token string) ([]byte, error) {
	if len(token) != 50 || !strings.HasPrefix(token, "granja_") {
		return nil, authority.ErrUnauthenticated
	}
	if decoded, err := base64.RawURLEncoding.Strict().DecodeString(token[7:]); err != nil || len(decoded) != 32 {
		return nil, authority.ErrUnauthenticated
	}
	hash := sha256.Sum256([]byte(token))
	return hash[:], nil
}
func decodeCredentialGrant(raw []byte) (authority.Grant, error) {
	var grant authority.Grant
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&grant); err != nil {
		return grant, fmt.Errorf("decode stored credential grant: %w", err)
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return grant, errors.New("stored credential grant has trailing data")
	}
	return grant, nil
}
func (r *CredentialRepository) Issue(ctx context.Context, grant authority.Grant) (*IssuedCredential, error) {
	grant.ExpiresAt = grant.ExpiresAt.UTC()
	if err := authority.ValidateGrant(grant, r.now()); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(grant)
	if err != nil {
		return nil, fmt.Errorf("encode credential grant: %w", err)
	}
	issued, hash, err := newCredential()
	if err != nil {
		return nil, err
	}
	conn, release, err := borrowImplementationConnection(ctx, r.db)
	if err != nil {
		return nil, err
	}
	defer release()
	tx, err := lockAdmission(ctx, conn)
	if err != nil {
		return nil, err
	}
	defer rollbackAdmission(ctx, conn, tx)
	if err := authority.ValidateGrant(grant, r.now()); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO factory_credentials(id,token_hash,grant_json) VALUES(?,?,?)`, issued.ID, hash, raw); err != nil {
		return nil, fmt.Errorf("persist credential: %w", err)
	}
	if err := tx.Commit(); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return nil, fmt.Errorf("commit credential; outcome may be unknown: %w", err)
	}
	return issued, nil
}

// Authenticate rereads the store; no principal or positive result is cached.
func (r *CredentialRepository) Authenticate(ctx context.Context, token string) (*authority.Principal, error) {
	hash, err := credentialHash(token)
	if err != nil {
		return nil, err
	}
	var id string
	var raw []byte
	err = r.db.QueryRowContext(ctx, `SELECT id,grant_json FROM factory_credentials WHERE token_hash=? AND revoked=0`, hash).Scan(&id, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authority.ErrUnauthenticated
	}
	if err != nil {
		return nil, fmt.Errorf("read credential: %w", err)
	}
	grant, err := decodeCredentialGrant(raw)
	if err != nil {
		return nil, err
	}
	if authority.ValidateGrant(grant, r.now()) != nil {
		return nil, authority.ErrUnauthenticated
	}
	return &authority.Principal{CredentialID: id, Grant: grant}, nil
}

// Authorize reauthenticates after potentially slow resource resolution, then
// checks the fixed operation against trusted resource ownership/attempt metadata.
func (r *CredentialRepository) Authorize(ctx context.Context, token string, op authority.Operation, target authority.Target) (*authority.Principal, error) {
	principal, err := r.Authenticate(ctx, token)
	if err != nil {
		return nil, err
	}
	now := r.now()
	if authority.ValidateGrant(principal.Grant, now) != nil {
		return nil, authority.ErrUnauthenticated
	}
	if err := authority.Authorize(principal.Grant, op, target, now); err != nil {
		return nil, err
	}
	return principal, nil
}
func (r *CredentialRepository) Revoke(ctx context.Context, id string) error {
	conn, release, err := borrowImplementationConnection(ctx, r.db)
	if err != nil {
		return err
	}
	defer release()
	tx, err := lockAdmission(ctx, conn)
	if err != nil {
		return err
	}
	defer rollbackAdmission(ctx, conn, tx)
	result, err := tx.ExecContext(ctx, `UPDATE factory_credentials SET revoked=1 WHERE id=?`, id)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrCredentialInactive
	}
	if err := tx.Commit(); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return fmt.Errorf("commit revocation; outcome may be unknown: %w", err)
	}
	return nil
}

// Rotate preserves the immutable grant except its explicitly configured expiry.
// An uncertain commit returns no secret; callers must not assume the old token
// remains active, compensate by deletion, or expect secret recovery on retry.
func (r *CredentialRepository) Rotate(ctx context.Context, id string, expiresAt time.Time) (*IssuedCredential, error) {
	conn, release, err := borrowImplementationConnection(ctx, r.db)
	if err != nil {
		return nil, err
	}
	defer release()
	// The existing helper reserves SQLite's file-wide writer lock with a no-op
	// update to implementation_runs. Full ordered migrations are required.
	tx, err := lockAdmission(ctx, conn)
	if err != nil {
		return nil, err
	}
	defer rollbackAdmission(ctx, conn, tx)
	var raw []byte
	err = tx.QueryRowContext(ctx, `SELECT grant_json FROM factory_credentials WHERE id=? AND revoked=0`, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrCredentialInactive
	}
	if err != nil {
		return nil, fmt.Errorf("read rotation source: %w", err)
	}
	grant, err := decodeCredentialGrant(raw)
	if err != nil {
		return nil, err
	}
	if authority.ValidateGrant(grant, r.now()) != nil {
		return nil, ErrCredentialInactive
	}
	grant.ExpiresAt = expiresAt.UTC()
	if err := authority.ValidateGrant(grant, r.now()); err != nil {
		return nil, err
	}
	raw, err = json.Marshal(grant)
	if err != nil {
		return nil, fmt.Errorf("encode replacement grant: %w", err)
	}
	issued, hash, err := newCredential()
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO factory_credentials(id,token_hash,grant_json) VALUES(?,?,?)`, issued.ID, hash, raw); err != nil {
		return nil, fmt.Errorf("persist replacement: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE factory_credentials SET revoked=1 WHERE id=? AND revoked=0`, id)
	if err != nil {
		return nil, fmt.Errorf("revoke rotation source: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if count != 1 {
		return nil, ErrCredentialInactive
	}
	if err := tx.Commit(); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return nil, fmt.Errorf("commit rotation; outcome may be unknown: %w", err)
	}
	return issued, nil
}
