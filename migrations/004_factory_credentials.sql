-- Internal-only credential registry; no public issuance or route integration.
CREATE TABLE IF NOT EXISTS factory_credentials (
    id TEXT PRIMARY KEY NOT NULL,
    token_hash BLOB NOT NULL UNIQUE CHECK (length(token_hash) = 32),
    grant_json BLOB NOT NULL,
    revoked INTEGER NOT NULL DEFAULT 0 CHECK (revoked IN (0, 1))
);

CREATE TRIGGER IF NOT EXISTS factory_credentials_immutable
BEFORE UPDATE ON factory_credentials
WHEN NEW.id IS NOT OLD.id OR NEW.token_hash IS NOT OLD.token_hash
    OR NEW.grant_json IS NOT OLD.grant_json OR NEW.revoked < OLD.revoked
BEGIN
    SELECT RAISE(ABORT, 'credential grant is immutable');
END;

CREATE TRIGGER IF NOT EXISTS factory_credentials_no_delete
BEFORE DELETE ON factory_credentials
BEGIN
    SELECT RAISE(ABORT, 'credential retention policy is not configured');
END;
