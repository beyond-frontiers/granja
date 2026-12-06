CREATE TABLE IF NOT EXISTS factory_profile_revisions (
    profile_id TEXT NOT NULL,
    revision TEXT NOT NULL,
    policy BLOB NOT NULL,
    snapshot BLOB NOT NULL,
    PRIMARY KEY (profile_id, revision)
);

CREATE TRIGGER IF NOT EXISTS factory_profile_revisions_no_update
BEFORE UPDATE ON factory_profile_revisions
BEGIN
    SELECT RAISE(ABORT, 'factory profile revisions are immutable');
END;

CREATE TRIGGER IF NOT EXISTS factory_profile_revisions_no_delete
BEFORE DELETE ON factory_profile_revisions
BEGIN
    SELECT RAISE(ABORT, 'factory profile revisions are immutable');
END;
