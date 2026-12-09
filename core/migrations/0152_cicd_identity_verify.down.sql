DROP TABLE IF EXISTS cicd_identity_log;
DROP TABLE IF EXISTS cicd_identity_state;
DROP INDEX IF EXISTS uk_cicd_identity_verified_external;
ALTER TABLE cicd_identity DROP COLUMN IF EXISTS verified;
ALTER TABLE cicd_scm_source DROP COLUMN IF EXISTS oauth_client_secret;
ALTER TABLE cicd_scm_source DROP COLUMN IF EXISTS oauth_client_id;
