package server

import "testing"

func TestAuditSecretFieldRegex(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"password", "secret", "token", "api_key", "ssh_key", "client_key", "sign_secret", "become_secret", "access_token", "smtp_password", "webhook_secret", "credential", "credentials", "kubeconfig", "headers", "authorization", "plaintext"} {
		if !auditSecretField.MatchString(name) {
			t.Errorf("%q must be masked", name)
		}
	}
	for _, name := range []string{"key", "definition_key", "workflow_key", "group_key", "dedup_key", "credential_id", "token_prefix", "keys", "definition_keys", "public_key_fingerprint", "tokenize"} {
		if auditSecretField.MatchString(name) {
			t.Errorf("%q must NOT be masked (business identifier)", name)
		}
	}
	for _, key := range []string{"X-API-Key", "X-Auth-Token", "PRIVATE-TOKEN", "X-Amz-Security-Token", "X-Secret", "Api-Key", "apiKey", "Authorization", "Cookie", "password"} {
		if !auditSecretKey.MatchString(key) {
			t.Errorf("map key %q must be masked", key)
		}
	}
	for _, key := range []string{"Content-Type", "X-Request-Id", "namespace", "cluster", "User-Agent"} {
		if auditSecretKey.MatchString(key) {
			t.Errorf("map key %q must NOT be masked", key)
		}
	}
}
