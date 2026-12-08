package server

import (
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
)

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

// 审计落 jsonb：NUL 转义必须去掉（PG 拒绝 \u0000，且整批 COPY 会被一行拖垮）；字面文本 `\\u0000` 不动。
func TestStripNULEscape(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		`{"a":"b"}`:                `{"a":"b"}`,
		`{"a":"x\u0000y\u0000"}`:   `{"a":"xy"}`,
		`{"a":"\\u0000"}`:          `{"a":"\\u0000"}`,
		`{"a":"\\\u0000\"\u0001"}`: `{"a":"\\\"\u0001"}`,
	} {
		if got := string(stripNULEscape([]byte(in))); got != want {
			t.Errorf("stripNULEscape(%s) = %s, want %s", in, got, want)
		}
	}
	target, body := auditRequest(&v1.GetUserRequest{Id: "a\x00b"})
	if target != "ab" || body != `{"id":"ab"}` {
		t.Errorf("auditRequest(NUL id) = (%q, %s)", target, body)
	}
}
