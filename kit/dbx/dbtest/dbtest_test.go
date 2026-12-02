package dbtest

import (
	"strings"
	"testing"
)

func TestCheckDSN(t *testing.T) {
	t.Parallel()
	if err := checkDSN("host=127.0.0.1 user=u dbname=reborn_test port=5432"); err != nil {
		t.Fatalf("a test database must pass: %v", err)
	}
	if err := checkDSN("host=127.0.0.1 user=u dbname=reborn port=5432"); err == nil || !strings.Contains(err.Error(), "reborn") {
		t.Fatalf("a non-test database must be refused, got %v", err)
	}
	if err := checkDSN("::not a dsn"); err == nil {
		t.Fatal("garbage must be refused")
	}
}

func TestDSN_SkipsWithoutEnv(t *testing.T) {
	t.Setenv("TEST_DATABASE_SOURCE", "")
	done := false
	t.Run("inner", func(t *testing.T) {
		DSN(t)
		done = true
	})
	if done {
		t.Fatal("DSN must skip the test when the variable is unset")
	}
}
