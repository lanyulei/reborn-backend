package keycheck

import (
	"errors"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// Audit 认两条约定：kitconf.Master.key 与名为 internal_key 的字段；没声明的报出字段路径，声明过的放行，空值不算。
func TestAudit(t *testing.T) {
	t.Parallel()
	cfg := &kitconf.Plugin{WorkDir: "not-a-secret", TrustedKeys: []string{"also-not-a-secret"}}
	if err := Audit(cfg, nil); err != nil {
		t.Fatalf("config without shared keys: %v", err)
	}
	master := &kitconf.Master{Key: "m1,m0"}
	if err := Audit(master, nil); !errors.Is(err, ErrUndeclaredKey) || !strings.Contains(err.Error(), "key") {
		t.Fatalf("undeclared master key: %v", err)
	}
	if err := Audit(master, []Key{{Name: Master, Secret: "m1,m0"}}); err != nil {
		t.Fatalf("declared master key: %v", err)
	}
	if err := Audit(&kitconf.Master{}, nil); err != nil {
		t.Fatalf("empty master key must not count: %v", err)
	}
	if err := Audit(nil, nil); err != nil {
		t.Fatalf("nil config: %v", err)
	}
}
