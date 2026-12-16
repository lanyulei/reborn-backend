package data

import (
	"testing"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/conf"
)

func TestNewCipherRequiresMasterKeyForEngine(t *testing.T) {
	engine, runner := conf.Roles{conf.RoleEngine: {}}, conf.Roles{conf.RoleRunner: {}}
	if _, err := NewCipher(engine, nil); err == nil {
		t.Fatal("the engine role must not start without a master key")
	}
	if _, err := NewCipher(engine, &conf.Notify{Master: &kitconf.Master{}}); err == nil {
		t.Fatal("an empty master key must be refused for the engine role")
	}
	// 执行节点不持有主密钥。
	if c, err := NewCipher(runner, nil); err != nil || c == nil {
		t.Fatalf("runner role: %v %v", c, err)
	}
	c, err := NewCipher(engine, &conf.Notify{Master: &kitconf.Master{Key: "unit-test-master-key-0123456789abcdef"}})
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := c.Seal("secret")
	if err != nil || string(sealed) == "secret" {
		t.Fatalf("seal: %q %v", sealed, err)
	}
	if plain, err := c.Open(sealed); err != nil || plain != "secret" {
		t.Fatalf("open: %q %v", plain, err)
	}
	if _, err := c.Open([]byte("garbage")); err == nil {
		t.Fatal("garbage must not open")
	}
}

func TestNewDataWithoutEngineRole(t *testing.T) {
	d, cleanup, err := NewData(conf.Roles{conf.RoleRunner: {}}, nil)
	if err != nil || d.Pool != nil {
		t.Fatalf("a runner-only process must not connect to the database: %v %v", d, err)
	}
	cleanup()
	if err := d.Ping(); err != nil {
		t.Fatalf("ping without a pool: %v", err)
	}
}

func TestSQLHelpers(t *testing.T) {
	if got := quote("it's"); got != "'it''s'" {
		t.Fatalf("quote = %s", got)
	}
	if got := runKinds(provisioncontract.RunWritesState); len(got) != 2 || got[0] != provisioncontract.RunApply || got[1] != provisioncontract.RunSync {
		t.Fatalf("state-writing kinds = %v", got)
	}
	if got := runKinds(provisioncontract.RunWritesCloud); len(got) != 1 || got[0] != provisioncontract.RunApply {
		t.Fatalf("cloud-writing kinds = %v", got)
	}
	if got := runKinds(func(string) bool { return false }); got == nil || len(got) != 0 {
		t.Fatalf("no kinds must be an empty (non-nil) array argument: %#v", got)
	}
}
