package runner

import (
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/job/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/jobcontract"
)

// runner.strict_host_key：缺省保持 accept-new（首次连接自动记录）；开启后目标主机与 Git 服务器都只认
// known_hosts 里已有的公钥。
func TestStrictHostKey(t *testing.T) {
	const accept, strict = "StrictHostKeyChecking=accept-new", "StrictHostKeyChecking=yes"
	if got := sshCommonArgs("/kh", false); got != "-o "+accept+" -o UserKnownHostsFile=/kh" {
		t.Fatalf("default ssh args = %q", got)
	}
	if got := sshCommonArgs("/kh", true); got != "-o "+strict+" -o UserKnownHostsFile=/kh" {
		t.Fatalf("strict ssh args = %q", got)
	}

	// 配置：不写即 false；写 true 才生效。
	token, _, _ := jobcontract.NewRunnerToken("018f0000-0000-7000-8000-000000000009")
	base := &conf.Runner{EngineUrl: "https://engine.example.com:8051", Token: token, WorkDir: "/dev/shm/job"}
	cfg, err := NewConfig(base, "1.0.0")
	if err != nil || cfg.StrictHostKey {
		t.Fatalf("default config: strict = %v, err = %v; want false", cfg != nil && cfg.StrictHostKey, err)
	}
	base.StrictHostKey = true
	strictCfg, err := NewConfig(base, "1.0.0")
	if err != nil || !strictCfg.StrictHostKey {
		t.Fatalf("strict config: %+v, %v", strictCfg, err)
	}

	// 清单（连接目标主机）与 git 环境（连接 Git 服务器）都跟随配置。
	for _, c := range []struct {
		cfg        *Config
		want, deny string
	}{{cfg, accept, strict}, {strictCfg, strict, accept}} {
		inventory, err := buildInventory(sampleTask(), c.cfg.KnownHosts, c.cfg.StrictHostKey)
		if err != nil {
			t.Fatal(err)
		}
		if s := string(inventory); !strings.Contains(s, c.want) || strings.Contains(s, c.deny) {
			t.Fatalf("inventory (strict = %v) lacks %q or still has %q:\n%s", c.cfg.StrictHostKey, c.want, c.deny, s)
		}
		env := strings.Join(gitEnv(c.cfg, "/work/job", sampleTask().Git, ""), "\n")
		if !strings.Contains(env, "GIT_SSH_COMMAND=ssh -o "+c.want+" -o UserKnownHostsFile=/dev/shm/job/known_hosts -o BatchMode=yes") {
			t.Fatalf("git env (strict = %v):\n%s", c.cfg.StrictHostKey, env)
		}
	}
}
