package pluginhost

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/plugin/host"
)

// 安全基线是缺省要求：没有签名公钥、没有 cgroup 都启动失败，各有一个显式的开发环境放行开关。
func TestNewFromConfEnforcesSecurityBaseline(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "pc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	src := filepath.Join(root, "src")
	if err := os.Mkdir(src, 0o700); err != nil {
		t.Fatal(err)
	}
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	key := base64.StdEncoding.EncodeToString(pub)
	log := slog.New(slog.DiscardHandler)
	n := 0
	conf := func(mutate func(*kitconf.Plugin)) *kitconf.Plugin {
		n++
		c := &kitconf.Plugin{Enabled: true, WorkDir: filepath.Join(root, "w", strconv.Itoa(n)), SourceDir: src}
		mutate(c)
		return c
	}

	// 未启用：不构造任何东西。
	if h, cleanup, err := NewFromConf(&kitconf.Plugin{}, GroupCMDB, "cmdb", Limits{}, nil, log); h != nil || err != nil {
		t.Fatalf("disabled: %v %v", h, err)
	} else {
		cleanup()
	}

	for name, tc := range map[string]struct {
		conf *kitconf.Plugin
		want error
	}{
		"nothing configured":          {conf(func(*kitconf.Plugin) {}), ErrSignatureRequired},
		"keys but no cgroup":          {conf(func(c *kitconf.Plugin) { c.TrustedKeys = []string{key} }), ErrCgroupRequired},
		"unsigned allowed, no cgroup": {conf(func(c *kitconf.Plugin) { c.AllowUnsigned = true }), ErrCgroupRequired},
		"no-cgroup allowed, no keys":  {conf(func(c *kitconf.Plugin) { c.AllowNoCgroup = true }), ErrSignatureRequired},
		"cgroup configured but unusable": {conf(func(c *kitconf.Plugin) {
			c.TrustedKeys, c.CgroupParent = []string{key}, filepath.Join(root, "not-a-cgroup")
		}), ErrCgroupRequired},
	} {
		if _, _, err := NewFromConf(tc.conf, GroupCMDB, "cmdb", Limits{}, nil, log); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
	}
	for name, c := range map[string]*kitconf.Plugin{
		"bad key": conf(func(c *kitconf.Plugin) { c.TrustedKeys, c.AllowNoCgroup = []string{"not-a-key"}, true }),
		"missing source": conf(func(c *kitconf.Plugin) {
			c.SourceDir, c.AllowUnsigned, c.AllowNoCgroup = filepath.Join(root, "nope"), true, true
		}),
		"no work dir": {Enabled: true, SourceDir: src, AllowUnsigned: true, AllowNoCgroup: true},
	} {
		if _, _, err := NewFromConf(c, GroupCMDB, "cmdb", Limits{}, nil, log); err == nil {
			t.Errorf("%s: must fail", name)
		}
	}

	// 两个放行开关都打开（开发环境）：能起来，隔离是降级的，不要求签名。
	h, cleanup, err := NewFromConf(conf(func(c *kitconf.Plugin) { c.AllowUnsigned, c.AllowNoCgroup = true, true }), GroupCMDB, "cmdb", Limits{}, nil, log)
	if err != nil {
		t.Fatal(err)
	}
	if h.m.Isolation() != host.IsolationWatchdog || h.signatureRequired || h.instance == "" {
		t.Fatalf("dev host = isolation %s, signature required %v, instance %q", h.m.Isolation(), h.signatureRequired, h.instance)
	}
	cleanup()

	// 配了公钥、放行 cgroup：要求签名。
	h, cleanup, err = NewFromConf(conf(func(c *kitconf.Plugin) {
		c.TrustedKeys, c.AllowNoCgroup, c.InstanceId = []string{key}, true, "cmdb@custom"
	}), GroupCMDB, "cmdb", Limits{}, nil, log)
	if err != nil {
		t.Fatal(err)
	}
	if !h.signatureRequired || h.instance != "cmdb@custom" {
		t.Fatalf("signed host = signature required %v, instance %q", h.signatureRequired, h.instance)
	}
	cleanup()
}

// 分组的缺省上限不合法：装配失败，而不是等到加载某个包时才发现。
func TestNewFromConfRejectsInvalidDefaults(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "pc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	c := &kitconf.Plugin{Enabled: true, WorkDir: filepath.Join(root, "w"), SourceDir: root, AllowUnsigned: true, AllowNoCgroup: true}
	if _, _, err := NewFromConf(c, GroupCMDB, "cmdb", Limits{CallTimeoutMS: 1}, nil, slog.New(slog.DiscardHandler)); !errors.Is(err, ErrLimitsInvalid) {
		t.Fatalf("invalid defaults: %v", err)
	}
}
