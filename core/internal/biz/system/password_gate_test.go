package biz

import (
	"context"
	"errors"
	"testing"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
)

// presetReaderStub 记录调用次数的 PresetPasswordReader 桩。
type presetReaderStub struct {
	preset map[string]bool
	err    error
	calls  int
}

func (s *presetReaderStub) HasPresetPassword(_ context.Context, userID string) (bool, error) {
	s.calls++
	return s.preset[userID], s.err
}

// 开关关闭（缺省）：恒不要求改密，而且不读库——行为与没有这个开关时完全一致。
func TestPasswordChangeGate_DisabledByDefault(t *testing.T) {
	t.Parallel()
	reader := &presetReaderStub{preset: map[string]bool{"admin": true}}
	for _, c := range []*conf.Security{nil, {}, {ForcePasswordChange: "false"}, {ForcePasswordChange: " 0 "}} {
		gate, err := NewPasswordChangeGate(c, reader)
		if err != nil {
			t.Fatalf("NewPasswordChangeGate(%v) error = %v", c, err)
		}
		if gate.Enforced() {
			t.Fatalf("Enforced() = true for config %v, want false", c)
		}
		if required, err := gate.Required(context.Background(), "admin"); required || err != nil {
			t.Fatalf("Required() = (%v, %v) with the switch off, want (false, nil)", required, err)
		}
	}
	if reader.calls != 0 {
		t.Fatalf("the reader was called %d times with the switch off, want 0", reader.calls)
	}
	var nilGate *PasswordChangeGate
	if nilGate.Enforced() {
		t.Fatal("a nil gate must report not enforced")
	}
	if required, err := nilGate.Required(context.Background(), "admin"); required || err != nil {
		t.Fatalf("nil gate Required() = (%v, %v), want (false, nil)", required, err)
	}
}

// 开关开启：只有口令仍是预置初始口令的账号被要求改密；判定每次现查，改密后立即解除；读库失败向上报错。
func TestPasswordChangeGate_Enforced(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	reader := &presetReaderStub{preset: map[string]bool{"admin": true}}
	gate, err := NewPasswordChangeGate(&conf.Security{ForcePasswordChange: "true"}, reader)
	if err != nil || !gate.Enforced() {
		t.Fatal("Enforced() = false, want true")
	}
	if required, err := gate.Required(ctx, "admin"); !required || err != nil {
		t.Fatalf("Required(admin on preset password) = (%v, %v), want (true, nil)", required, err)
	}
	if required, err := gate.Required(ctx, "alice"); required || err != nil {
		t.Fatalf("Required(ordinary user) = (%v, %v), want (false, nil)", required, err)
	}
	// 没有主体不读库。
	calls := reader.calls
	if required, err := gate.Required(ctx, ""); required || err != nil || reader.calls != calls {
		t.Fatalf("Required(\"\") = (%v, %v), calls %d → %d; want (false, nil) without a read", required, err, calls, reader.calls)
	}
	// 改密后（库里的口令不再是预置值）下一次判定即放行：没有缓存。
	reader.preset["admin"] = false
	if required, err := gate.Required(ctx, "admin"); required || err != nil {
		t.Fatalf("Required(after change) = (%v, %v), want (false, nil)", required, err)
	}
	reader.err = errors.New("db down")
	if required, err := gate.Required(ctx, "admin"); required || err == nil {
		t.Fatalf("Required(reader error) = (%v, %v), want an error", required, err)
	}
}

// 认不出的取值是配置错误：装配失败，而不是悄悄当成关闭。
func TestPasswordChangeGate_RejectsBadSwitch(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{"yes please", "enabled", "2"} {
		if _, err := NewPasswordChangeGate(&conf.Security{ForcePasswordChange: raw}, &presetReaderStub{}); err == nil {
			t.Errorf("NewPasswordChangeGate(%q) must fail", raw)
		}
	}
	for _, raw := range []string{"true", "TRUE", "1", "t"} {
		if gate, err := NewPasswordChangeGate(&conf.Security{ForcePasswordChange: raw}, &presetReaderStub{}); err != nil || !gate.Enforced() {
			t.Errorf("NewPasswordChangeGate(%q) = enforced %v, %v; want on", raw, gate.Enforced(), err)
		}
	}
}
