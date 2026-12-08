package main

import (
	"testing"

	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/bootstrap"
)

// 开箱相关的两个开关在随仓库发布的配置里缺省关闭（= 行为不变），并且能用环境变量打开：
// security.force_password_change（字符串开关：环境变量经占位符注入的值恒为字符串，bool 字段会解码失败）与
// data.schema_check。
func TestShippedConfigFirstRunSwitches(t *testing.T) {
	load := func(t *testing.T) *conf.Bootstrap {
		t.Helper()
		var bc conf.Bootstrap
		if err := bootstrap.Load("../../configs", &bc); err != nil {
			t.Fatalf("bootstrap.Load() error = %v", err)
		}
		return &bc
	}
	t.Run("defaults", func(t *testing.T) {
		t.Setenv("REBORN_SECURITY_FORCE_PASSWORD_CHANGE", "")
		t.Setenv("REBORN_DATA_SCHEMA_CHECK", "")
		bc := load(t)
		if gate, err := bizsystem.NewPasswordChangeGate(bc.GetSecurity(), nil); err != nil || gate.Enforced() {
			t.Errorf("security.force_password_change = %q (%v), want the default to resolve to off", bc.GetSecurity().GetForcePasswordChange(), err)
		}
		mode, err := data.ParseSchemaCheck(bc.GetData().GetSchemaCheck())
		if err != nil || mode != data.SchemaCheckWarn {
			t.Errorf("data.schema_check = %q (%v), want the default to resolve to warn", bc.GetData().GetSchemaCheck(), err)
		}
	})
	t.Run("environment overrides", func(t *testing.T) {
		t.Setenv("REBORN_SECURITY_FORCE_PASSWORD_CHANGE", "true")
		t.Setenv("REBORN_DATA_SCHEMA_CHECK", "strict")
		bc := load(t)
		if gate, err := bizsystem.NewPasswordChangeGate(bc.GetSecurity(), nil); err != nil || !gate.Enforced() {
			t.Errorf("REBORN_SECURITY_FORCE_PASSWORD_CHANGE=true must turn security.force_password_change on (got %q, %v)", bc.GetSecurity().GetForcePasswordChange(), err)
		}
		if got := bc.GetData().GetSchemaCheck(); got != data.SchemaCheckStrict {
			t.Errorf("data.schema_check = %q, want strict from REBORN_DATA_SCHEMA_CHECK", got)
		}
	})
}
