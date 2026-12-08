package biz

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	"github.com/lanyulei/reborn/backend/core/internal/conf"

	"github.com/go-kratos/kratos/v3/errors"
)

// ErrPasswordChangeRequired 口令仍是迁移预置的初始口令且部署开启了强制改密：除改密所需的最小接口集之外一律拒绝。
var ErrPasswordChangeRequired = errors.Forbidden(v1.ErrorReason_PASSWORD_CHANGE_REQUIRED.String(),
	"the preset initial password must be changed before using the system")

// PresetPasswordReader 判断账号口令是否仍是迁移预置的初始口令（data 层实现：按主键一行的相等比较，口令不出库）。
type PresetPasswordReader interface {
	// HasPresetPassword 账号不存在（含已软删）返回 false。
	HasPresetPassword(ctx context.Context, userID string) (bool, error)
}

// PasswordChangeGate 强制修改预置初始口令的开关与判定（配置 security.force_password_change，缺省关闭）。
//
// 关闭时 Required 恒为 false 且不读库——行为与没有这个开关时完全一致，仍然只有登录应答与「当前登录者」里的提示位
// （User.PasswordChangeRequired）。开启时每个已认证请求多一次按主键的读：判定只看库里的当前口令，所以改密一提交，
// 下一个请求（任何实例上）立即放行，没有进程内状态。
type PasswordChangeGate struct {
	enforce bool
	reader  PresetPasswordReader
}

// NewPasswordChangeGate new a PasswordChangeGate. security.force_password_change 是字符串开关（见 conf.proto 的说明）：
// 留空 = 关闭；认不出的取值是配置错误，装配失败——安全开关不能因为写错而悄悄变成关闭。
func NewPasswordChangeGate(c *conf.Security, reader PresetPasswordReader) (*PasswordChangeGate, error) {
	enforce := false
	if raw := strings.TrimSpace(c.GetForcePasswordChange()); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, fmt.Errorf("security.force_password_change %q is not true or false", raw)
		}
		enforce = v
	}
	return &PasswordChangeGate{enforce: enforce, reader: reader}, nil
}

// Enforced 部署是否开启了强制改密。nil 接收者（测试装配未提供）按未开启。
func (g *PasswordChangeGate) Enforced() bool { return g != nil && g.enforce }

// Required 该账号此刻是否必须先改密。error 只表示读库失败，调用方 fail closed（拒绝请求，而不是放行）。
func (g *PasswordChangeGate) Required(ctx context.Context, userID string) (bool, error) {
	if !g.Enforced() || userID == "" {
		return false, nil
	}
	preset, err := g.reader.HasPresetPassword(ctx, userID)
	if err != nil {
		return false, fmt.Errorf("password change gate: %w", err)
	}
	return preset, nil
}
