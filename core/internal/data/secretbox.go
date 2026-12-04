package data

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
)

// NewSecretBox 凭据加密器（kit/secretbox）的唯一构造点：主密钥 notify.master.key 由各域仓储
// 共用（通知渠道 / 数据源 / 集群 / 作业凭据 / 流程 Webhook / 采集源 / 值班与故障的令牌），
// 支持 "新,旧" 多把写法轮换。各域按需注入 *secretbox.Box、secretbox.Sealer（只写）或
// secretbox.Opener（只读）。未配置主密钥时构造成功、仅在这里告警一次，各凭据能力返回各域的
// ErrSecretUnavailable（可选能力，不阻断启动）。
func NewSecretBox(c *conf.Notify, logger *slog.Logger) (*secretbox.Box, error) {
	box, err := secretbox.New(c.GetMaster().GetKey())
	if err != nil {
		return nil, err
	}
	if !box.Enabled() {
		logger.Warn("master key not configured; credential features disabled")
	} else if n := box.Keys(); n > 1 {
		logger.Info("master key rotation in progress", "keys", n)
	}
	return box, nil
}
