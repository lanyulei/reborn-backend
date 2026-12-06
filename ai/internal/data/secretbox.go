package data

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
)

// NewSecretBox 凭据解密器（kit/secretbox）：MCP 服务的凭据由 core 用 notify.master.key 加密写入，本服务用同一把主密钥
// 解密后连接；数据面只 Open。未配置主密钥时构造成功、仅在这里告警一次——带凭据的 MCP 服务连不上，其余功能照常。
func NewSecretBox(c *conf.Notify, logger *slog.Logger) (*secretbox.Box, error) {
	box, err := secretbox.New(c.GetMaster().GetKey())
	if err != nil {
		return nil, err
	}
	if !box.Enabled() {
		logger.Warn("master key not configured; MCP servers that need credentials will be unreachable")
	}
	return box, nil
}
