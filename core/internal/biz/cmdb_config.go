package biz

import (
	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
)

// NewCmdbEnvPolicy 解析 cmdb.env_strict（环境字典严格模式）：整段或该项不配置 = 关闭（字典只作候选，与这一项出现之前相同）。
func NewCmdbEnvPolicy(c *conf.Cmdb) bizcmdb.EnvPolicy {
	return bizcmdb.EnvPolicy{Strict: c.GetEnvStrict()}
}
