// Package data 实现 biz 定义的仓储接口，是唯一允许 import 数据库驱动与 HTTP 客户端的层。与 core 同库：
// 只读写 assistant_* 表（ai_plane_role）。
//
// 分域结构：assistant / complete 子包是两域的仓储；core 子包是访问 core 内部接口的客户端（工具目录、
// 账号描述）；本包持有连接池与事务编排器。
package data

import (
	"context"
	"time"

	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ProviderSet is data providers.
var ProviderSet = wire.NewSet(
	NewData, NewTxManager, wire.Bind(new(txrun.Manager), new(*TxManager)),
	NewHealth, NewStatus,
	NewSecretBox, wire.Bind(new(secretbox.Opener), new(*secretbox.Box)),
)

// dataPingTimeout 启动阶段连通性检查超时。
const dataPingTimeout = 3 * time.Second

// Data 持有共享连接池。
type Data struct {
	Pool *pgxpool.Pool
}

// NewData 构造连接池并 Ping 验证；cleanup 释放连接。
func NewData(c *conf.Data) (*Data, func(), error) {
	pool, err := dbx.NewPoolFromConf(c.GetDatabase(), dataPingTimeout)
	if err != nil {
		return nil, nil, err
	}
	return &Data{Pool: pool}, func() { pool.Close() }, nil
}

// Ping 数据库连通性（1s 超时）。
func (d *Data) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return d.Pool.Ping(ctx)
}
