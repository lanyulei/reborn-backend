// Package data 知识库域仓储的 PostgreSQL 实现与 embedding 客户端。
package data

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ProviderSet is knowledge 域 data providers.
var ProviderSet = wire.NewSet(
	NewSpaceRepo,
	NewDocumentRepo,
	NewVersionRepo,
	NewChunkRepo,
	NewLinkRepo,
	NewIngestRepo,
	NewIndexRepo,
	NewSearchLogRepo,
	NewEmbedder,
	NewReranker,
	NewHelpSource,
	wire.Bind(new(biz.SpaceRepo), new(*spaceRepo)),
	wire.Bind(new(biz.DocumentRepo), new(*documentRepo)),
	wire.Bind(new(biz.VersionRepo), new(*versionRepo)),
	wire.Bind(new(biz.ChunkRepo), new(*chunkRepo)),
	wire.Bind(new(biz.LinkRepo), new(*linkRepo)),
	wire.Bind(new(biz.IngestRepo), new(*ingestRepo)),
	wire.Bind(new(biz.IndexRepo), new(*indexRepo)),
	wire.Bind(new(biz.SearchLogRepo), new(*searchLogRepo)),
	wire.Bind(new(biz.Embedder), new(*EmbeddingClient)),
	wire.Bind(new(biz.Reranker), new(*RerankClient)),
	wire.Bind(new(biz.HelpSource), new(*HelpClient)),
)

// sqlArgs 动态条件的实参收集器：add 追加一个实参并返回其占位符（$n）。
type sqlArgs struct {
	args []any
}

func (a *sqlArgs) add(v any) string {
	a.args = append(a.args, v)
	return "$" + strconv.Itoa(len(a.args))
}

// execer 写入面：只要 Exec 与受影响行数（与 txrun.Tx 的 Exec 同形）。
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (int64, error)
}

// execFrom 返回本次写入应使用的连接：ctx 携带事务句柄（txrun.NewContext）时用事务的窄视图，否则用连接池。
func execFrom(ctx context.Context, data *basedata.Data) execer {
	if tx := txrun.FromContext(ctx); tx != nil {
		return tx
	}
	return poolExecer{pool: data.Pool}
}

// poolExecer 把连接池的 Exec 收成受影响行数。
type poolExecer struct{ pool *pgxpool.Pool }

// Exec implements execer。
func (p poolExecer) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	tag, err := p.pool.Exec(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// nullTime 把 *time.Time 规整为可直接作为实参的值。
func nullTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return *t
}

// nullStr 把 *string 规整为可直接作为实参的值。
func nullStr(s *string) any {
	if s == nil {
		return nil
	}
	return *s
}

// probeTimeout 启动期探测超时。
const probeTimeout = 3 * time.Second

// probeVectorColumn 探测向量列是否存在（pgvector 已安装且迁移里的条件 DDL 已执行）。
func probeVectorColumn(data *basedata.Data, logger *slog.Logger) bool {
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	var ok bool
	err := data.Pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'knowledge_chunk' AND column_name = 'embedding')`).Scan(&ok)
	if err != nil {
		logger.Warn("knowledge: probe vector column failed, vector search disabled", "error", err)
		return false
	}
	if !ok {
		logger.Info("knowledge: pgvector column absent, search runs full-text only")
	}
	return ok
}

// probeIterativeScan 探测已安装的 pgvector 是否支持 HNSW 迭代扫描（hnsw.iterative_scan 自 0.8.0 起）。
// 探测失败或版本不够都按不支持处理：向量检索保持「先近邻后过滤」的原行为。
func probeIterativeScan(data *basedata.Data, logger *slog.Logger) bool {
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	var ver string
	if err := data.Pool.QueryRow(ctx, `SELECT extversion FROM pg_extension WHERE extname = 'vector'`).Scan(&ver); err != nil {
		logger.Warn("knowledge: probe pgvector version failed, iterative scan disabled", "error", err)
		return false
	}
	ok := iterativeScanSupported(ver)
	if !ok {
		logger.Info("knowledge: pgvector older than 0.8.0, filtered vector recall may be low for narrowly scoped users", "version", ver)
	}
	return ok
}

// iterativeScanSupported 报告 pgvector 版本号（major.minor[.patch]）是否 ≥ 0.8。
func iterativeScanSupported(ver string) bool {
	parts := strings.SplitN(ver, ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return false
	}
	return major > 0 || minor >= 8
}

// vectorLiteral 把向量编码为 pgvector 文本字面量（[v1,v2,…]）。
func vectorLiteral(v []float32) string {
	buf := make([]byte, 0, len(v)*8+2)
	buf = append(buf, '[')
	for i, f := range v {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = strconv.AppendFloat(buf, float64(f), 'f', -1, 32)
	}
	buf = append(buf, ']')
	return string(buf)
}

// wrap 统一包装仓储错误。
func wrap(op string, err error) error { return fmt.Errorf("%s: %w", op, err) }
