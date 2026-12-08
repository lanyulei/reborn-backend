package data

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/lanyulei/reborn/backend/core/migrations"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// 数据库结构版本核对：把 golang-migrate 版本表（schema_migrations）里的版本与本二进制内嵌迁移的最高版本比对。
// 只有 core 内嵌迁移脚本，所以核对只在 core 做；比对口径在 core/migrations（纯计算），这里只负责读库、
// 启动时打一行日志（严格模式下拒绝启动），以及给 /healthz 与系统状态接口提供现查的结论。
//
// 多实例：只读一行、无共享状态，各实例各查各的；滚动发布期间新旧实例读到同一个版本、各自得出自己的结论。

// 配置 data.schema_check 的取值。
const (
	// SchemaCheckOff 不核对。
	SchemaCheckOff = "off"
	// SchemaCheckWarn 只打日志，照常启动（留空的缺省值：与加入这项检查之前的行为一致）。
	SchemaCheckWarn = "warn"
	// SchemaCheckStrict 落后或 dirty 时拒绝启动。
	SchemaCheckStrict = "strict"
)

// schemaVersionSQL 读版本表：golang-migrate 保证表里至多一行。表名与 cmd/migrate 的 migrationsTable 一致（缺省名）。
const schemaVersionSQL = "SELECT version, dirty FROM schema_migrations LIMIT 1"

// undefinedTable PostgreSQL 的「表不存在」错误码。
const undefinedTable = "42P01"

// ParseSchemaCheck 规范化 data.schema_check：留空 = warn；不认识的取值是配置错误（启动失败，不悄悄当成别的）。
func ParseSchemaCheck(raw string) (string, error) {
	switch mode := strings.ToLower(strings.TrimSpace(raw)); mode {
	case "":
		return SchemaCheckWarn, nil
	case SchemaCheckOff, SchemaCheckWarn, SchemaCheckStrict:
		return mode, nil
	default:
		return "", fmt.Errorf("data.schema_check %q is not one of off / warn / strict", raw)
	}
}

// readSchemaStatus 读版本表并与内嵌迁移比对。版本表不存在或为空 = 从未执行过迁移（按版本 0 比对）；
// 其它查询错误原样返回（调用方按「未知」处理，不下结论）。
func readSchemaStatus(ctx context.Context, db Queryer) (migrations.Status, error) {
	var (
		version int64
		dirty   bool
	)
	err := db.QueryRow(ctx, schemaVersionSQL).Scan(&version, &dirty)
	var pgErr *pgconn.PgError
	switch {
	case err == nil && version >= 0:
		return migrations.Evaluate(uint(version), dirty, true), nil
	case err == nil:
		return migrations.Status{}, fmt.Errorf("read schema version: negative version %d", version)
	case errors.Is(err, pgx.ErrNoRows), errors.As(err, &pgErr) && pgErr.Code == undefinedTable:
		return migrations.Evaluate(0, false, false), nil
	default:
		return migrations.Status{}, fmt.Errorf("read schema version: %w", err)
	}
}

// checkSchema 启动时的核对：打一行结论；strict 模式下落后或 dirty 返回错误（装配失败，进程不启动），错误文案
// 告诉运维该执行哪条命令。读不到版本表（权限、超时）只告警、不拦——那不是「确认落后」。
func checkSchema(ctx context.Context, logger *slog.Logger, db Queryer, mode string) error {
	if mode == SchemaCheckOff {
		return nil
	}
	st, err := readSchemaStatus(ctx, db)
	if err != nil {
		logger.WarnContext(ctx, "database schema check: could not read the migration version, skipping", "error", err, "mode", mode)
		return nil
	}
	attrs := []any{"state", st.State, "database_version", st.DBVersion, "binary_version", st.BinaryVersion, "pending", st.Pending, "dirty", st.Dirty, "mode", mode}
	switch st.State {
	case migrations.StateOK:
		logger.InfoContext(ctx, "database schema check: "+st.Summary(), attrs...)
		return nil
	case migrations.StateAhead:
		logger.WarnContext(ctx, "database schema check: "+st.Summary()+"; expected only while a newer release is rolling out", attrs...)
		return nil
	}
	hint := schemaHint(st)
	if mode == SchemaCheckStrict {
		logger.ErrorContext(ctx, "database schema check: "+st.Summary()+"; refusing to start (data.schema_check = strict). "+hint, attrs...)
		return fmt.Errorf("database schema is %s; %s", st.Summary(), hint)
	}
	logger.WarnContext(ctx, "database schema check: "+st.Summary()+"; starting anyway (data.schema_check = warn). "+hint, attrs...)
	return nil
}

// schemaHint 落后 / dirty 时给运维的处置提示（命令与 core/Makefile 的目标一致）。
func schemaHint(st migrations.Status) string {
	if st.State == migrations.StateDirty {
		return "a migration failed midway: repair the schema by hand, then run `make migrate-force VERSION=<last good version>` followed by `make migrate` in backend/core"
	}
	return "run `make migrate` in backend/core (go run ./cmd/migrate -conf configs up) with the same REBORN_DATA_DATABASE_SOURCE, then start core again"
}

// SchemaStatus 现查结构版本结论（系统状态接口用）。核对被关闭（off）或查询失败时 State 为 unknown——
// 不把读不到当成落后。
func (p *HealthProbe) SchemaStatus(ctx context.Context) migrations.Status {
	if p.data.SchemaCheck == SchemaCheckOff {
		return migrations.Status{State: migrations.StateUnknown, BinaryVersion: migrations.Latest()}
	}
	st, err := readSchemaStatus(ctx, p.data.Pool)
	if err != nil {
		return migrations.Status{State: migrations.StateUnknown, BinaryVersion: migrations.Latest()}
	}
	return st
}

// SchemaWarning /healthz 的补充行：结构落后 / dirty / 比二进制新时返回一句结论，其余情况（一致、核对关闭、
// 读不到）返回空串。只是提示，不改变探活的通过与否。
func (p *HealthProbe) SchemaWarning(ctx context.Context) string {
	st := p.SchemaStatus(ctx)
	if st.State == migrations.StateOK || st.State == migrations.StateUnknown {
		return ""
	}
	return st.Summary()
}

// BusState 事件总线的状态（系统状态接口用）：未接入返回 (false, nil)；接入后 err 非 nil 表示连接不可用。
func (p *HealthProbe) BusState() (configured bool, err error) {
	return p.BusConfigured(), p.BusHealthy()
}
