// Package heartbeat 是服务实例登记：每个连数据库的进程（core 与各数据面）周期性地把自己写进
// system_service_instance（服务名、版本、主机名、角色、启动时间、心跳时间），系统状态页据此回答
// 「这个数据面有没有在跑、跑的是哪个版本、有几个实例」。
//
// 登记是尽力而为的旁路：连不上库、表还没建（迁移未执行）、账号没有权限都只记一条日志，下一拍重试，绝不影响
// 服务本身的启动与运行。用一条独立的连接（不占业务连接池），停机时删掉自己的行。
// 多实例：每个进程一行，主键是实例 ID（主机名 + 启动随机串），互不覆盖；异常退出留下的行靠心跳过期判为离线，
// 一天后由同一服务的任意实例顺手删除。
package heartbeat

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/instance"

	"github.com/jackc/pgx/v5"
)

const (
	// Interval 心跳间隔。
	Interval = 15 * time.Second
	// AliveWindow 存活判定窗口：最近一次心跳在此之内视为在线（容忍丢 3 拍）。读的一方用它。
	AliveWindow = 60 * time.Second
	// staleAfter 心跳停了这么久的行视为残留，由同一服务的实例在写心跳时顺手删除。
	staleAfter = 24 * time.Hour
	// opTimeout 一次连接或写入的时限。
	opTimeout = 5 * time.Second
	// idMaxLen / fieldMaxLen 与表的列宽一致。
	idMaxLen    = 96
	fieldMaxLen = 64
	hostMaxLen  = 255
	rolesMaxLen = 128
)

// ServiceCore core 的服务名（core 的 main.Name 由构建注入、本地运行时为空，所以单独给一个常量）；
// 数据面的服务名就是各自 main 里的 Name：notify / cmdb / monitor / job / k8s / cicd / ai。
const ServiceCore = "core"

// Info 一个实例登记的内容。
type Info struct {
	// Service 服务名（core / notify / cmdb / monitor / job / k8s / cicd / ai）。
	Service string
	// Version 版本（见 kit/buildinfo）。
	Version string
	// Roles 本进程启用的角色（如 api、worker、engine）；没有角色之分的服务留空。
	Roles []string
}

// Instance 一个在线的实例（读的一方——core 的系统状态页——用）。
type Instance struct {
	// Service 服务名。
	Service string
	// Version 程序版本。
	Version string
	// Roles 进程启用的角色；没有角色之分的服务为空。
	Roles []string
}

const upsertSQL = `
WITH stale AS (
    DELETE FROM system_service_instance
    WHERE service = $2 AND heartbeat_time < now() - make_interval(secs => $7::float8)
)
INSERT INTO system_service_instance (id, service, version, hostname, roles, start_time, heartbeat_time)
VALUES ($1, $2, $3, $4, $5, $6, now())
ON CONFLICT (id) DO UPDATE SET heartbeat_time = now()`

// Start 开始登记并返回停止函数（停止时删掉自己的行；可重复调用）。dsn 或服务名为空时什么都不做。
func Start(logger *slog.Logger, dsn string, info Info) (stop func()) {
	if dsn == "" || info.Service == "" {
		return func() {}
	}
	host, _ := os.Hostname()
	b := &beater{
		logger: logger, dsn: dsn,
		args: []any{
			instance.ID(idMaxLen), clip(info.Service, fieldMaxLen), clip(info.Version, fieldMaxLen), clip(host, hostMaxLen),
			clip(strings.Join(info.Roles, ","), rolesMaxLen), time.Now().UTC(), staleAfter.Seconds(),
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.run(ctx)
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
}

// clip 按字节截到列宽（这些值都是 ASCII 为主的标识，截断只是兜底）。
func clip(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

type beater struct {
	logger *slog.Logger
	dsn    string
	args   []any
	conn   *pgx.Conn
	// failing 上一拍是否失败：只在状态变化时记日志，不每 15 秒刷一条。
	failing bool
}

func (b *beater) run(ctx context.Context) {
	ticker := time.NewTicker(Interval)
	defer ticker.Stop()
	b.beat(ctx)
	for {
		select {
		case <-ctx.Done():
			b.leave()
			return
		case <-ticker.C:
			b.beat(ctx)
		}
	}
}

// beat 写一次心跳；失败就丢掉连接，下一拍重连。
func (b *beater) beat(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	err := b.exec(ctx, upsertSQL, b.args...)
	switch {
	case err != nil && ctx.Err() == nil && !b.failing:
		b.failing = true
		b.logger.Warn("service instance heartbeat failed; the system status page will show this service as offline until it recovers "+
			"(has the migration that creates system_service_instance been applied?)", "error", err)
	case err == nil && b.failing:
		b.failing = false
		b.logger.Info("service instance heartbeat recovered")
	}
}

// leave 停机时删掉自己的行（尽力而为：删不掉也会在一个存活窗口后被判为离线）。
func (b *beater) leave() {
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	_ = b.exec(ctx, `DELETE FROM system_service_instance WHERE id = $1`, b.args[0])
	if b.conn != nil {
		_ = b.conn.Close(ctx)
		b.conn = nil
	}
}

func (b *beater) exec(ctx context.Context, sql string, args ...any) error {
	if b.conn == nil {
		conn, err := pgx.Connect(ctx, b.dsn)
		if err != nil {
			return err
		}
		b.conn = conn
	}
	if _, err := b.conn.Exec(ctx, sql, args...); err != nil {
		_ = b.conn.Close(context.WithoutCancel(ctx))
		b.conn = nil
		return err
	}
	return nil
}
