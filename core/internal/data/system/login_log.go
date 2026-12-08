package data

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
)

// 编译期断言锁住 biz 契约：接口签名漂移时在此处立即暴露（AGENTS.md §4.1）。
var (
	_ biz.LoginLogWriter = (*loginLogRepo)(nil)
	_ biz.LoginLogReader = (*loginLogRepo)(nil)
)

// loginLogPO 是 system_login_log 表的持久化对象；与 biz.LoginLog 显式转换，
// 禁止结构体复用跨层传递。可空列用指针承载，smallint 用 int16 承载，
// 转换在 toEntity 收敛。append-only 审计表，无软删与更新语义。
type loginLogPO struct {
	id         string
	userID     *string
	username   string
	result     int16
	ip         *string
	userAgent  *string
	createTime time.Time
}

// toEntity 将 PO 转换为领域模型（DO）；NULL 归一为空串（DO 约定：空串=未取到）。
func (p loginLogPO) toEntity() biz.LoginLog {
	l := biz.LoginLog{
		ID:         p.id,
		Username:   p.username,
		Result:     int32(p.result),
		CreateTime: p.createTime,
	}
	if p.userID != nil {
		l.UserID = *p.userID
	}
	if p.ip != nil {
		l.IP = *p.ip
	}
	if p.userAgent != nil {
		l.UserAgent = *p.userAgent
	}
	return l
}

// loginLogSelectColumns 是登录日志查询列序，与 scanLoginLog 一一对应。
const loginLogSelectColumns = "id, user_id, username, result, ip, user_agent, create_time"

// scanLoginLog 按列序扫描一行登录日志；QueryRow 与 Rows 的 Scan 签名一致，复用一份列序。
func scanLoginLog(scan func(dest ...any) error) (*biz.LoginLog, error) {
	var p loginLogPO
	if err := scan(&p.id, &p.userID, &p.username, &p.result, &p.ip, &p.userAgent,
		&p.createTime); err != nil {
		return nil, err
	}
	l := p.toEntity()
	return &l, nil
}

// loginLogRepo 是登录日志仓储的 PostgreSQL 实现：手写参数化 SQL，无 ORM/反射。
type loginLogRepo struct {
	data *basedata.Data
	// retention 保留期（data.audit_retention.login_log，缺省 180 天）；0 = 永久保留，不清理。
	retention time.Duration
	// lastPurge 上次保留期清理的时间（unix 秒）；清理随写入顺带触发，至多每小时一次。
	lastPurge atomic.Int64
}

// 登录日志写入与保留期参数。
const (
	// loginLogWriteTimeout 单条审计写入的上界：库慢时不拖住登录响应（失败由调用方告警降级）。
	loginLogWriteTimeout  = 2 * time.Second
	loginLogPurgeInterval = time.Hour
	loginLogPurgeBatch    = 5000
	// loginLogPurgeMaxBatches 一次触发至多删的批数（每小时每实例至多 20 万行）。
	loginLogPurgeMaxBatches = 40
	loginLogPurgeTimeout    = 30 * time.Second
)

// NewLoginLogRepo new a loginLogRepo.
func NewLoginLogRepo(data *basedata.Data, retention *AuditRetention) *loginLogRepo {
	return &loginLogRepo{data: data, retention: retention.LoginLog}
}

// Create implements biz.LoginLogWriter：插入一条登录日志；可空列（user_id/ip/
// user_agent）空串经 nilIfEmpty 归一为 NULL。
func (r *loginLogRepo) Create(ctx context.Context, log *biz.LoginLog) error {
	ctx, cancel := context.WithTimeout(ctx, loginLogWriteTimeout)
	defer cancel()
	defer r.maybePurge()
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO system_login_log (id, user_id, username, result, ip, user_agent, create_time)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		log.ID, dbx.NilIfEmpty(log.UserID), log.Username, log.Result,
		dbx.NilIfEmpty(log.IP), dbx.NilIfEmpty(log.UserAgent), log.CreateTime)
	if err != nil {
		// 审计表无唯一约束与外键，违约面仅基础设施错误，原样包装上抛，
		// 由调用方（recordLogin）决定降级口径。
		return fmt.Errorf("insert login log: %w", err)
	}
	return nil
}

// maybePurge 顺带清理超出保留期的日志：至多每 loginLogPurgeInterval 触发一次，
// 每次限量删除（走 create_time 索引），后台执行、不占登录请求的时间；多实例
// 各自触发互不依赖（重复删除幂等）。
func (r *loginLogRepo) maybePurge() {
	now := time.Now().Unix()
	// 保留期为 0 = 永久保留：绝不能落到下面的删除（「早于此刻」会把整张表删空）。
	if r.retention <= 0 {
		return
	}
	last := r.lastPurge.Load()
	if now-last < int64(loginLogPurgeInterval/time.Second) || !r.lastPurge.CompareAndSwap(last, now) {
		return
	}
	go func() {
		// 一次触发连删若干批，直到没有可删的、或到了批数 / 时间上限：此前每次只删一批（每实例每小时
		// 5000 行），持续的失败登录（匿名可写）写入得比清理快，表只增不减。各批之间不持锁，单批仍是
		// 走 create_time 索引的小事务。
		ctx, cancel := context.WithTimeout(context.Background(), loginLogPurgeTimeout)
		defer cancel()
		before := time.Now().Add(-r.retention)
		for range loginLogPurgeMaxBatches {
			tag, err := r.data.Pool.Exec(ctx,
				`DELETE FROM system_login_log WHERE id IN (
				   SELECT id FROM system_login_log WHERE create_time < $1 ORDER BY create_time LIMIT $2)`,
				before, loginLogPurgeBatch)
			if err != nil || tag.RowsAffected() < loginLogPurgeBatch {
				return
			}
		}
	}()
}

// ListLoginLogs implements biz.LoginLogReader：条件过滤 + 分页（dbx.Page）。动态 WHERE 只拼静态片段，
// 值全部参数化（dbx.Cond）。
func (r *loginLogRepo) ListLoginLogs(ctx context.Context, filter biz.LoginLogFilter, page, pageSize int64) ([]*biz.LoginLog, int64, error) {
	cond := dbx.Where().Keyword([]string{"username"}, filter.Username)
	if filter.Result != nil {
		cond.And("result = ?", *filter.Result)
	}
	if filter.StartTime != nil {
		cond.And("create_time >= ?", *filter.StartTime)
	}
	if filter.EndTime != nil {
		cond.And("create_time <= ?", *filter.EndTime)
	}
	logs := make([]*biz.LoginLog, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "login logs", Select: loginLogSelectColumns, From: "system_login_log", Where: cond,
		Sort: dbx.NewestFirst, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			l, err := scanLoginLog(rows.Scan)
			if err != nil {
				return err
			}
			logs = append(logs, l)
			return nil
		},
	})
	if err != nil || total == 0 {
		return nil, 0, err
	}
	return logs, total, nil
}
