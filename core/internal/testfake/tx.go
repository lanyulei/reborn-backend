package testfake

// 跨域事务编排的内存桩：service/server 层测试组装「业务写 + 通知事件
// 直插」链路用；无真实回滚语义，原子性断言在 data 层集成测试（真实 PG）。

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// TxManager 是 txrun.Manager 的内存桩：直接执行闭包（恒“提交”）。闭包拿到的 Tx 共用 Exec 计划：
// 用例要让某条条件 UPDATE「命中 0 行」时，在 Exec 上登记即可（见 ExecPlan）。
type TxManager struct {
	Exec *ExecPlan
}

// NewTxManager new a TxManager（Exec 计划缺省：每条语句命中 1 行）。
func NewTxManager() *TxManager { return &TxManager{Exec: NewExecPlan()} }

// WithinTx implements txrun.Manager。
func (m *TxManager) WithinTx(_ context.Context, fn func(tx txrun.Tx) error) error {
	return fn(Tx{Plan: m.Exec})
}

// Tx 是 txrun.Tx 的内存桩：Exec 恒成功，受影响行数由 Plan 给出（Plan 为 nil 即恒 1 行——
// 零值 Tx{} 仍是「每条语句都命中」的旧语义）。
type Tx struct {
	Plan *ExecPlan
}

// Exec implements txrun.Tx。
func (t Tx) Exec(_ context.Context, sql string, _ ...any) (int64, error) {
	return t.Plan.rows(sql), nil
}

// QueryRow implements txrun.Tx：内存桩不执行 SQL（仓储桩自行实现语义），Scan 报错。
func (Tx) QueryRow(context.Context, string, ...any) txrun.Row { return unsupportedRow{} }

type unsupportedRow struct{}

func (unsupportedRow) Scan(...any) error { return errors.New("testfake: QueryRow not supported") }

// ExecPlan 规定内存事务里每条 Exec 的受影响行数：按调用序（OnCall，从 1 起）优先，其次按 SQL 前缀
// （OnPrefix，忽略前导空白、不分大小写），都没命中取缺省（Default，初始 1）。
// 并记下每条执行过的 SQL（Calls）供断言。
type ExecPlan struct {
	mu     sync.Mutex
	def    int64
	prefix []prefixRule
	seq    map[int]int64
	calls  []string
}

type prefixRule struct {
	prefix string
	rows   int64
}

// NewExecPlan new an ExecPlan（缺省每条语句命中 1 行）。
func NewExecPlan() *ExecPlan { return &ExecPlan{def: 1, seq: map[int]int64{}} }

// Default 设置未被 OnCall / OnPrefix 命中的语句的受影响行数。
func (p *ExecPlan) Default(rows int64) *ExecPlan {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.def = rows
	return p
}

// OnPrefix 以 sqlPrefix 开头的语句返回 rows（如 "UPDATE ticket_action" → 0 模拟围栏丢失）。
func (p *ExecPlan) OnPrefix(sqlPrefix string, rows int64) *ExecPlan {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.prefix = append(p.prefix, prefixRule{prefix: strings.ToLower(strings.TrimSpace(sqlPrefix)), rows: rows})
	return p
}

// OnCall 第 n 次（从 1 起）Exec 返回 rows。
func (p *ExecPlan) OnCall(n int, rows int64) *ExecPlan {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seq[n] = rows
	return p
}

// Calls 返回已执行的语句（按序）。
func (p *ExecPlan) Calls() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

// rows 记下 sql 并给出受影响行数；p 为 nil 即 1。
func (p *ExecPlan) rows(sql string) int64 {
	if p == nil {
		return 1
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, sql)
	if rows, ok := p.seq[len(p.calls)]; ok {
		return rows
	}
	norm := strings.ToLower(strings.TrimSpace(sql))
	for _, r := range p.prefix {
		if strings.HasPrefix(norm, r.prefix) {
			return r.rows
		}
	}
	return p.def
}

// InsertEventTx implements biznotify.EventTxRepo：内存实现无事务语义，
// 与 SeedEvent 同口径追加（时间缺省取当前、深拷贝入表）。
func (s *Store) InsertEventTx(_ context.Context, _ txrun.Tx, event *biznotify.Event) error {
	s.SeedEvent(event)
	return nil
}

// dedupEntry 内存去重门闩行。
type dedupEntry struct {
	eventID string
	expire  time.Time
}

// GateDedupTx implements biznotify.EventTxRepo：与数据层单语句 upsert 同语义——
// 未过期命中返回首次 event_id；缺失或已过期则以本次 event_id 占位。
func (s *Store) GateDedupTx(_ context.Context, _ txrun.Tx, bizID, dedupKey, eventID string, ttl time.Duration) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dedup == nil {
		s.dedup = map[string]dedupEntry{}
	}
	key := bizID + "|" + dedupKey
	if e, ok := s.dedup[key]; ok && e.expire.After(time.Now()) {
		return e.eventID, nil
	}
	s.dedup[key] = dedupEntry{eventID: eventID, expire: time.Now().Add(ttl)}
	return eventID, nil
}

// ExpireDedup 测试辅助：把门闩置为已过期（模拟 TTL 流逝）。
func (s *Store) ExpireDedup(bizID, dedupKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.dedup[bizID+"|"+dedupKey]; ok {
		e.expire = time.Now().Add(-time.Second)
		s.dedup[bizID+"|"+dedupKey] = e
	}
}
