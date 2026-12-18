package biztest

import (
	"context"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/provision/internal/biz"
)

// AuditStore 审计日志拉取的测试替身：游标、入库、平台事实与云的查询接口都在内存里（并发安全）。
type AuditStore struct {
	mu sync.Mutex
	// Targets_ 下一次 Targets 返回的目标；Managed_ 云上标识 → 栈；Spans 执行类运行的时间段。
	Targets_ []biz.AuditTarget
	Managed_ map[string]string
	Spans    []biz.RunSpan
	// Pages 云的应答脚本：按调用顺序消费；用完之后返回空页。LookupErr 非 nil 时查询失败。
	Pages     []AuditPage
	LookupErr error
	// LookupFn 非 nil 时由它按查询作答（不消费 Pages）：用来模拟「某个时段里事件多到读不完」这类与时间窗有关的云。
	LookupFn func(q biz.AuditQuery) ([]biz.CloudEvent, string)

	Queries []biz.AuditQuery
	Saved   []AuditSave
	Failed  []string
	Purged  int
	// Stored 已入库的行数（Purge 每次删一批，删完为 0）。
	Stored int
}

// AuditPage 云的一页应答。
type AuditPage struct {
	Events []biz.CloudEvent
	Next   string
}

// AuditSave 一次落账。
type AuditSave struct {
	Target biz.AuditTarget
	Rows   []biz.AuditRow
	Cursor time.Time
	Note   string
}

var (
	_ biz.AuditCursorRepo = (*AuditStore)(nil)
	_ biz.AuditFactRepo   = (*AuditStore)(nil)
	_ biz.AuditSource     = (*AuditStore)(nil)
)

// NewAuditStore new an AuditStore.
func NewAuditStore() *AuditStore { return &AuditStore{Managed_: map[string]string{}} }

// Targets implements biz.AuditCursorRepo.
func (s *AuditStore) Targets(_ context.Context, limit int) ([]biz.AuditTarget, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := append([]biz.AuditTarget(nil), s.Targets_...)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// Save implements biz.AuditCursorRepo.
func (s *AuditStore) Save(_ context.Context, t biz.AuditTarget, rows []biz.AuditRow, cursor time.Time, note string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Saved = append(s.Saved, AuditSave{Target: t, Rows: append([]biz.AuditRow(nil), rows...), Cursor: cursor, Note: note})
	s.Stored += len(rows)
	return len(rows), nil
}

// Fail implements biz.AuditCursorRepo.
func (s *AuditStore) Fail(_ context.Context, _ biz.AuditTarget, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Failed = append(s.Failed, reason)
	return nil
}

// Managed implements biz.AuditFactRepo.
func (s *AuditStore) Managed(_ context.Context, _ string, externalIDs []string) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]string{}
	for _, id := range externalIDs {
		if stack, ok := s.Managed_[id]; ok {
			out[id] = stack
		}
	}
	return out, nil
}

// RunSpans implements biz.AuditFactRepo.
func (s *AuditStore) RunSpans(context.Context, string, time.Time, time.Time) ([]biz.RunSpan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]biz.RunSpan(nil), s.Spans...), nil
}

// PurgeAuditEvents implements biz.AuditFactRepo.
func (s *AuditStore) PurgeAuditEvents(_ context.Context, _ time.Duration, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := min(s.Stored, limit)
	s.Stored -= n
	s.Purged += n
	return n, nil
}

// Lookup implements biz.AuditSource.
func (s *AuditStore) Lookup(_ context.Context, q biz.AuditQuery) ([]biz.CloudEvent, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Queries = append(s.Queries, q)
	if s.LookupErr != nil {
		return nil, "", s.LookupErr
	}
	if s.LookupFn != nil {
		events, next := s.LookupFn(q)
		return events, next, nil
	}
	if len(s.Pages) == 0 {
		return nil, "", nil
	}
	p := s.Pages[0]
	s.Pages = s.Pages[1:]
	return append([]biz.CloudEvent(nil), p.Events...), p.Next, nil
}
