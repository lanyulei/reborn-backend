package biz

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/audit"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

const (
	// auditQueue 审计缓冲的队列容量（条）。一条记录的查询内容至多 MaxAuditQueryBytes，其余是短字段，
	// 所以缓冲占用的内存上界约 auditQueue × 5KB ≈ 20MB；满了就丢弃并计数，不阻塞查询。
	auditQueue = 4096
	// auditCloseTimeout 停机时把缓冲里剩下的写完的时限。
	auditCloseTimeout = 10 * time.Second
	// auditSyncTimeout 同步落库（RecordNow）的时限。
	auditSyncTimeout = 5 * time.Second
	// tailAuditWindow 实时追踪的轮询在这个时间窗内同一用户同一数据源只记一条审计。
	tailAuditWindow = 60 * time.Second
	// tailAuditMaxKeys 轮询去重表的键数上界：满了先清掉过期的，还满就不去重（多记几条，不会少记）。
	tailAuditMaxKeys = 10000
	// auditDefaultWindow 审计列表没给时间范围时取的缺省跨度；MaxAuditWindow 一次检索的最大跨度。
	// 时间范围恒有且有上限：审计表按月分区，查询只扫范围内的分区。
	auditDefaultWindow = 7 * 24 * time.Hour
	MaxAuditWindow     = 92 * 24 * time.Hour
	// auditPurgeBatch 每批清掉的过期行数；auditPurgeMaxBatches 一轮维护至多清这么多批（上界 100 万行），其余留到下一轮，
	// 不让一轮维护长时间占着连接。
	auditPurgeBatch      = 10000
	auditPurgeMaxBatches = 100
)

// AuditUsecase 查询审计：写入、检索与分区维护。
type AuditUsecase struct {
	repo     AuditRepo
	settings SettingRepo
	log      *slog.Logger
	buf      *audit.Buffer[*QueryAudit]
	tails    tailDedup

	syncWritten, syncFailed atomic.Int64
}

// NewAuditUsecase new an AuditUsecase，并启动审计缓冲（kit/audit：有界队列 + 后台按批落库）。
// 返回的 cleanup 在进程退出时把缓冲里剩下的写完。
func NewAuditUsecase(repo AuditRepo, settings SettingRepo, logger *slog.Logger) (*AuditUsecase, func()) {
	uc := &AuditUsecase{repo: repo, settings: settings, log: logger}
	uc.buf = audit.New[*QueryAudit](audit.SinkFunc[*QueryAudit](uc.write), audit.Options{
		Name: "telemetry-query-audit", Queue: auditQueue, Logger: logger,
	})
	return uc, func() {
		ctx, cancel := context.WithTimeout(context.Background(), auditCloseTimeout)
		defer cancel()
		if err := uc.buf.Close(ctx); err != nil {
			logger.Warn("telemetry query audit buffer did not drain before shutdown", "error", err)
		}
	}
}

// write 审计缓冲的落库回调（在缓冲的后台 goroutine 上执行）。仓储的 panic 在这里兜住：这一批丢失，但不能带垮进程。
func (uc *AuditUsecase) write(ctx context.Context, batch []*QueryAudit) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("telemetry query audit write panicked: %v", p)
		}
	}()
	return uc.repo.InsertBatch(ctx, batch)
}

// Record 记一条查询审计：只往有界队列里放，由后台按批落库——请求路径上不写库、不阻塞；队列满时丢弃并计数
// （kit/audit 限频告警）。查询内容超过 MaxAuditQueryBytes 时只保留开头并带 truncated 标记。
// 入参不会被保留或修改（入队的是副本）。ctx 只为与调用方的签名一致，落库不受它取消的影响。
func (uc *AuditUsecase) Record(_ context.Context, a *QueryAudit) {
	defer func() {
		if p := recover(); p != nil {
			uc.log.Error("telemetry query audit record panicked", "panic", p)
		}
	}()
	if a == nil {
		return
	}
	cp := *a
	cp.Query = clipAuditQuery(a.Query)
	uc.buf.Record(&cp)
}

// RecordTail 记一条实时追踪轮询的审计：同一用户、同一数据源、同一次追踪（queryKey：查询条件与开始时间的摘要，
// 见 tailAuditKey）、同一结果在 tailAuditWindow 内只记第一条（前端每 3 秒轮询一次，逐条记没有意义）。导出与
// 要求不脱敏的调用不走这里，逐条都记。
//
// 去重表在进程内存里：多实例部署时各实例各记各的，即窗口内每个实例至多一条，不是全局一条。可以接受——
// 审计只会多、不会少。
func (uc *AuditUsecase) RecordTail(ctx context.Context, a *QueryAudit, queryKey string) {
	if a == nil {
		return
	}
	key := fmt.Sprintf("%s|%s|%d|%s", a.UserID, a.DatasourceID, a.Status, queryKey)
	if !uc.tails.first(key, time.Now()) {
		return
	}
	uc.Record(ctx, a)
}

// RecordNow 同步记一条审计并等落库完成：导出与查看未脱敏内容是最该留痕的两类查询，不走「满了就丢」的缓冲；
// 写不进返回错误，调用方据此拒绝返回数据。落库不受调用方取消的影响（有自己的时限）。
func (uc *AuditUsecase) RecordNow(ctx context.Context, a *QueryAudit) error {
	if a == nil {
		return nil
	}
	cp := *a
	cp.Query = clipAuditQuery(a.Query)
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), auditSyncTimeout)
	defer cancel()
	if err := uc.repo.InsertBatch(wctx, []*QueryAudit{&cp}); err != nil {
		uc.log.ErrorContext(ctx, "telemetry query audit could not be written synchronously", "op", a.Op, "user_id", a.UserID, "error", err)
		uc.syncFailed.Add(1)
		return err
	}
	uc.syncWritten.Add(1)
	return nil
}

// Stats 审计缓冲的计数：已写、丢弃（队列满）、写失败（条）。
func (uc *AuditUsecase) Stats() (written, dropped, failed int64) { return uc.buf.Stats() }

// AuditBufferStats 全部审计写入的计数（缓冲 + 同步）：已写、丢弃（队列满）、写失败（条）。给指标用。
func (uc *AuditUsecase) AuditBufferStats() (written, dropped, failed int64) {
	written, dropped, failed = uc.buf.Stats()
	return written + uc.syncWritten.Load(), dropped, failed + uc.syncFailed.Load()
}

// List 分页查询审计记录，最新在前。时间范围恒有：没给结束时间取此刻，没给开始时间取结束前 auditDefaultWindow；
// 跨度超过 MaxAuditWindow 返回 ErrInvalidArgument。
func (uc *AuditUsecase) List(ctx context.Context, filter AuditFilter, page, pageSize int64) ([]*QueryAudit, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	end := time.Now()
	if filter.End != nil {
		end = *filter.End
	}
	start := end.Add(-auditDefaultWindow)
	if filter.Start != nil {
		start = *filter.Start
	}
	switch {
	case !end.After(start):
		return nil, 0, Detail(ErrInvalidArgument, "end_time must be after start_time")
	case end.Sub(start) > MaxAuditWindow:
		return nil, 0, Detail(ErrInvalidArgument, "time range must not exceed %d days", int(MaxAuditWindow/(24*time.Hour)))
	}
	filter.Start, filter.End = &start, &end
	if filter.Keyword != nil {
		kw := strings.TrimSpace(*filter.Keyword)
		filter.Keyword = &kw
		if kw == "" {
			filter.Keyword = nil
		}
	}
	return uc.repo.List(ctx, filter, page, pageSize)
}

// Maintain 分区维护（worker 的 telemetry 分组定时调用）：预建当月与未来的分区，并按设置 audit_retention_days 清理
// 过期记录——整月都过期的分区整个删掉（快，不产生死元组），没整月过期的分区里早于保留期的行逐批删
// （purgeExpired），记录一过保留期就被清掉，不用等到它所在的月份整个过期。返回删掉的分区数。读不到设置时本轮
// 不删（宁可多留）。
func (uc *AuditUsecase) Maintain(ctx context.Context) (int, error) {
	now := time.Now()
	if err := uc.repo.EnsurePartitions(ctx, now); err != nil {
		return 0, err
	}
	st, err := uc.settings.Get(ctx)
	if err != nil {
		return 0, err
	}
	days := st.Settings.WithDefaults().AuditRetentionDays
	cutoff := now.AddDate(0, 0, -int(days))
	n, err := uc.repo.DropPartitionsBefore(ctx, cutoff)
	if n > 0 {
		uc.log.InfoContext(ctx, "expired telemetry query audit partitions dropped", "partitions", n, "retention_days", days)
	}
	if err != nil {
		return n, err
	}
	rows, err := uc.purgeExpired(ctx, cutoff)
	if rows > 0 {
		uc.log.InfoContext(ctx, "expired telemetry query audit rows purged", "rows", rows, "retention_days", days)
	}
	return n, err
}

// purgeExpired 逐批删除早于 cutoff 的行，直到一批不满（没有更多了）或达到本轮的批数上限；返回删掉的行数。
func (uc *AuditUsecase) purgeExpired(ctx context.Context, cutoff time.Time) (int, error) {
	total := 0
	for range auditPurgeMaxBatches {
		n, err := uc.repo.PurgeBefore(ctx, cutoff, auditPurgeBatch)
		total += n
		if err != nil {
			return total, err
		}
		if n < auditPurgeBatch {
			break
		}
	}
	return total, nil
}

// tailDedup 实时追踪轮询的审计去重表：键 → 上一次记审计的时刻。有界（tailAuditMaxKeys），只有加锁的 map 读写。
type tailDedup struct {
	mu   sync.Mutex
	seen map[string]time.Time
}

// first 报告 key 在窗口内是否第一次出现（是则登记）。表满且清不出空位时返回 true：不去重，照记。
func (d *tailDedup) first(key string, now time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if at, ok := d.seen[key]; ok && now.Sub(at) < tailAuditWindow {
		return false
	}
	if d.seen == nil {
		d.seen = make(map[string]time.Time)
	}
	if _, ok := d.seen[key]; !ok && len(d.seen) >= tailAuditMaxKeys {
		for k, at := range d.seen {
			if now.Sub(at) >= tailAuditWindow {
				delete(d.seen, k)
			}
		}
		if len(d.seen) >= tailAuditMaxKeys {
			return true
		}
	}
	d.seen[key] = now
	return true
}

// replaceEscapedNUL 把 JSON 文本里的 \u0000 转义换成 �。按转义序列逐个走：「\\u0000」是一个反斜杠加普通文本
// u0000，不是 NUL，不能动——直接整串替换会把它拆成非法的转义，整条审计就会被库拒绝。
func replaceEscapedNUL(raw []byte) []byte {
	nul := []byte(`\u0000`)
	if !bytes.Contains(raw, nul) {
		return raw
	}
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); {
		switch {
		case raw[i] != '\\' || i+1 >= len(raw):
			out = append(out, raw[i])
			i++
		case bytes.HasPrefix(raw[i:], nul):
			out = append(out, "�"...)
			i += len(nul)
		default: // 其它转义（含 \\）：两个字节原样带过
			out = append(out, raw[i], raw[i+1])
			i += 2
		}
	}
	return out
}

// clipAuditQuery 把查询内容规整成能安全落进 jsonb 列的样子：
//   - 不是 JSON 对象的换成 {}；
//   - \u0000 换成 �：PostgreSQL 的 jsonb 存不了 NUL，一条带 NUL 的查询会让整批审计被库拒绝；
//   - 超过 MaxAuditQueryBytes 的只保留开头：{"truncated":true,"head":"<原文开头>"}，结果仍是合法 JSON 且不超限。
func clipAuditQuery(raw json.RawMessage) json.RawMessage {
	if len(raw) < 2 || raw[0] != '{' || !json.Valid(raw) {
		return json.RawMessage("{}")
	}
	if raw = replaceEscapedNUL(raw); !json.Valid(raw) { // 兜底：审计不能因为内容的样子被库拒掉
		return json.RawMessage(`{"truncated":true}`)
	}
	if len(raw) <= MaxAuditQueryBytes {
		return raw
	}
	// head 进 JSON 字符串时引号与反斜杠要转义，会变长：从 3/4 的预算起试，装不下就减半。
	for n := MaxAuditQueryBytes * 3 / 4; n > 0; n /= 2 {
		head := raw[:n]
		for len(head) > 0 && !utf8.Valid(head) { // 别把一个多字节字符切成两半
			head = head[:len(head)-1]
		}
		out, err := json.Marshal(struct {
			Truncated bool   `json:"truncated"`
			Head      string `json:"head"`
		}{true, string(head)})
		if err == nil && len(out) <= MaxAuditQueryBytes {
			return out
		}
	}
	return json.RawMessage(`{"truncated":true}`)
}
