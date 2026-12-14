package biz

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 脱敏规则的缓存与对结果的应用。规则的编译与替换是 kit/telemetrycontract 的纯函数（core 的「测试规则」用同一份）。

// maskRuleTTL 规则缓存时长：规则改动最迟 30 秒后在数据面生效。
const maskRuleTTL = 30 * time.Second

// MaskRuleRepo 脱敏规则的读取（data 层实现）。
type MaskRuleRepo interface {
	// ListEnabled 全部启用的规则，按应用顺序（内置在前，其余按创建时间）。
	ListEnabled(ctx context.Context) ([]tc.MaskRule, error)
}

// MaskCache 脱敏规则缓存：规则表每 30 秒至多读一次，按数据源编译好的 Masker 在同一代规则内复用。
//
// 读库不在锁内：同一时刻只有一个调用者去刷新（它拿着自己的 ctx 读库），其余调用者在刷新期间继续用上一代规则，
// 不排队等库。还没有任何一代规则时（进程刚起、或一直读不出来）才要等：等刷新者的结果，等待受各自的 ctx 约束。
type MaskCache struct {
	repo MaskRuleRepo
	log  *slog.Logger
	now  func() time.Time

	mu sync.Mutex
	// gen 当前这一代规则；一次都没读到过为 nil。
	gen *maskGeneration
	// loaded 上次读库（成功或失败）的时刻：决定什么时候再读。
	loaded time.Time
	// inflight 非 nil 表示有人正在读库，读完关闭它。
	inflight chan struct{}
}

// maskGeneration 一代规则：规则列表与按数据源编译好的 Masker。
type maskGeneration struct {
	rules []tc.MaskRule

	mu      sync.Mutex
	maskers map[string]*tc.Masker
}

// NewMaskCache new a MaskCache.
func NewMaskCache(repo MaskRuleRepo, logger *slog.Logger) *MaskCache {
	return &MaskCache{repo: repo, log: logger, now: time.Now}
}

// For 取数据源 datasourceID 上生效的 Masker。规则读不出来时：有旧规则就继续用旧的（告警）；一次都没读到过则
// 返回错误——宁可查询失败，也不把没脱敏的数据放出去。
func (c *MaskCache) For(ctx context.Context, datasourceID string) (*tc.Masker, error) {
	g, err := c.generation(ctx)
	if err != nil {
		return nil, err
	}
	return g.masker(ctx, c.log, datasourceID), nil
}

// generation 取当前可用的一代规则：新鲜的直接给；过期了由第一个发现的调用者去刷新，其余照用旧的；
// 还没有任何一代时等刷新者。
func (c *MaskCache) generation(ctx context.Context) (*maskGeneration, error) {
	for {
		c.mu.Lock()
		g := c.gen
		if g != nil && (c.inflight != nil || c.now().Sub(c.loaded) < maskRuleTTL) {
			c.mu.Unlock()
			return g, nil
		}
		if wait := c.inflight; wait != nil {
			// 第一代还在读：等它。读失败的话醒来后 gen 仍为 nil，下一轮自己去读（库一直坏时每个请求各失败一次，不排队）。
			c.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		done := make(chan struct{})
		c.inflight = done
		c.mu.Unlock()
		return c.load(ctx, done)
	}
}

// load 读库并换代。调用方已把 done 登记为 inflight；无论成败都在这里收尾。
func (c *MaskCache) load(ctx context.Context, done chan struct{}) (*maskGeneration, error) {
	rules, err := c.repo.ListEnabled(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inflight = nil
	close(done)
	switch {
	case err == nil:
		c.gen = &maskGeneration{rules: rules, maskers: map[string]*tc.Masker{}}
		c.loaded = c.now()
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		// 是刷新者自己的请求走了，不是库坏了：不退避，下一个请求接着刷新；没有旧规则时把 ctx 的错误还给它。
		if c.gen == nil {
			return nil, err
		}
	case c.gen != nil:
		c.log.WarnContext(ctx, "reload mask rules failed; keep using the previous rules", "error", err)
		c.loaded = c.now() // 退避到下一个周期再试，不让每个请求都撞数据库
	default:
		c.loaded = c.now()
		return nil, err
	}
	return c.gen, nil
}

// masker 这一代规则在数据源 datasourceID 上的 Masker（按数据源编译一次、同代内复用）。
func (g *maskGeneration) masker(ctx context.Context, logger *slog.Logger, datasourceID string) *tc.Masker {
	g.mu.Lock()
	defer g.mu.Unlock()
	if m, hit := g.maskers[datasourceID]; hit {
		return m
	}
	m, invalid := tc.NewMasker(g.rules, datasourceID)
	if len(invalid) > 0 {
		logger.WarnContext(ctx, "mask rules that do not compile are skipped", "rule_ids", invalid)
	}
	g.maskers[datasourceID] = m
	return m
}

// maskCheckEvery 脱敏每处理这么多行 / span 看一次 ctx：调用方已经走了就不再白扫。
const maskCheckEvery = 64

// maskRows 就地脱敏日志行；调用方取消时中途停下并返回 ctx 的错误。
func maskRows(ctx context.Context, m *tc.Masker, rows []tc.LogRow) error {
	if m.Empty() {
		return nil
	}
	for i := range rows {
		if i%maskCheckEvery == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		m.Row(&rows[i])
	}
	return nil
}

// maskSpans 就地脱敏 span；调用方取消时中途停下并返回 ctx 的错误。
func maskSpans(ctx context.Context, m *tc.Masker, spans []tc.Span) error {
	if m.Empty() {
		return nil
	}
	for i := range spans {
		if i%maskCheckEvery == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		m.Span(&spans[i])
	}
	return nil
}

// maskFieldValues 就地脱敏字段取值。field 是查询里给的字段名，可能只是规则里那个字段的别名，所以按
// Masker.QueriedValue 宽松匹配；isMessage 表示它就是映射成日志消息的后端字段。脱敏后相同的取值合并计数，保持原有顺序。
func maskFieldValues(m *tc.Masker, field string, isMessage bool, values []tc.FieldValue) []tc.FieldValue {
	if m.Empty() {
		return values
	}
	out := values[:0]
	index := map[string]int{}
	for _, v := range values {
		v.Value = m.QueriedValue(field, isMessage, v.Value)
		if i, dup := index[v.Value]; dup {
			out[i].Count += v.Count
			continue
		}
		index[v.Value] = len(out)
		out = append(out, v)
	}
	return out
}
