package biz

import (
	"context"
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
type MaskCache struct {
	repo MaskRuleRepo
	log  *slog.Logger
	now  func() time.Time

	mu      sync.Mutex
	rules   []tc.MaskRule
	loaded  time.Time
	ok      bool
	maskers map[string]*tc.Masker
}

// NewMaskCache new a MaskCache.
func NewMaskCache(repo MaskRuleRepo, logger *slog.Logger) *MaskCache {
	return &MaskCache{repo: repo, log: logger, now: time.Now, maskers: map[string]*tc.Masker{}}
}

// For 取数据源 datasourceID 上生效的 Masker。规则读不出来时：有旧规则就继续用旧的（告警）；一次都没读到过则
// 返回错误——宁可查询失败，也不把没脱敏的数据放出去。
func (c *MaskCache) For(ctx context.Context, datasourceID string) (*tc.Masker, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.ok || c.now().Sub(c.loaded) >= maskRuleTTL {
		rules, err := c.repo.ListEnabled(ctx)
		switch {
		case err == nil:
			c.rules, c.ok, c.maskers = rules, true, map[string]*tc.Masker{}
			c.loaded = c.now()
		case c.ok:
			c.log.WarnContext(ctx, "reload mask rules failed; keep using the previous rules", "error", err)
			c.loaded = c.now() // 退避到下一个周期再试，不让每个请求都撞数据库
		default:
			return nil, err
		}
	}
	if m, hit := c.maskers[datasourceID]; hit {
		return m, nil
	}
	m, invalid := tc.NewMasker(c.rules, datasourceID)
	if len(invalid) > 0 {
		c.log.WarnContext(ctx, "mask rules that do not compile are skipped", "rule_ids", invalid)
	}
	c.maskers[datasourceID] = m
	return m, nil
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
