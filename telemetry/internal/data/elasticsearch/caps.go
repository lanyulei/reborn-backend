package elasticsearch

import (
	"context"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

// 字段类型判定。term / terms / 聚合要落在「不分词」的字段上：字段本身是 keyword、数值、ip 等类型时就是它自己；
// 是 text 时得用它的 .keyword 子字段（动态映射的缺省形态），直接对 text 字段做 term 匹配的是分词后的词元，
// 既会漏也会多。靠猜字段名不可靠，所以每次查询先用 _field_caps 取用到的字段的类型（带缓存）。

// fieldCap 一个字段在索引模式下的类型：类型名 → 是该类型的索引（各索引类型一致时 ES 不给索引清单，为 nil）。
type fieldCap struct {
	types map[string][]string
}

// capsView 字段名 → 类型；不在表里 = 没有任何索引映射了这个字段。
type capsView map[string]fieldCap

// isText 分词的类型：对它做 term 不是精确匹配，也不能聚合。
func isText(typ string) bool { return typ == "text" || typ == "match_only_text" }

// hasText 字段在某些索引里是 text。
func (v capsView) hasText(field string) bool {
	for typ := range v[field].types {
		if isText(typ) {
			return true
		}
	}
	return false
}

// target 一个可以做精确匹配的落点：字段名，以及（字段在各索引里类型不一致时）它只在哪些索引里可用。
type target struct {
	field   string
	indices []string
}

// exact 字段 field 做精确匹配 / 聚合时该用的落点：
//   - 没有索引映射它：就用它自己（匹配不到任何行，正是想要的）；
//   - 不含 text 类型：它自己；
//   - 含 text 类型：.keyword 子字段（有的话），外加「它自己，但只限于它不是 text 的那些索引」；
//   - 只有 text、又没有 .keyword：返回空——无法精确匹配，由调用方决定报错还是退而求其次。
func (v capsView) exact(field string) []target {
	if !v.hasText(field) {
		return []target{{field: field}}
	}
	var out []target
	if kw := field + ".keyword"; len(v[kw].types) > 0 && !v.hasText(kw) {
		out = append(out, target{field: kw})
	}
	var plain []string
	for typ, indices := range v[field].types {
		if !isText(typ) {
			plain = append(plain, indices...)
		}
	}
	if len(plain) > 0 {
		slices.Sort(plain)
		out = append(out, target{field: field, indices: slices.Compact(plain)})
	}
	return out
}

// capsResponse _field_caps 的响应。
type capsResponse struct {
	Fields map[string]map[string]struct {
		Indices       []string `json:"indices"`
		MetadataField bool     `json:"metadata_field"`
	} `json:"fields"`
}

func (r *capsResponse) view() capsView {
	v := make(capsView, len(r.Fields))
	for name, byType := range r.Fields {
		fc := fieldCap{types: make(map[string][]string, len(byType))}
		for typ, c := range byType {
			fc.types[typ] = c.Indices
		}
		v[name] = fc
	}
	return v
}

// capsTTL 字段类型的缓存时长。索引映射很少变；变了（新索引把某字段映射成了别的类型）至多这么久之后生效。
const capsTTL = 60 * time.Second

// capsCache 按数据源缓存字段类型，免得每次查询多一次往返。只缓存已保存的数据源（按 ID + 版本 + 索引模式）。
// 只缓存「主字段存在」的结论（连同它有没有 .keyword 子字段）；主字段还没有任何索引映射时不缓存——
// 字段随第一条日志出现后要立刻认出它的类型。
type capsCache struct {
	mu      sync.Mutex
	entries map[string]*capsEntry
}

type capsEntry struct {
	at     time.Time
	fields capsView
}

func newCapsCache() *capsCache { return &capsCache{entries: map[string]*capsEntry{}} }

// lookup 返回 names（及各自的 .keyword 子字段）的类型。names 里的空串与不合法的字段名被忽略。
func (c *capsCache) lookup(ctx context.Context, a *Adapter, t *biz.Target, index string, names []string) (capsView, error) {
	var bases []string
	for _, n := range names {
		if tc.ValidFieldName(n) && !slices.Contains(bases, n) {
			bases = append(bases, n)
		}
	}
	key := ""
	view := make(capsView, 2*len(bases))
	missing := bases
	if t.ID != "" {
		key = t.ID + "\x00" + strconv.Itoa(int(t.Version)) + "\x00" + index
		missing = nil
		c.mu.Lock()
		e := c.entries[key]
		if e != nil && time.Since(e.at) > capsTTL {
			delete(c.entries, key)
			e = nil
		}
		for _, n := range bases {
			if e == nil {
				missing = append(missing, n)
				continue
			}
			fc, ok := e.fields[n]
			if !ok {
				missing = append(missing, n)
				continue
			}
			view[n] = fc
			if kw, ok := e.fields[n+".keyword"]; ok {
				view[n+".keyword"] = kw
			}
		}
		c.mu.Unlock()
	}
	if len(missing) == 0 {
		return view, nil
	}
	ask := make([]string, 0, 2*len(missing))
	for _, n := range missing {
		ask = append(ask, n, n+".keyword")
	}
	var resp capsResponse
	q := url.Values{"fields": {strings.Join(ask, ",")}, "ignore_unavailable": {"true"}, "allow_no_indices": {"true"}}
	if err := a.do(ctx, t, data.Call{Path: "/" + index + "/_field_caps", Query: q}, &resp); err != nil {
		return nil, err
	}
	fetched := resp.view()
	for n, fc := range fetched {
		view[n] = fc
	}
	if key != "" && len(fetched) > 0 {
		c.mu.Lock()
		e := c.entries[key]
		if e == nil {
			// 顺手清掉过期的条目（数据源删了、改了版本的），表不会无限长大。
			for k, old := range c.entries {
				if time.Since(old.at) > capsTTL {
					delete(c.entries, k)
				}
			}
			e = &capsEntry{at: time.Now(), fields: capsView{}}
			c.entries[key] = e
		}
		for n, fc := range fetched {
			e.fields[n] = fc
		}
		c.mu.Unlock()
	}
	return view, nil
}
