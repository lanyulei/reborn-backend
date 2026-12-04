package dbx

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/paging"

	"github.com/jackc/pgx/v5"
)

// Cond 动态 WHERE 的构造器：各域的列表查询此前都是「where 切片 + args 切片 + strconv.Itoa(len(args))」
// 手拼占位符，这里只写一份。条件片段里的 ? 按出现顺序换成 $n（编号自动递增），实参按序收集；
// 全部值都走参数，片段本身只能是代码内常量。
//
//	c := dbx.Where().Alive().Keyword([]string{"username", "nickname"}, kw)
//	if f.Status != nil { c.And("status = ?", *f.Status) }
//	where, args := c.Build()
//
// jsonb 的 ? 操作符与占位符冲突，片段里请改用 jsonb_exists()。
type Cond struct {
	exprs []string
	args  []any
}

// Where 新建空条件（Build 得到 "true"）。
func Where() *Cond { return &Cond{} }

// WhereArgs 以已有实参起始：语句的固定部分已经占用 $1..$k（如查询者 ID）时，后续占位符从 $k+1 起编号。
func WhereArgs(args ...any) *Cond { return &Cond{args: append([]any(nil), args...)} }

// And 追加一个条件片段；片段里 ? 的个数须与 args 相同（否则 panic——这是编程错误）。
func (c *Cond) And(expr string, args ...any) *Cond {
	if n := strings.Count(expr, "?"); n != len(args) {
		panic(fmt.Sprintf("dbx.Cond: %q has %d placeholders but %d args", expr, n, len(args)))
	}
	if len(args) == 0 {
		c.exprs = append(c.exprs, expr)
		return c
	}
	var b strings.Builder
	for _, part := range strings.SplitAfter(expr, "?") {
		if strings.HasSuffix(part, "?") {
			b.WriteString(part[:len(part)-1])
			b.WriteString(c.Add(args[0]))
			args = args[1:]
			continue
		}
		b.WriteString(part)
	}
	c.exprs = append(c.exprs, b.String())
	return c
}

// Add 只登记一个实参并返回其占位符（$n）：同一个值在片段里要引用多次、或片段的结构不便用 ? 表达时用。
func (c *Cond) Add(v any) string {
	c.args = append(c.args, v)
	return "$" + strconv.Itoa(len(c.args))
}

// Raw 追加不带实参的片段（代码内常量，如 "status <> 0"）。
func (c *Cond) Raw(expr string) *Cond {
	c.exprs = append(c.exprs, expr)
	return c
}

// Keyword 关键字模糊匹配：kw 为空不加条件；否则 `(c1 ILIKE $n OR c2 ILIKE $n ...)`，实参经 LikeContains 转义。
func (c *Cond) Keyword(cols []string, kw string) *Cond {
	if kw == "" || len(cols) == 0 {
		return c
	}
	p := c.Add(LikeContains(kw))
	parts := make([]string, len(cols))
	for i, col := range cols {
		parts[i] = col + " ILIKE " + p
	}
	c.exprs = append(c.exprs, "("+strings.Join(parts, " OR ")+")")
	return c
}

// UUIDs 按 ID 集合过滤：ids 为空不加条件；否则 `col = ANY($n::uuid[])`（字符串数组直传，库侧转型）。
func (c *Cond) UUIDs(col string, ids []string) *Cond {
	if len(ids) == 0 {
		return c
	}
	c.exprs = append(c.exprs, col+" = ANY("+c.Add(ids)+"::uuid[])")
	return c
}

// Alive 只取未软删的行（`delete_time IS NULL`）；alias 给出表别名时带前缀。
func (c *Cond) Alive(alias ...string) *Cond {
	col := "delete_time IS NULL"
	if len(alias) > 0 && alias[0] != "" {
		col = alias[0] + "." + col
	}
	c.exprs = append(c.exprs, col)
	return c
}

// Build 返回 WHERE 子句正文（不含 WHERE 关键字；没有条件时为 "true"）与实参的快照：之后再 Add 的实参
// 不在返回的切片里（LIMIT 之类的额外实参要在 Build 之前登记，或改用 Args() 取最新的）。
func (c *Cond) Build() (string, []any) {
	args := append([]any(nil), c.args...)
	if len(c.exprs) == 0 {
		return "true", args
	}
	return strings.Join(c.exprs, " AND "), args
}

// Args 当前已登记的实参（Build 之后再追加 LIMIT / OFFSET 之类时用）。
func (c *Cond) Args() []any { return c.args }

// NewestFirst 最常见的缺省排序：按创建时间倒序、同刻按 id 倒序（配置表 / 审计表的列表都用它）。
var NewestFirst = Sort{"": "create_time DESC, id DESC"}

// Sort 排序白名单：请求里的排序键 → ORDER BY 片段（代码内常量）。键 "" 是缺省排序，未知的键落到它。
// ORDER BY 只能从这里取，用户字符串进不了语句。
type Sort map[string]string

// OrderBy 按 key 取片段；key 不在表里取缺省（""）。没有缺省是编程错误，panic。
func (s Sort) OrderBy(key string) string {
	if v, ok := s[key]; ok && v != "" {
		return v
	}
	v, ok := s[""]
	if !ok || v == "" {
		panic("dbx.Sort: no default order (key \"\")")
	}
	return v
}

// PageQuery 一次分页列表：count + 页数据两条语句。
type PageQuery struct {
	// Name 用在错误说明里（"count <Name>" / "list <Name>" / "scan <Name>"）。
	Name string
	// Select 列清单；From 表（可带别名 / JOIN）；CountFrom 计数用的 FROM，空取 From（列表带 JOIN 只为取展示列时，
	// 计数可以只扫主表）。
	Select, From, CountFrom string
	// Where 条件；nil 表示不过滤。
	Where *Cond
	// Sort 排序白名单与请求里的排序键（见 Sort）。
	Sort    Sort
	SortKey string
	// Page 从 1 起；Size 每页条数。调用方应已 paging.Normalize；这里只兜底（页码 < 1 取 1、条数 < 1 取缺省）。
	Page, Size int64
	// Scan 每行调用一次。
	Scan func(rows pgx.Rows) error
}

// Page 执行分页列表：先计数，总数为 0 直接返回（不再查页数据）；否则按 Sort 排序、LIMIT / OFFSET 取页，
// 逐行交给 Scan。返回总数。
func Page(ctx context.Context, db Reader, q PageQuery) (int64, error) {
	cond := q.Where
	if cond == nil {
		cond = Where()
	}
	where, args := cond.Build()
	countFrom := q.CountFrom
	if countFrom == "" {
		countFrom = q.From
	}
	var total int64
	if err := db.QueryRow(ctx, "SELECT count(*) FROM "+countFrom+" WHERE "+where, args...).Scan(&total); err != nil {
		return 0, fmt.Errorf("count %s: %w", q.Name, err)
	}
	if total == 0 {
		return 0, nil
	}
	page, size := q.Page, q.Size
	if page < 1 {
		page = 1
	}
	if size < 1 {
		size = paging.DefaultPageSize
	}
	args = append(args, size, (page-1)*size)
	n := len(args)
	sql := "SELECT " + q.Select + " FROM " + q.From + " WHERE " + where +
		" ORDER BY " + q.Sort.OrderBy(q.SortKey) +
		" LIMIT $" + strconv.Itoa(n-1) + " OFFSET $" + strconv.Itoa(n)
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return 0, fmt.Errorf("list %s: %w", q.Name, err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := q.Scan(rows); err != nil {
			return 0, fmt.Errorf("scan %s: %w", q.Name, err)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("list %s: %w", q.Name, err)
	}
	return total, nil
}
