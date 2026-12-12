package clickhouse

import (
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 语句生成。全部是纯函数：输入表结构、查询与数据范围，输出语句文本与绑定参数。
// 语句文本里只会出现三样东西：本文件写死的 SQL 骨架、通过校验并引用的标识符、参数占位符。

// hashAlias 行次序键（table.hash）在语句里的别名。
const hashAlias = "_tel_h"

// ---------------------------------------------------------------------------
// 参数绑定
// ---------------------------------------------------------------------------

// param 一个绑定参数：name 不带 param_ 前缀，value 是发给 ClickHouse 的文本。
type param struct {
	name  string
	value string
}

// binder 收集绑定参数并给出占位符 {pN:Type}。占位符由序号与写死的类型名组成，不含任何外部输入。
type binder struct {
	params []param
}

func (b *binder) add(typ, value string) string {
	name := "p" + strconv.Itoa(len(b.params))
	b.params = append(b.params, param{name: name, value: value})
	return "{" + name + ":" + typ + "}"
}

// str 绑定一个字符串。
func (b *binder) str(v string) string { return b.add("String", escapeParam(v)) }

// strs 绑定一组字符串，返回逗号分隔的占位符（IN 列表用）。
func (b *binder) strs(vs []string) string {
	out := make([]string, len(vs))
	for i, v := range vs {
		out[i] = b.str(v)
	}
	return strings.Join(out, ", ")
}

// i64 / u64 绑定整数。
func (b *binder) i64(v int64) string  { return b.add("Int64", strconv.FormatInt(v, 10)) }
func (b *binder) u64(v uint64) string { return b.add("UInt64", strconv.FormatUint(v, 10)) }

// f64 绑定一个浮点数（text 是 strconv 规范化过的十进制文本）。
func (b *binder) f64(text string) string { return b.add("Float64", text) }

// paramEscaper String 参数的转义：ClickHouse 按「转义文本」（同 TSV）解析参数值——反斜杠起转义，
// 裸的制表符 / 换行会被当成值的结束而报错。
var paramEscaper = strings.NewReplacer(
	`\`, `\\`, "\t", `\t`, "\n", `\n`, "\r", `\r`, "\x00", `\0`, "\b", `\b`, "\f", `\f`,
)

// escapeParam 把字符串编码成参数值文本。
func escapeParam(s string) string { return paramEscaper.Replace(s) }

// ---------------------------------------------------------------------------
// 字段表达式
// ---------------------------------------------------------------------------

// sql 字段的字符串视图：String 列直接用（保住主键 / 索引），其它类型经 toString，NULL 当空串；
// Map 键取下标（缺键是空串）。行里的 Std / Fields 取的是同一个视图（result.go 的 value），两边口径一致。
func (r fieldRef) sql(b *binder) string {
	switch {
	case !r.isKey:
		if r.col.kind == colString {
			return r.col.q
		}
		return "ifNull(toString(" + r.col.q + "), '')"
	case r.alt == nil:
		return r.col.q + "[" + b.str(r.key) + "]"
	}
	k := b.str(r.key)
	return "if(mapContains(" + r.col.q + ", " + k + "), " + r.col.q + "[" + k + "], " + r.alt.q + "[" + k + "])"
}

// exists 字段存在：列非空，或 Map 里有这个键。
func (r fieldRef) exists(b *binder) string {
	switch {
	case !r.isKey:
		return "(" + r.sql(b) + " != '')"
	case r.alt == nil:
		return "mapContains(" + r.col.q + ", " + b.str(r.key) + ")"
	}
	k := b.str(r.key)
	return "(mapContains(" + r.col.q + ", " + k + ") OR mapContains(" + r.alt.q + ", " + k + "))"
}

// ---------------------------------------------------------------------------
// 时间
// ---------------------------------------------------------------------------

const nsPerSec = int64(1e9)

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && a < 0 {
		q--
	}
	return q
}

func ceilDiv(a, b int64) int64 { return -floorDiv(-a, b) }

// timeConst 与时间列同类的常量：DateTime 列用秒，DateTime64 列用纳秒。sec / ns 由调用方按取整方向算好。
func timeConst(c *column, b *binder, ns int64, ceil bool) string {
	if c.timeScale == 0 {
		sec := floorDiv(ns, nsPerSec)
		if ceil {
			sec = ceilDiv(ns, nsPerSec)
		}
		return "fromUnixTimestamp(" + b.i64(sec) + ")"
	}
	return "fromUnixTimestamp64Nano(" + b.i64(ns) + ")"
}

// timeBounds 时间范围 [loNs, hiNs)（hiInclusive 时右闭）落在主时间列上的条件；OTel 表另有 TimestampTime 时再加一组
// 放宽到整秒的条件（超集，不改变结果），让分区裁剪与主键生效。
func timeBounds(t *table, b *binder, loNs, hiNs int64, hiInclusive bool) []string {
	// DateTime 列的值是整秒：t*1e9 >= lo ⇔ t >= ceil(lo/1e9)；t*1e9 < hi ⇔ t < ceil(hi/1e9)；t*1e9 <= hi ⇔ t <= floor(hi/1e9)。
	hiOp, hiCeil := " < ", true
	if hiInclusive {
		hiOp, hiCeil = " <= ", false
	}
	out := []string{
		t.time.q + " >= " + timeConst(t.time, b, loNs, true),
		t.time.q + hiOp + timeConst(t.time, b, hiNs, hiCeil),
	}
	if t.partTime != nil {
		out = append(out,
			t.partTime.q+" >= "+timeConst(t.partTime, b, loNs, false),
			t.partTime.q+" <= "+timeConst(t.partTime, b, hiNs, false),
		)
	}
	return out
}

// tsNsSQL 行时间戳（Unix 纳秒）的表达式。
func tsNsSQL(t *table) string {
	switch t.time.timeScale {
	case 0:
		return "toUnixTimestamp(" + t.time.q + ") * 1000000000"
	case 9:
		return "toUnixTimestamp64Nano(" + t.time.q + ")"
	}
	return "toUnixTimestamp64Nano(toDateTime64(" + t.time.q + ", 9))"
}

// seekSQL 游标 / 上下文的定位条件：按（时间, 次序键）排序时，位于 (ts, h) 之后（asc）或之前（desc）的行；
// inclusive 时含 (ts, h) 本身。前面再带一个纯时间的上 / 下界，主键能用上。
func seekSQL(t *table, b *binder, ts int64, h uint64, asc, inclusive bool) string {
	c := timeConst(t.time, b, ts, false)
	hv := b.u64(h)
	cmp, bound := " < ", " <= "
	if asc {
		cmp, bound = " > ", " >= "
	}
	hcmp := cmp
	if inclusive {
		hcmp = bound
	}
	q := t.time.q
	return "(" + q + bound + c + " AND (" + q + cmp + c + " OR " + hashAlias + hcmp + hv + "))"
}

// ---------------------------------------------------------------------------
// 条件
// ---------------------------------------------------------------------------

// conds 一条语句的 WHERE 的各部分。拼接顺序固定：时间范围 AND (用户条件) AND 定位条件 AND (数据范围)。
// 用户条件与数据范围各自整体包在括号里，数据范围总在最外层的合取上——用户条件里写什么都松动不了它。
type conds struct {
	// time 时间范围（主时间列，及 OTel 的 TimestampTime）。
	time []string
	// user 用户条件（builder 的 filters / keyword 或原生片段），已带括号；没有为空。
	user string
	// extra 游标、上下文的定位条件，每项已带括号。
	extra []string
	// scope 数据范围，已带括号；不受限为空。
	scope string
}

func (c conds) sql() string {
	parts := append([]string{}, c.time...)
	if c.user != "" {
		parts = append(parts, c.user)
	}
	parts = append(parts, c.extra...)
	if c.scope != "" {
		parts = append(parts, c.scope)
	}
	return strings.Join(parts, " AND ")
}

// nsPerMs 毫秒 → 纳秒；maxMs 是换算不溢出的毫秒上界。
const (
	nsPerMs = int64(1e6)
	maxMs   = int64(1) << 62 / nsPerMs
)

// buildConds 检索类查询的条件：时间范围 + 用户条件 + 数据范围。
func buildConds(t *table, b *binder, q *tc.LogQuery, scope tc.Scope) (conds, error) {
	if q.FromMs <= 0 || q.ToMs <= q.FromMs || q.ToMs > maxMs {
		return conds{}, tc.Errorf(tc.ReasonQueryInvalid, "time range is invalid")
	}
	c := conds{time: timeBounds(t, b, q.FromMs*nsPerMs, q.ToMs*nsPerMs, false)}
	user, err := userSQL(t, b, q)
	if err != nil {
		return conds{}, err
	}
	c.user = user
	c.scope = scopeSQL(t, b, scope)
	return c, nil
}

// userSQL 用户条件：原生片段非空时只用它，否则是 filters 与 keyword 的合取。返回值整体带括号；没有条件为空。
func userSQL(t *table, b *binder, q *tc.LogQuery) (string, error) {
	if q.Native != "" {
		return nativeSQL(t, b, q.Native)
	}
	parts := make([]string, 0, len(q.Filters)+1)
	for _, f := range q.Filters {
		s, err := filterSQL(t, b, f)
		if err != nil {
			return "", err
		}
		parts = append(parts, s)
	}
	if q.Keyword != "" {
		ref, ok := t.std[tc.StdMessage]
		if !ok {
			return "", tc.Errorf(tc.ReasonQueryInvalid, "keyword search needs the message field to be mapped on this datasource")
		}
		parts = append(parts, "(positionCaseInsensitive("+ref.sql(b)+", "+b.str(q.Keyword)+") > 0)")
	}
	if len(parts) == 0 {
		return "", nil
	}
	return "(" + strings.Join(parts, " AND ") + ")", nil
}

// filterSQL 一个过滤条件。取值全部走参数；包含用 positionCaseInsensitive（子串匹配，没有通配符要转义），
// 正则用 match（RE2）。
func filterSQL(t *table, b *binder, f tc.Filter) (string, error) {
	ref, ok := t.resolve(f.Field)
	if !ok {
		return "", tc.Errorf(tc.ReasonQueryInvalid, "field %q is not a column or attribute of this datasource", f.Field)
	}
	one := func() (string, error) {
		if len(f.Values) != 1 {
			return "", tc.Errorf(tc.ReasonQueryInvalid, "filter %s %s takes exactly one value", f.Field, f.Op)
		}
		return b.str(f.Values[0]), nil
	}
	var expr string
	switch f.Op {
	case tc.OpEq, tc.OpNe, tc.OpContains, tc.OpNotContains, tc.OpRegex, tc.OpNotRegex:
		s := ref.sql(b)
		v, err := one()
		if err != nil {
			return "", err
		}
		switch f.Op {
		case tc.OpEq:
			expr = s + " = " + v
		case tc.OpNe:
			expr = s + " != " + v
		case tc.OpContains:
			expr = "positionCaseInsensitive(" + s + ", " + v + ") > 0"
		case tc.OpNotContains:
			expr = "positionCaseInsensitive(" + s + ", " + v + ") = 0"
		case tc.OpRegex:
			expr = "match(" + s + ", " + v + ")"
		default:
			expr = "NOT match(" + s + ", " + v + ")"
		}
	case tc.OpIn, tc.OpNotIn:
		if len(f.Values) == 0 {
			return "", tc.Errorf(tc.ReasonQueryInvalid, "filter %s %s needs at least one value", f.Field, f.Op)
		}
		op := " IN ("
		if f.Op == tc.OpNotIn {
			op = " NOT IN ("
		}
		expr = ref.sql(b) + op + b.strs(f.Values) + ")"
	case tc.OpExists:
		expr = ref.exists(b)
	case tc.OpNotExists:
		expr = "NOT " + ref.exists(b)
	default:
		return "", tc.Errorf(tc.ReasonQueryInvalid, "filter operator %q is not supported", f.Op)
	}
	return "(" + expr + ")", nil
}

// scopeSQL 数据范围：((g1) OR (g2) …)，每个 Grant 是其条件的合取，取值走参数。不受限返回空。
// 匹配不到任何行的情况一律生成 0，不省略：字段没映射到表上、取值为空、范围里一个 Grant 都没有。
func scopeSQL(t *table, b *binder, s tc.Scope) string {
	if s.Unrestricted {
		return ""
	}
	grants := make([]string, 0, len(s.Grants))
	for _, g := range s.Grants {
		parts := make([]string, 0, len(g.Conds))
		for _, c := range g.Conds {
			ref, ok := t.std[c.Field]
			// 空串不在任何取值集合里（与复核的口径一致：缺字段的行不通过）。
			values := make([]string, 0, len(c.Values))
			for _, v := range c.Values {
				if v != "" {
					values = append(values, v)
				}
			}
			if !ok || !tc.IsScopeField(c.Field) || len(values) == 0 {
				parts = append(parts, "0")
				continue
			}
			parts = append(parts, ref.sql(b)+" IN ("+b.strs(values)+")")
		}
		if len(parts) == 0 {
			// 空 Grant = 该数据源不受限（规整后的范围不会带它；按字面语义处理）。
			parts = append(parts, "1")
		}
		grants = append(grants, "("+strings.Join(parts, " AND ")+")")
	}
	if len(grants) == 0 {
		return "(0)"
	}
	return "(" + strings.Join(grants, " OR ") + ")"
}

// ---------------------------------------------------------------------------
// 原生片段：AST → SQL
// ---------------------------------------------------------------------------

// nativeSQL 解析片段并从 AST 重新生成条件（整体带括号）。
func nativeSQL(t *table, b *binder, src string) (string, error) {
	n, err := parseNative(src)
	if err != nil {
		return "", err
	}
	s, err := genNative(t, b, n)
	if err != nil {
		return "", err
	}
	// 复合节点自带括号；单独一个操作数（如 match(...)）补一层，保证用户条件总是一个括号组。
	if !strings.HasPrefix(s, "(") {
		s = "(" + s + ")"
	}
	return s, nil
}

// genNative 从 AST 生成 SQL。每个复合节点都带括号（优先级不靠运算符表）；标识符必须是表里的列或已映射的
// 标准字段键；字面量一律变成参数。
func genNative(t *table, b *binder, n node) (string, error) {
	switch n := n.(type) {
	case strNode:
		return b.str(n.val), nil
	case numNode:
		if n.integer {
			v, err := strconv.ParseInt(n.text, 10, 64)
			if err != nil {
				return "", tc.Errorf(tc.ReasonQueryInvalid, "native filter has a malformed number")
			}
			return b.i64(v), nil
		}
		return b.f64(n.text), nil
	case identNode:
		if c := t.byName[n.name]; c != nil {
			return c.q, nil
		}
		if ref, ok := t.std[n.name]; ok {
			return ref.sql(b), nil
		}
		return "", tc.Errorf(tc.ReasonQueryInvalid, "native filter refers to unknown column %q", clip(n.name))
	case indexNode:
		c := t.byName[n.col]
		if c == nil {
			return "", tc.Errorf(tc.ReasonQueryInvalid, "native filter refers to unknown column %q", clip(n.col))
		}
		if c.kind != colMap {
			return "", tc.Errorf(tc.ReasonQueryInvalid, "column %q is not a Map(String, String) column and cannot be subscripted", c.name)
		}
		return c.q + "[" + b.str(n.key) + "]", nil
	case callNode:
		args := make([]string, len(n.args))
		for i, a := range n.args {
			s, err := genNative(t, b, a)
			if err != nil {
				return "", err
			}
			args[i] = s
		}
		return n.fn + "(" + strings.Join(args, ", ") + ")", nil
	case cmpNode:
		l, r, err := genPair(t, b, n.l, n.r)
		if err != nil {
			return "", err
		}
		return "(" + l + " " + n.op + " " + r + ")", nil
	case likeNode:
		l, r, err := genPair(t, b, n.l, n.r)
		if err != nil {
			return "", err
		}
		op := "LIKE"
		if n.noCase {
			op = "ILIKE"
		}
		if n.negate {
			op = "NOT " + op
		}
		return "(" + l + " " + op + " " + r + ")", nil
	case inNode:
		l, err := genNative(t, b, n.l)
		if err != nil {
			return "", err
		}
		items := make([]string, len(n.list))
		for i, it := range n.list {
			if items[i], err = genNative(t, b, it); err != nil {
				return "", err
			}
		}
		op := " IN ("
		if n.negate {
			op = " NOT IN ("
		}
		return "(" + l + op + strings.Join(items, ", ") + "))", nil
	case logicNode:
		items := make([]string, len(n.items))
		for i, it := range n.items {
			s, err := genNative(t, b, it)
			if err != nil {
				return "", err
			}
			items[i] = s
		}
		return "(" + strings.Join(items, " "+n.op+" ") + ")", nil
	case notNode:
		x, err := genNative(t, b, n.x)
		if err != nil {
			return "", err
		}
		return "(NOT " + x + ")", nil
	}
	return "", tc.Errorf(tc.ReasonQueryInvalid, "native filter has an unsupported expression")
}

func genPair(t *table, b *binder, l, r node) (string, string, error) {
	ls, err := genNative(t, b, l)
	if err != nil {
		return "", "", err
	}
	rs, err := genNative(t, b, r)
	return ls, rs, err
}

// clip 报错时回显的名字至多 64 字节（名字已是受限字符集）。
func clip(s string) string {
	if len(s) > 64 {
		return s[:64] + "…"
	}
	return s
}

// ---------------------------------------------------------------------------
// 语句
// ---------------------------------------------------------------------------

// selectList 检索结果的列：时间戳（纳秒）、次序键、然后是表的每一列——Map 与 String 列原样，其它类型经 toString。
// 结果按 JSONCompactEachRow 取，列按位置对应 table.cols，不依赖列名。
func selectList(t *table) string {
	out := make([]string, 0, len(t.cols)+2)
	out = append(out, "toString("+tsNsSQL(t)+")", "toString("+hashAlias+")")
	for _, c := range t.cols {
		if c.kind == colOther {
			out = append(out, "toString("+c.q+")")
		} else {
			out = append(out, c.q)
		}
	}
	return strings.Join(out, ", ")
}

// rowsSQL 取行的语句：按（时间, 次序键）排序，取 limit 行、跳过 offset 行。
func rowsSQL(t *table, c conds, asc bool, limit, offset int) string {
	dir := " DESC"
	if asc {
		dir = " ASC"
	}
	s := "WITH " + t.hash + " AS " + hashAlias + " SELECT " + selectList(t) + " FROM " + t.from +
		" WHERE " + c.sql() + " ORDER BY " + t.time.q + dir + ", " + hashAlias + dir + " LIMIT " + strconv.Itoa(limit)
	if offset > 0 {
		s += " OFFSET " + strconv.Itoa(offset)
	}
	return s + " FORMAT JSONCompactEachRow"
}

// histogramMaxRows 直方图结果的行数上限（桶 × 级别）。
const histogramMaxRows = 5000

// histogramSQL 数量分布：按 intervalSec 秒分桶（toStartOfInterval 的秒级间隔按 Unix 纪元对齐，与时区无关），
// 映射了 level 时再按级别分组。列：桶起点（Unix 秒）、级别（没有 level 时不出这一列）、数量。
func histogramSQL(t *table, b *binder, c conds, intervalSec int64) (string, bool) {
	bucket := "toUnixTimestamp(toStartOfInterval(" + t.time.q + ", toIntervalSecond(" + b.i64(intervalSec) + ")))"
	level, hasLevel := t.std[tc.StdLevel]
	cols, group := bucket+" AS b", "b"
	if hasLevel {
		cols += ", " + level.sql(b) + " AS l"
		group += ", l"
	}
	return "SELECT " + cols + ", count() AS c FROM " + t.from + " WHERE " + c.sql() + " GROUP BY " + group +
		" ORDER BY b LIMIT " + strconv.Itoa(histogramMaxRows) + " FORMAT JSONCompactEachRow", hasLevel
}

// fieldValuesSQL 字段取值 Top N：空值不计。列：取值、数量。
func fieldValuesSQL(t *table, b *binder, c conds, ref fieldRef, top int) string {
	return "SELECT " + ref.sql(b) + " AS v, count() AS c FROM " + t.from + " WHERE " + c.sql() +
		" GROUP BY v HAVING v != '' ORDER BY c DESC, v ASC LIMIT " + strconv.Itoa(top) + " FORMAT JSONCompactEachRow"
}

// Map 键的采样规模：取时间范围内至多 mapKeySampleRows 行，统计其中出现的键，每个 Map 列至多 mapKeyLimit 个。
const (
	mapKeySampleRows = 2000
	mapKeyLimit      = 200
)

// mapKeysSQL 一个 Map 列里出现的键（按出现次数降序）。只在数据范围内的行里采样：范围外才有的键不透露。
func mapKeysSQL(t *table, c conds, m *column) string {
	return "SELECT k, count() AS c FROM (SELECT " + m.q + " AS m FROM " + t.from + " WHERE " + c.sql() +
		" LIMIT " + strconv.Itoa(mapKeySampleRows) + ") ARRAY JOIN mapKeys(m) AS k GROUP BY k ORDER BY c DESC, k ASC LIMIT " +
		strconv.Itoa(mapKeyLimit) + " FORMAT JSONCompactEachRow"
}

// columnsSQL 取表的列（system.columns）。库名、表名在这里是取值，走参数。
func columnsSQL(b *binder, database, tbl string) string {
	return "SELECT name, type, default_kind FROM system.columns WHERE database = " + b.str(database) +
		" AND table = " + b.str(tbl) + " ORDER BY position FORMAT JSONCompactEachRow"
}
