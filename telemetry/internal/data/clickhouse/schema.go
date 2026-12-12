package clickhouse

import (
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// OTel 表结构（OpenTelemetry Collector clickhouse exporter 的 otel_logs）的固定列名。标准字段的缺省来源只在契约里
// 定义一次（tc.EffectiveMapping），core 算数据范围、校验数据源用的是同一份。
const (
	otelTimeColumn     = tc.OTelTimeColumn
	otelPartTimeColumn = "TimestampTime" // 新版 exporter 的分区 / 主键列（DateTime）；老版本的表没有
	otelAttrsColumn    = tc.OTelAttrsColumn
	otelResourceColumn = tc.OTelResourceColumn
)

// colKind 列的类别：决定比较与展示时要不要经 toString。
type colKind int

const (
	colOther  colKind = iota // 其它类型：比较与展示都经 toString
	colString                // String / LowCardinality(String)
	colMap                   // Map(String, String)（键、值可带 LowCardinality）
)

// colInfo system.columns 里的一列。
type colInfo struct {
	Name string
	Type string
	// DefaultKind 空 / DEFAULT / MATERIALIZED / ALIAS / EPHEMERAL。
	DefaultKind string
}

// column 表里一个可用的列（列名已通过校验，q 是引用后的写法）。
type column struct {
	idx  int
	name string
	q    string
	typ  string
	kind colKind
	// timeScale 时间列的小数位：DateTime 为 0，DateTime64(p) 为 p；不是时间列为 -1。
	timeScale int
}

// fieldRef 一个字段在表里的落点：列本身，或 Map 列的一个键。alt 非空表示「没写明是哪个 Map 的键」，
// 先看 col（日志属性）再看 alt（资源属性）。
type fieldRef struct {
	col   *column
	alt   *column
	key   string
	isKey bool
}

// name 字段的规范名：列名，或「Map 列名.键」。字段列表与行里的 Fields 都用这个名字，拿它当过滤字段能解析回同一个落点。
func (r fieldRef) name() string {
	if r.isKey {
		return r.col.name + "." + r.key
	}
	return r.col.name
}

// table 一个数据源的表结构：解析好的列、时间列、标准字段的落点。只读，可跨请求共享。
type table struct {
	// from 引用后的「库.表」。
	from   string
	cols   []*column
	byName map[string]*column
	// time 主时间列；partTime OTel 表的 TimestampTime（没有为 nil）：时间范围同时落在它上面以命中分区与主键。
	time     *column
	partTime *column
	// attrs / resource 日志属性、资源属性的 Map 列（没有为 nil）。
	attrs    *column
	resource *column
	// std 标准字段键 → 落点（不含 time）；没映射或解析不到的键不在里面。
	std map[string]fieldRef
	// stdCols 直接充当时间 / 消息的列下标：行的 Fields 里不再重复它们。
	stdCols map[int]bool
	// hash 行的次序键表达式：全部可用列的 cityHash64。同一时间戳内靠它定序，两种表结构下都算得出来。
	hash string
}

// misconfigured 数据源配置与表对不上：不是用户查询的问题，按「数据源不可用」报，信息给管理员看。
func misconfigured(format string, args ...any) error {
	return tc.Errorf(tc.ReasonDatasourceUnreachable, "clickhouse datasource is misconfigured: "+format, args...)
}

// unwrap 去掉一层 Wrapper(…) 包装；不是这个包装返回 ok=false。
func unwrap(typ, wrapper string) (string, bool) {
	if strings.HasPrefix(typ, wrapper+"(") && strings.HasSuffix(typ, ")") {
		return typ[len(wrapper)+1 : len(typ)-1], true
	}
	return typ, false
}

// isStringType 报告类型是否 String / LowCardinality(String)（不含 Nullable：NULL 要经 ifNull 处理）。
func isStringType(typ string) bool {
	typ, _ = unwrap(typ, "LowCardinality")
	return typ == "String"
}

// classifyType 按类型名归类，并给出时间列的小数位（不是时间列为 -1）。
func classifyType(typ string) (colKind, int) {
	if isStringType(typ) {
		return colString, -1
	}
	if inner, ok := unwrap(typ, "Map"); ok {
		// Map(K, V)：K 与 V 都是 String（可带 LowCardinality）才当属性表用；K 不含逗号，按第一个逗号切。
		if k, v, found := strings.Cut(inner, ", "); found && isStringType(k) && isStringType(v) {
			return colMap, -1
		}
		return colOther, -1
	}
	if typ == "DateTime" || strings.HasPrefix(typ, "DateTime(") {
		return colOther, 0
	}
	if inner, ok := unwrap(typ, "DateTime64"); ok {
		digits, _, _ := strings.Cut(inner, ",")
		if p, err := strconv.Atoi(strings.TrimSpace(digits)); err == nil && p >= 0 && p <= 9 {
			return colOther, p
		}
	}
	return colOther, -1
}

// plainHashTypes 可以原样交给 cityHash64 的标量类型（前缀匹配，已去掉 LowCardinality）。
var plainHashTypes = []string{
	"String", "FixedString(", "Int", "UInt", "Float", "Bool", "Date", "UUID", "Enum", "IPv4", "IPv6", "Decimal",
}

// hashArg 一列在次序键里的写法。cityHash64 的参数里有 NULL 时结果是 NULL、复合类型里有 NULL 时直接报错，
// 所以：可空列拆成「是否为 NULL」与「字符串形式」两个参数；已知的标量类型与属性 Map 原样；
// 其余类型（数组、元组、别的 Map……）取字符串形式。
func hashArg(c *column) string {
	typ, _ := unwrap(c.typ, "LowCardinality")
	if _, nullable := unwrap(typ, "Nullable"); nullable {
		return "isNull(" + c.q + "), ifNull(toString(" + c.q + "), '')"
	}
	if c.kind == colMap {
		return c.q
	}
	for _, p := range plainHashTypes {
		if strings.HasPrefix(typ, p) && !strings.Contains(typ, "Nullable") {
			return c.q
		}
	}
	return "toString(" + c.q + ")"
}

// buildTable 由数据源配置与 system.columns 的结果算出表结构。纯函数。
// unresolved 是「填了映射但在表里找不到落点」的标准字段键：查询时它们按未映射处理（范围条件匹配不到任何行），
// 连接测试把它们报给管理员。
func buildTable(spec *tc.ClickHouseSpec, m tc.Mapping, infos []colInfo) (t *table, unresolved []string, err error) {
	if spec == nil {
		return nil, nil, misconfigured("the clickhouse section is missing")
	}
	db, okDB := quoteName(spec.Database)
	tbl, okTbl := quoteName(spec.Table)
	if !okDB || !okTbl {
		return nil, nil, misconfigured("database and table must be plain identifiers (letters, digits, underscore)")
	}
	switch spec.Schema {
	case "", tc.CHSchemaOTel, tc.CHSchemaCustom:
	default:
		return nil, nil, misconfigured("unknown schema %q", spec.Schema)
	}
	t = &table{from: db + "." + tbl, byName: map[string]*column{}, std: map[string]fieldRef{}, stdCols: map[int]bool{}}
	hashArgs := make([]string, 0, len(infos))
	for _, in := range infos {
		q, ok := quoteColumn(in.Name)
		// ALIAS / EPHEMERAL 列不存数据；名字不合字符集的列不可见。
		if !ok || in.DefaultKind == "ALIAS" || in.DefaultKind == "EPHEMERAL" || t.byName[in.Name] != nil {
			continue
		}
		c := &column{idx: len(t.cols), name: in.Name, q: q, typ: in.Type}
		c.kind, c.timeScale = classifyType(in.Type)
		t.cols = append(t.cols, c)
		t.byName[c.name] = c
		hashArgs = append(hashArgs, hashArg(c))
	}
	if len(t.cols) == 0 {
		return nil, nil, tc.Errorf(tc.ReasonDatasourceUnreachable,
			"table %s.%s does not exist or is not visible to this account", spec.Database, spec.Table)
	}
	t.hash = "cityHash64(" + strings.Join(hashArgs, ", ") + ")"

	otel := spec.Schema != tc.CHSchemaCustom
	mapColumn := func(name, fallback, label string) (*column, error) {
		if name == "" {
			if !otel {
				return nil, nil
			}
			// OTel 表缺省的属性列：老表可能没有，没有就当没配。
			if c := t.byName[fallback]; c != nil && c.kind == colMap {
				return c, nil
			}
			return nil, nil
		}
		c := t.byName[name]
		if c == nil || c.kind != colMap {
			return nil, misconfigured("%s %q is not a Map(String, String) column of the table", label, name)
		}
		return c, nil
	}
	if t.attrs, err = mapColumn(spec.AttrsColumn, otelAttrsColumn, "attrs_column"); err != nil {
		return nil, nil, err
	}
	if t.resource, err = mapColumn(spec.ResourceColumn, otelResourceColumn, "resource_column"); err != nil {
		return nil, nil, err
	}

	// 生效的字段映射：OTel 表结构下数据源没填的键取契约里的缺省来源，自建表只认数据源填的。
	eff := tc.EffectiveMapping(tc.KindClickHouse, tc.DatasourceSpec{Mapping: m, ClickHouse: spec})
	if eff.Time == "" {
		return nil, nil, misconfigured("the time field is not mapped")
	}
	t.time = t.byName[eff.Time]
	if t.time == nil || t.time.timeScale < 0 || strings.HasPrefix(t.time.typ, "Nullable(") {
		return nil, nil, misconfigured("time field %q must be a DateTime or DateTime64 column of the table", eff.Time)
	}
	t.stdCols[t.time.idx] = true
	if otel && t.time.name == otelTimeColumn {
		if c := t.byName[otelPartTimeColumn]; c != nil && c.timeScale == 0 {
			t.partTime = c
		}
	}
	for _, k := range tc.StdKeys() {
		name := eff.Field(k)
		if k == tc.StdTime || name == "" {
			continue
		}
		ref, ok := t.lookup(name)
		if !ok {
			unresolved = append(unresolved, k)
			continue
		}
		t.std[k] = ref
		if k == tc.StdMessage && !ref.isKey {
			t.stdCols[ref.col.idx] = true
		}
	}
	return t, unresolved, nil
}

// lookup 把后端字段名解析成落点，按这个顺序：
//  1. 表里的列；
//  2. 「Map 列名.键」（如 ResourceAttributes.k8s.pod.name）；
//  3. 属性键：日志属性列与资源属性列都配了就先看前者再看后者，只配了一个就看那一个。
//
// 三样都对不上（既不是列，表也没有属性列）返回 ok=false。
func (t *table) lookup(name string) (fieldRef, bool) {
	if !tc.ValidFieldName(name) {
		return fieldRef{}, false
	}
	if c := t.byName[name]; c != nil {
		return fieldRef{col: c}, true
	}
	for i := 0; i < len(name)-1; i++ {
		if name[i] != '.' {
			continue
		}
		if c := t.byName[name[:i]]; c != nil && c.kind == colMap {
			return fieldRef{col: c, key: name[i+1:], isKey: true}, true
		}
	}
	switch {
	case t.attrs != nil && t.resource != nil && t.attrs != t.resource:
		return fieldRef{col: t.attrs, alt: t.resource, key: name, isKey: true}, true
	case t.attrs != nil:
		return fieldRef{col: t.attrs, key: name, isKey: true}, true
	case t.resource != nil:
		return fieldRef{col: t.resource, key: name, isKey: true}, true
	}
	return fieldRef{}, false
}

// resolve 把过滤条件里的字段名（标准字段键或后端字段名）解析成落点。
func (t *table) resolve(name string) (fieldRef, bool) {
	if name == tc.StdTime {
		return fieldRef{col: t.time}, true
	}
	if tc.IsStdKey(name) {
		// 标准字段键只认映射：恰好有同名的列也不拿来顶替（那一列未必是这个含义，范围条件尤其不能猜）。
		ref, ok := t.std[name]
		return ref, ok
	}
	return t.lookup(name)
}

// stdOf 落点对应的标准字段键（字段列表里标注用）；没有返回空。
func (t *table) stdOf(name string) string {
	if name == t.time.name {
		return tc.StdTime
	}
	for _, k := range tc.StdKeys() {
		if ref, ok := t.std[k]; ok && ref.alt == nil && ref.name() == name {
			return k
		}
	}
	return ""
}
