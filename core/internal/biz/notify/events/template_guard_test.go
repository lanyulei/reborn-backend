package events

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"text/template/parse"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
)

// 迁移里预置的通知模板 / 路由与本包目录的一致性守护：
//   - 模板 {{ .Payload.xxx }}（含 .Payload.a.b 下钻、range / with 进入载荷后的相对引用、index .Payload "k"）引用的键
//     必须在该模板事件对应的载荷 struct 的 json tag 里；
//   - 模板的 event_type、路由的 event_pattern 引用的事件名必须能在目录里找到。

// migrationsDir 迁移目录（相对本包）。
const migrationsDir = coreRoot + "/migrations"

// templateOrphans 迁移里预置了模板、但 core 当前没有写入点的事件（模板留着给将来 / 用户自定义事件用）。只减不增。
var templateOrphans = map[string]string{
	// 0055 预置：新建 / 更新值班表不发通知（data/oncall 集成测试断言 published 事件为 0 条）。
	"oncall.schedule.published": "0055_oncall_share_token_notify",
}

// sqlRow 一条 INSERT 行：列名 → 字面量（非字符串字面量保留原文）。
type sqlRow struct {
	file, table string
	values      map[string]string
	// literals SELECT 形式的 INSERT（没有 VALUES 元组）：语句里全部字符串字面量。
	literals []string
	raw      string
}

// TestMigrationTemplatesReferenceKnownPayloadKeys 迁移预置模板引用的载荷键都在对应事件的 struct 里。
func TestMigrationTemplatesReferenceKnownPayloadKeys(t *testing.T) {
	t.Parallel()
	rows := loadInsertRows(t, "notify_template")
	if len(rows) < 20 {
		t.Fatalf("expected the preset templates to be found, got %d rows", len(rows))
	}
	var problems []string
	checked := 0
	for _, row := range rows {
		eventType, candidates, keys := row.values["event_type"], []Payload(nil), [][]string(nil)
		switch {
		case row.values != nil:
			keys = append(templateKeys(t, row.values["subject"]), templateKeys(t, row.values["body"])...)
			candidates = Lookup(eventType)
			if eventType == "*" {
				candidates = Catalog()
			}
		default:
			// SELECT 形式（0073：'k8s.event.' || r）：事件名按前缀归类，键从全部字符串字面量里取。
			for _, lit := range row.literals {
				keys = append(keys, templateKeys(t, lit)...)
			}
			if m := regexp.MustCompile(`'([a-z0-9][a-z0-9._-]*\.)'\s*\|\|`).FindStringSubmatch(row.raw); m != nil {
				eventType = m[1] + "*"
				candidates = lookupPrefix(m[1])
			}
		}
		label := fmt.Sprintf("%s template %s (event %s)", row.file, row.values["id"], eventType)
		if len(candidates) == 0 {
			if _, orphan := templateOrphans[eventType]; orphan {
				continue
			}
			problems = append(problems, label+": no payload struct defines this event (add it to biz/notify/events or to templateOrphans)")
			continue
		}
		for _, key := range keys {
			checked++
			if !anyHasPath(candidates, key) {
				problems = append(problems, fmt.Sprintf("%s: key .Payload.%s is not a field of %s", label, strings.Join(key, "."), typeNames(candidates)))
			}
		}
	}
	if checked < 100 {
		t.Fatalf("expected to check 100+ payload references, checked %d", checked)
	}
	if len(problems) > 0 {
		t.Fatalf("preset templates reference payload keys that no struct defines:\n  %s", strings.Join(problems, "\n  "))
	}
}

// TestMigrationRoutesMatchCatalogEvents 迁移预置路由的 event_pattern 都至少匹配目录里的一个事件。
func TestMigrationRoutesMatchCatalogEvents(t *testing.T) {
	t.Parallel()
	rows := loadInsertRows(t, "notify_route")
	if len(rows) < 5 {
		t.Fatalf("expected the preset routes to be found, got %d rows", len(rows))
	}
	names := EventNames()
	var problems []string
	for _, row := range rows {
		pattern := row.values["event_pattern"]
		if pattern == "" {
			problems = append(problems, row.file+": route row without event_pattern: "+row.raw)
			continue
		}
		matched := false
		for _, name := range names {
			if notifycontract.MatchPattern(pattern, name) {
				matched = true
				break
			}
		}
		if !matched {
			problems = append(problems, fmt.Sprintf("%s route %s: event_pattern %q matches no catalog event", row.file, row.values["name"], pattern))
		}
	}
	if len(problems) > 0 {
		t.Fatalf("%s", strings.Join(problems, "\n  "))
	}
}

// ---------------------------------------------------------------------------
// SQL 扫描：只认 INSERT INTO <table> (cols) VALUES (...), (...) 与 INSERT INTO <table> (cols) SELECT ...
// ---------------------------------------------------------------------------

func loadInsertRows(t *testing.T, table string) []sqlRow {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(migrationsDir, "*.up.sql"))
	if err != nil || len(files) == 0 {
		t.Fatalf("migrations not found: %v", err)
	}
	sort.Strings(files)
	var rows []sqlRow
	for _, f := range files {
		raw, err := os.ReadFile(f) //nolint:gosec // 测试读取仓库内迁移文件
		if err != nil {
			t.Fatal(err)
		}
		name := strings.TrimSuffix(filepath.Base(f), ".up.sql")
		for _, stmt := range splitStatements(string(raw)) {
			head := strings.ToUpper(strings.TrimSpace(stmt))
			if !strings.HasPrefix(head, "INSERT INTO "+strings.ToUpper(table)+" ") && !strings.HasPrefix(head, "INSERT INTO "+strings.ToUpper(table)+"(") {
				continue
			}
			rows = append(rows, parseInsert(t, name, table, stmt)...)
		}
	}
	return rows
}

// splitStatements 按分号切语句：跳过单引号字符串（” 转义）与 -- 注释里的分号。
func splitStatements(sql string) []string {
	var out []string
	var b strings.Builder
	inStr := false
	for i := 0; i < len(sql); i++ {
		c := sql[i]
		switch {
		case inStr:
			b.WriteByte(c)
			if c == '\'' {
				if i+1 < len(sql) && sql[i+1] == '\'' {
					b.WriteByte('\'')
					i++
				} else {
					inStr = false
				}
			}
		case c == '\'':
			inStr = true
			b.WriteByte(c)
		case c == '-' && i+1 < len(sql) && sql[i+1] == '-':
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
			b.WriteByte('\n')
		case c == ';':
			out = append(out, b.String())
			b.Reset()
		default:
			b.WriteByte(c)
		}
	}
	if s := strings.TrimSpace(b.String()); s != "" {
		out = append(out, s)
	}
	return out
}

// parseInsert 解析一条 INSERT：列名列表 + VALUES 元组；SELECT 形式只收集字符串字面量。
func parseInsert(t *testing.T, file, table, stmt string) []sqlRow {
	t.Helper()
	open := strings.Index(stmt, "(")
	if open < 0 {
		t.Fatalf("%s: cannot find column list: %s", file, stmt)
	}
	closeIdx := matchParen(stmt, open)
	cols := strings.Split(stmt[open+1:closeIdx], ",")
	for i := range cols {
		cols[i] = strings.TrimSpace(cols[i])
	}
	rest := stmt[closeIdx+1:]
	upper := strings.ToUpper(rest)
	vi, si := strings.Index(upper, "VALUES"), strings.Index(upper, "SELECT")
	if vi < 0 || (si >= 0 && si < vi) {
		return []sqlRow{{file: file, table: table, literals: stringLiterals(rest), raw: stmt}}
	}
	rest = rest[vi+len("VALUES"):]
	var rows []sqlRow
	for i := 0; i < len(rest); i++ {
		if rest[i] != '(' {
			if rest[i] == '\'' { // 不应出现：元组之外的字符串
				t.Fatalf("%s: unexpected string literal outside a VALUES tuple", file)
			}
			if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(rest[i:])), "ON CONFLICT") {
				break
			}
			continue
		}
		end := matchParen(rest, i)
		fields := splitTuple(rest[i+1 : end])
		if len(fields) != len(cols) {
			t.Fatalf("%s: tuple has %d values for %d columns: %s", file, len(fields), len(cols), rest[i:end+1])
		}
		values := map[string]string{}
		for j, c := range cols {
			values[c] = fields[j]
		}
		rows = append(rows, sqlRow{file: file, table: table, values: values, raw: rest[i : end+1]})
		i = end
	}
	return rows
}

// matchParen 返回与 s[open] 配对的右括号下标（跳过字符串）。
func matchParen(s string, open int) int {
	depth, inStr := 0, false
	for i := open; i < len(s); i++ {
		c := s[i]
		switch {
		case inStr:
			if c == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
				} else {
					inStr = false
				}
			}
		case c == '\'':
			inStr = true
		case c == '(':
			depth++
		case c == ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// splitTuple 把元组内容按顶层逗号切成值：字符串去引号并还原 ”；其余原文（去空白）。
func splitTuple(s string) []string {
	var out []string
	var b strings.Builder
	inStr, wasStr, depth := false, false, 0
	flush := func() {
		v := b.String()
		if !wasStr {
			v = strings.TrimSpace(v)
		}
		out = append(out, v)
		b.Reset()
		wasStr = false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case inStr:
			if c == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					b.WriteByte('\'')
					i++
					continue
				}
				inStr = false
				continue
			}
			b.WriteByte(c)
		case c == '\'':
			if !wasStr {
				b.Reset() // 丢掉引号前的空白
			}
			inStr, wasStr = true, true
		case c == '(':
			depth++
			b.WriteByte(c)
		case c == ')':
			depth--
			b.WriteByte(c)
		case c == ',' && depth == 0:
			flush()
		default:
			if !wasStr || strings.TrimSpace(string(c)) != "" {
				b.WriteByte(c)
			}
		}
	}
	flush()
	return out
}

// stringLiterals 语句里全部单引号字符串（已还原 ”）。
func stringLiterals(s string) []string {
	var out []string
	for i := 0; i < len(s); i++ {
		if s[i] != '\'' {
			continue
		}
		var b strings.Builder
		for i++; i < len(s); i++ {
			if s[i] == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					b.WriteByte('\'')
					i++
					continue
				}
				break
			}
			b.WriteByte(s[i])
		}
		out = append(out, b.String())
	}
	return out
}

// ---------------------------------------------------------------------------
// 模板解析：收集对 .Payload 的引用路径
// ---------------------------------------------------------------------------

// templateKeys 解析模板文本，返回全部 .Payload 下的引用路径（range / with 进入载荷后的相对引用按绝对路径返回，
// 切片元素用 "[]" 标记）。
func templateKeys(t *testing.T, text string) [][]string {
	t.Helper()
	if !strings.Contains(text, "{{") {
		return nil
	}
	trees, err := parse.Parse("tpl", text, "{{", "}}", map[string]any{})
	if err != nil {
		// 自定义函数名未知：用 SkipFuncCheck 再解析一次。
		tr := parse.New("tpl")
		tr.Mode = parse.SkipFuncCheck
		tree, perr := tr.Parse(text, "{{", "}}", map[string]*parse.Tree{})
		if perr != nil {
			t.Fatalf("template does not parse: %v\n%s", perr, text)
		}
		trees = map[string]*parse.Tree{"tpl": tree}
	}
	w := &refWalker{}
	for _, tree := range trees {
		w.list(tree.Root, dotCtx{})
	}
	return w.paths
}

// dotCtx 当前「点」的位置：inPayload 为 true 时 path 是它在载荷里的路径。
type dotCtx struct {
	inPayload bool
	path      []string
}

type refWalker struct{ paths [][]string }

func (w *refWalker) list(l *parse.ListNode, dot dotCtx) {
	if l == nil {
		return
	}
	for _, n := range l.Nodes {
		w.node(n, dot)
	}
}

func (w *refWalker) node(n parse.Node, dot dotCtx) {
	switch n := n.(type) {
	case *parse.ActionNode:
		w.pipe(n.Pipe, dot)
	case *parse.IfNode:
		w.pipe(n.Pipe, dot)
		w.list(n.List, dot)
		w.list(n.ElseList, dot)
	case *parse.RangeNode:
		inner := w.pipe(n.Pipe, dot)
		next := dotCtx{}
		if inner != nil {
			next = dotCtx{inPayload: true, path: append(append([]string(nil), inner...), "[]")}
		}
		w.list(n.List, next)
		w.list(n.ElseList, dot)
	case *parse.WithNode:
		inner := w.pipe(n.Pipe, dot)
		next := dotCtx{}
		if inner != nil {
			next = dotCtx{inPayload: true, path: inner}
		}
		w.list(n.List, next)
		w.list(n.ElseList, dot)
	case *parse.TemplateNode:
		if n.Pipe != nil {
			w.pipe(n.Pipe, dot)
		}
	case *parse.ListNode:
		w.list(n, dot)
	}
}

// pipe 记录管道里全部载荷引用；返回最后一个命令的值在载荷里的路径（无法判定为 nil）。
func (w *refWalker) pipe(p *parse.PipeNode, dot dotCtx) []string {
	if p == nil {
		return nil
	}
	var last []string
	for _, cmd := range p.Cmds {
		last = w.command(cmd, dot)
	}
	return last
}

func (w *refWalker) command(cmd *parse.CommandNode, dot dotCtx) []string {
	if len(cmd.Args) == 0 {
		return nil
	}
	// index .Payload.x "k" ... → .Payload.x.k
	if id, ok := cmd.Args[0].(*parse.IdentifierNode); ok && id.Ident == "index" && len(cmd.Args) >= 2 {
		base := w.arg(cmd.Args[1], dot)
		if base == nil {
			return nil
		}
		path := append([]string(nil), base...)
		for _, a := range cmd.Args[2:] {
			s, ok := a.(*parse.StringNode)
			if !ok {
				path = append(path, "[]")
				continue
			}
			path = append(path, s.Text)
		}
		w.paths = append(w.paths, path)
		return path
	}
	var first []string
	for i, a := range cmd.Args {
		p := w.arg(a, dot)
		if i == 0 {
			first = p
		}
	}
	if len(cmd.Args) == 1 {
		return first
	}
	return nil
}

// arg 解析一个参数；是载荷引用时记录并返回路径。
func (w *refWalker) arg(a parse.Node, dot dotCtx) []string {
	switch a := a.(type) {
	case *parse.FieldNode:
		return w.field(a.Ident, dot)
	case *parse.VariableNode:
		if a.Ident[0] == "$" && len(a.Ident) > 1 {
			return w.field(a.Ident[1:], dotCtx{})
		}
	case *parse.DotNode:
		if dot.inPayload {
			return dot.path
		}
	case *parse.ChainNode:
		var base []string
		switch inner := a.Node.(type) {
		case *parse.PipeNode:
			base = w.pipe(inner, dot)
		default:
			base = w.arg(inner, dot)
		}
		if base == nil {
			return nil
		}
		path := append(append([]string(nil), base...), a.Field...)
		w.paths = append(w.paths, path)
		return path
	case *parse.PipeNode:
		return w.pipe(a, dot)
	}
	return nil
}

// field 解析字段链；是载荷引用时返回非 nil 路径（裸 .Payload 为空路径，供 index / 下钻继续拼接）。
func (w *refWalker) field(ident []string, dot dotCtx) []string {
	path := []string{}
	switch {
	case dot.inPayload:
		path = append(append(path, dot.path...), ident...)
	case ident[0] == "Payload":
		path = append(path, ident[1:]...)
	default:
		return nil
	}
	if len(path) > 0 {
		w.paths = append(w.paths, path)
	}
	return path
}

// ---------------------------------------------------------------------------
// 按 json tag 在载荷类型上解析路径
// ---------------------------------------------------------------------------

func anyHasPath(candidates []Payload, path []string) bool {
	for _, c := range candidates {
		if hasPath(reflect.TypeOf(c), path) {
			return true
		}
	}
	return false
}

func hasPath(t reflect.Type, path []string) bool {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if len(path) == 0 {
		return true
	}
	switch t.Kind() {
	case reflect.Interface:
		return true
	case reflect.Map:
		return hasPath(t.Elem(), path[1:])
	case reflect.Slice, reflect.Array:
		return hasPath(t.Elem(), path[1:])
	case reflect.Struct:
		f, ok := fieldByJSONName(t, path[0])
		return ok && hasPath(f, path[1:])
	}
	return false
}

// fieldByJSONName 按 json tag 名找字段（递归进匿名嵌入的 struct）。
func fieldByJSONName(t reflect.Type, name string) (reflect.Type, bool) {
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		if f.Anonymous && tag == "" {
			ft := f.Type
			for ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				if got, ok := fieldByJSONName(ft, name); ok {
					return got, true
				}
			}
			continue
		}
		key := strings.Split(tag, ",")[0]
		if key == "" {
			key = f.Name
		}
		if key == name {
			return f.Type, true
		}
	}
	return nil, false
}

func lookupPrefix(prefix string) []Payload {
	var out []Payload
	for _, p := range Catalog() {
		if strings.HasPrefix(p.EventName(), prefix) {
			out = append(out, p)
		}
	}
	if out == nil && prefix == K8sEventPrefix {
		out = append(out, K8sEvent{})
	}
	return out
}

func typeNames(ps []Payload) string {
	seen := map[string]bool{}
	var names []string
	for _, p := range ps {
		n := reflect.TypeOf(p).String()
		if !seen[n] {
			seen[n] = true
			names = append(names, n)
		}
	}
	if len(names) > 6 {
		names = append(names[:6], fmt.Sprintf("… (%d types)", len(names)))
	}
	return strings.Join(names, " / ")
}
