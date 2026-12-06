package biz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"gopkg.in/yaml.v3"
)

// ---------------------------------------------------------------------------
// 矩阵作业：jobs.<name>.strategy.matrix 在编译期展开成多条普通作业，引擎 / 节点不感知矩阵。
//
//	strategy:
//	  matrix:
//	    go: ["1.22", "1.23"]          # 维度：标量列表（按书写顺序做笛卡尔积）
//	    os: [alpine, debian]
//	    exclude: [{go: "1.22", os: debian}]                       # 去掉匹配的组合（可只写部分维度）
//	    include: [{go: "1.23", os: alpine, experimental: "true"}] # 命中已有组合则补充额外键，否则追加为新组合
//	  fail_fast: true     # 缺省 true：有组合失败时，尚未开始的其余组合置为跳过（执行中的不打断）
//	  max_parallel: 2     # 缺省 0 = 不限；以组合之间的 needs 串成 N 条泳道实现
//
// 展开顺序：笛卡尔积 → exclude → include（与 GitHub Actions 同口径）。展开出的作业名为「<原名> (<值1>, <值2>)」，
// 作业里的 ${{ matrix.<键> }} 就地替换，另以 MATRIX_<大写键> 注入环境变量；别的作业 needs 原名即依赖全部组合。
// ---------------------------------------------------------------------------

// matrixMaxKeyLen 矩阵键名的长度上限（键进环境变量名 MATRIX_<KEY>）。
const matrixMaxKeyLen = 32

var (
	matrixKeyPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	// matrixRefPattern ${{ matrix.<键> }}；键名放宽匹配，写错的键报「未定义」而不是原样漏到运行期。
	matrixRefPattern = regexp.MustCompile(`\$\{\{\s*matrix\.([^\s}]*)\s*\}\}`)
)

// yamlStrategy 作业的 strategy 段。
type yamlStrategy struct {
	Matrix      yaml.Node `yaml:"matrix"`
	FailFast    *bool     `yaml:"fail_fast"`
	MaxParallel int       `yaml:"max_parallel"`
}

// matrixPlan 一个矩阵作业的展开计划。
type matrixPlan struct {
	line int
	// ifExpr 作业原始的 if（含矩阵引用，展开后逐条替换并校验）。
	ifExpr string
	// keys 全部键：维度在前（书写顺序），include 引入的额外键随后（首次出现顺序）。
	keys        []string
	combos      []map[string]string
	failFast    bool
	maxParallel int
}

// matrixExpander 收集各作业的矩阵定义，待全部作业编译完（含阶段推导的 needs）后一次展开。
type matrixExpander struct {
	plans map[string]*matrixPlan
}

// detach 解析作业的 strategy；是矩阵作业则记下展开计划，并把 if 摘出来（含矩阵引用的表达式要等替换后才能校验）。
func (m *matrixExpander) detach(name string, y *yamlJob) error {
	node := &y.Strategy
	if node.Kind == 0 {
		return nil
	}
	name = strings.TrimSpace(name)
	var st yamlStrategy
	if node.Kind != yaml.MappingNode {
		return cerr(node.Line, "job %q: strategy must be a mapping with matrix", name)
	}
	if err := node.Decode(&st); err != nil {
		return cerr(node.Line, "job %q: strategy: %s", name, strings.TrimPrefix(err.Error(), "yaml: "))
	}
	if st.Matrix.Kind == 0 {
		return cerr(node.Line, "job %q: strategy.matrix is required", name)
	}
	plan, err := parseMatrix(name, &st.Matrix)
	if err != nil {
		return err
	}
	if st.MaxParallel < 0 {
		return cerr(node.Line, "job %q: strategy.max_parallel must not be negative", name)
	}
	plan.line, plan.failFast, plan.maxParallel = node.Line, st.FailFast == nil || *st.FailFast, st.MaxParallel
	plan.ifExpr, y.If = strings.TrimSpace(y.If), ""
	if m.plans == nil {
		m.plans = map[string]*matrixPlan{}
	}
	m.plans[name] = plan
	return nil
}

// matrixScalar 取一个标量取值（字符串 / 数字 / 布尔按原文转成字符串）。
func matrixScalar(job string, n *yaml.Node) (string, error) {
	if n.Kind != yaml.ScalarNode || n.Tag == "!!null" {
		return "", cerr(n.Line, "job %q: matrix values must be scalars (string, number or boolean)", job)
	}
	v := n.Value
	switch {
	case v == "" || strings.TrimSpace(v) != v:
		return "", cerr(n.Line, "job %q: matrix values must not be empty or padded with spaces", job)
	case len(v) > cc.MaxMatrixValueLen:
		return "", cerr(n.Line, "job %q: matrix value %q exceeds %d bytes", job, v, cc.MaxMatrixValueLen)
	case !utf8.ValidString(v) || strings.IndexFunc(v, func(r rune) bool { return !unicode.IsPrint(r) }) >= 0:
		return "", cerr(n.Line, "job %q: matrix value %q contains non-printable characters", job, v)
	}
	return v, nil
}

// matrixKey 校验一个键名。
func matrixKey(job string, n *yaml.Node) (string, error) {
	if !matrixKeyPattern.MatchString(n.Value) || len(n.Value) > matrixMaxKeyLen {
		return "", cerr(n.Line, "job %q: matrix key %q is invalid (letters, digits and _, not starting with a digit, at most %d characters)", job, n.Value, matrixMaxKeyLen)
	}
	return n.Value, nil
}

// matrixEntry 一条 include / exclude 项：键按书写顺序。
type matrixEntry struct {
	line   int
	keys   []string
	values map[string]string
}

// parseMatrixEntries 解析 include / exclude 列表（每项是 键 → 标量 的映射）。
func parseMatrixEntries(job, what string, n *yaml.Node) ([]matrixEntry, error) {
	if n.Kind != yaml.SequenceNode {
		return nil, cerr(n.Line, "job %q: matrix.%s must be a list of mappings", job, what)
	}
	out := make([]matrixEntry, 0, len(n.Content))
	for _, item := range n.Content {
		if item.Kind != yaml.MappingNode || len(item.Content) == 0 {
			return nil, cerr(item.Line, "job %q: each matrix.%s entry must be a non-empty mapping", job, what)
		}
		e := matrixEntry{line: item.Line, values: map[string]string{}}
		for i := 0; i+1 < len(item.Content); i += 2 {
			k, err := matrixKey(job, item.Content[i])
			if err != nil {
				return nil, err
			}
			v, err := matrixScalar(job, item.Content[i+1])
			if err != nil {
				return nil, err
			}
			if _, dup := e.values[k]; dup {
				return nil, cerr(item.Content[i].Line, "job %q: matrix.%s lists key %q twice", job, what, k)
			}
			e.keys, e.values[k] = append(e.keys, k), v
		}
		out = append(out, e)
	}
	return out, nil
}

// parseMatrix 解析 matrix 段并展开成组合：笛卡尔积（维度按书写顺序，末维变化最快）→ exclude → include。
func parseMatrix(job string, n *yaml.Node) (*matrixPlan, error) {
	if n.Kind != yaml.MappingNode {
		return nil, cerr(n.Line, "job %q: strategy.matrix must be a mapping of <key>: [values]", job)
	}
	var (
		dims             []string
		values           = map[string][]string{}
		include, exclude []matrixEntry
	)
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i], n.Content[i+1]
		var err error
		switch k.Value {
		case "include":
			if include, err = parseMatrixEntries(job, "include", v); err != nil {
				return nil, err
			}
			continue
		case "exclude":
			if exclude, err = parseMatrixEntries(job, "exclude", v); err != nil {
				return nil, err
			}
			continue
		}
		key, err := matrixKey(job, k)
		if err != nil {
			return nil, err
		}
		if _, dup := values[key]; dup {
			return nil, cerr(k.Line, "job %q: matrix key %q is defined twice", job, key)
		}
		items := []*yaml.Node{v}
		if v.Kind == yaml.SequenceNode {
			items = v.Content
		}
		if len(items) == 0 {
			return nil, cerr(v.Line, "job %q: matrix key %q has no values", job, key)
		}
		vals := make([]string, 0, len(items))
		for _, it := range items {
			s, err := matrixScalar(job, it)
			if err != nil {
				return nil, err
			}
			if containsStr(vals, s) {
				return nil, cerr(it.Line, "job %q: matrix key %q lists value %q twice", job, key, s)
			}
			vals = append(vals, s)
		}
		dims, values[key] = append(dims, key), vals
		if len(dims) > cc.MaxMatrixDims {
			return nil, cerr(k.Line, "job %q: a matrix has at most %d dimensions", job, cc.MaxMatrixDims)
		}
	}
	plan := &matrixPlan{keys: append([]string(nil), dims...)}
	// 笛卡尔积：边乘边判上限，免得 5 维 × 大列表先把内存撑起来。
	if len(dims) > 0 {
		plan.combos = []map[string]string{{}}
	}
	for _, d := range dims {
		if len(plan.combos)*len(values[d]) > cc.MaxMatrixCombos {
			return nil, cerr(n.Line, "job %q: the matrix expands to more than %d combinations", job, cc.MaxMatrixCombos)
		}
		next := make([]map[string]string, 0, len(plan.combos)*len(values[d]))
		for _, c := range plan.combos {
			for _, v := range values[d] {
				nc := make(map[string]string, len(dims))
				for k, cv := range c {
					nc[k] = cv
				}
				nc[d] = v
				next = append(next, nc)
			}
		}
		plan.combos = next
	}
	for _, e := range exclude {
		for _, k := range e.keys {
			if !containsStr(dims, k) {
				return nil, cerr(e.line, "job %q: matrix.exclude key %q is not a matrix dimension", job, k)
			}
		}
		kept := plan.combos[:0]
		for _, c := range plan.combos {
			if !matrixMatches(c, e.values, e.keys) {
				kept = append(kept, c)
			}
		}
		plan.combos = kept
	}
	// include：与某个原始组合在全部重叠的维度上取值一致 → 把额外键并进去；一个都没命中 → 追加为新组合。
	// 只与原始组合比对（先前 include 追加出来的不参与），与 GitHub Actions 一致。
	original := len(plan.combos)
	for _, e := range include {
		var overlap []string
		for _, k := range e.keys {
			if containsStr(dims, k) {
				overlap = append(overlap, k)
			} else if !containsStr(plan.keys, k) {
				plan.keys = append(plan.keys, k)
			}
		}
		if len(plan.keys) > 2*cc.MaxMatrixDims {
			return nil, cerr(e.line, "job %q: matrix.include adds too many extra keys (at most %d keys in total)", job, 2*cc.MaxMatrixDims)
		}
		matched := false
		for _, c := range plan.combos[:original] {
			if matrixMatches(c, e.values, overlap) {
				matched = true
				for k, v := range e.values {
					c[k] = v
				}
			}
		}
		if !matched {
			nc := make(map[string]string, len(e.values))
			for k, v := range e.values {
				nc[k] = v
			}
			plan.combos = append(plan.combos, nc)
		}
	}
	switch {
	case len(plan.combos) == 0:
		return nil, cerr(n.Line, "job %q: the matrix has no combinations left", job)
	case len(plan.combos) > cc.MaxMatrixCombos:
		return nil, cerr(n.Line, "job %q: the matrix expands to more than %d combinations", job, cc.MaxMatrixCombos)
	}
	return plan, nil
}

// matrixMatches 组合在给定的键上是否与 want 取值一致（keys 为空 = 一致）。
func matrixMatches(combo, want map[string]string, keys []string) bool {
	for _, k := range keys {
		if combo[k] != want[k] {
			return false
		}
	}
	return true
}

// matrixJobName 展开出的作业名「<原名> (<值…>)」；超过作业名上限时截断取值并附取值哈希的短后缀以保持唯一。
// 原名长到连后缀都放不下时返回假。
func matrixJobName(base string, values []string) (string, bool) {
	joined := strings.Join(values, ", ")
	if full := base + " (" + joined + ")"; len(full) <= cc.MaxJobNameLen {
		return full, true
	}
	sum := sha256.Sum256([]byte(strings.Join(values, "\x00")))
	tag := "~" + hex.EncodeToString(sum[:3])
	room := cc.MaxJobNameLen - len(base) - len(" ()") - len(tag)
	if room < 1 {
		return "", false
	}
	cut := room
	for cut > 0 && !utf8.RuneStart(joined[cut]) {
		cut--
	}
	return base + " (" + strings.TrimRight(joined[:cut], ", ") + tag + ")", true
}

// expand 把矩阵作业替换为展开出的作业（保持定义顺序），并改写 needs：指向矩阵作业原名的依赖改为依赖其全部组合。
func (m *matrixExpander) expand(jobs []cc.JobSpec) ([]cc.JobSpec, error) {
	for i := range jobs {
		if m.plans[jobs[i].Name] == nil {
			if err := requireNoMatrixRef(&jobs[i]); err != nil {
				return nil, err
			}
		}
	}
	if len(m.plans) == 0 {
		return jobs, nil
	}
	total := len(jobs)
	for _, p := range m.plans {
		total += len(p.combos) - 1
	}
	if total > cc.MaxJobs {
		return nil, cerr(0, "matrices expand the pipeline to %d jobs; at most %d jobs are allowed", total, cc.MaxJobs)
	}
	expanded := make(map[string][]string, len(m.plans))
	out := make([]cc.JobSpec, 0, total)
	// chains 泳道串接要补的依赖（展开后的作业名 → 前一条组合的作业名），等 needs 改写完再加。
	chains := map[string]string{}
	for i := range jobs {
		tpl := &jobs[i]
		plan := m.plans[tpl.Name]
		if plan == nil {
			out = append(out, *tpl)
			continue
		}
		raw, err := json.Marshal(tpl)
		if err != nil {
			return nil, err
		}
		runOn, err := plan.chainRunOn(tpl)
		if err != nil {
			return nil, err
		}
		names := make([]string, 0, len(plan.combos))
		for _, combo := range plan.combos {
			var j cc.JobSpec
			if err := json.Unmarshal(raw, &j); err != nil {
				return nil, err
			}
			vals := make([]string, 0, len(plan.keys))
			for _, k := range plan.keys {
				if v, ok := combo[k]; ok {
					vals = append(vals, v)
				}
			}
			name, ok := matrixJobName(tpl.Name, vals)
			if !ok {
				return nil, cerr(plan.line, "job %q: the name is too long for a matrix job (expanded names must fit in %d bytes)", tpl.Name, cc.MaxJobNameLen)
			}
			if containsStr(names, name) {
				return nil, cerr(plan.line, "job %q: two matrix combinations produce the same job name %q; give them distinguishing values", tpl.Name, name)
			}
			j.Name, j.MatrixOf, j.Matrix, j.MatrixFailFast = name, tpl.Name, combo, plan.failFast && len(plan.combos) > 1
			if err := plan.substitute(&j); err != nil {
				return nil, err
			}
			if runOn != "" {
				j.RunOn = runOn
				if n := len(names); n >= plan.maxParallel {
					chains[name] = names[n-plan.maxParallel]
				}
			}
			names = append(names, name)
			out = append(out, j)
		}
		expanded[tpl.Name] = names
	}
	for i := range out {
		j := &out[i]
		var needs []string
		for _, n := range j.Needs {
			if names, ok := expanded[n]; ok {
				needs = append(needs, names...)
			} else {
				needs = append(needs, n)
			}
		}
		if prev, ok := chains[j.Name]; ok {
			needs = append(needs, prev)
		}
		j.Needs = needs
	}
	return out, nil
}

// chainRunOn max_parallel 的实现：把组合排成 max_parallel 条泳道，第 i 条依赖第 i-max_parallel 条。返回串接后各组合的
// run_on；不需要串接（未设置或不小于组合数）返回空。run_on 是作业级的（不分前置），所以只有下列形态能准确表达：
//
//   - 作业自己没有前置：run_on 取 always（前一条组合无论成败都接着跑；fail_fast 另由结算跳过）。
//   - if 含 always()：本来就对全部前置取 always。
//   - 有前置、fail_fast 开启、if 不依赖矩阵取值：run_on 保持 success——前一条失败时后续被跳过，正是 fail_fast 的语义。
//
// 其余（failure()、有前置又关闭 fail_fast、有前置且 if 随组合变化）无法既限流又不改变原有依赖语义，编译期拒绝。
func (p *matrixPlan) chainRunOn(tpl *cc.JobSpec) (string, error) {
	if p.maxParallel <= 0 || p.maxParallel >= len(p.combos) {
		return "", nil
	}
	switch runOn := cc.RunOnOf(p.ifExpr); {
	case runOn == cc.RunOnFailure:
		return "", cerr(p.line, "job %q: strategy.max_parallel cannot be combined with failure() in if", tpl.Name)
	case runOn == cc.RunOnAlways || len(tpl.Needs) == 0:
		return cc.RunOnAlways, nil
	case p.failFast && !strings.Contains(p.ifExpr, "matrix."):
		return cc.RunOnSuccess, nil
	}
	return "", cerr(p.line, "job %q: strategy.max_parallel on a job that has needs (or a previous stage) requires fail_fast: true and an if that does not reference matrix.*", tpl.Name)
}

// substitute 把作业里的 ${{ matrix.<键> }} 换成本条组合的取值，注入 MATRIX_<KEY> 环境变量，并还原、校验 if。
func (p *matrixPlan) substitute(j *cc.JobSpec) error {
	var firstErr error
	lookup := func(key string) string {
		v, ok := j.Matrix[key]
		if !ok && !containsStr(p.keys, key) && firstErr == nil {
			firstErr = cerr(p.line, "job %q: ${{ matrix.%s }} refers to an undefined matrix key (defined: %s)", j.MatrixOf, key, strings.Join(p.keys, ", "))
		}
		return v // 键存在于矩阵但本条组合没有（include 的额外键）→ 空串
	}
	sub := func(s string) string {
		if !strings.Contains(s, "${{") {
			return s
		}
		return matrixRefPattern.ReplaceAllStringFunc(s, func(ref string) string {
			return lookup(matrixRefPattern.FindStringSubmatch(ref)[1])
		})
	}
	mapMatrixText(j, sub)
	j.If = matrixIf(p.ifExpr, lookup)
	if firstErr != nil {
		return firstErr
	}
	if j.If != "" {
		if cc.ReferencesNeeds(j.If) {
			return cerr(p.line, "job %q: referencing needs.* in if is not supported yet", j.MatrixOf)
		}
		if err := cc.CheckExpr(j.If); err != nil {
			return cerr(p.line, "job %q: if: %s", j.MatrixOf, strings.TrimPrefix(err.Error(), cc.ErrExprInvalid.Error()+": "))
		}
	}
	// 平台作业没有环境变量；runner 作业里用户显式写的同名变量优先。
	if j.Uses == "" {
		if j.Env == nil {
			j.Env = make(map[string]string, len(j.Matrix))
		}
		for k, v := range j.Matrix {
			name := "MATRIX_" + strings.ToUpper(k)
			if _, set := j.Env[name]; !set {
				j.Env[name] = v
			}
		}
	}
	return nil
}

// mapMatrixText 对作业里允许引用矩阵取值的文本逐个应用 fn（if 另行处理，见 matrixIf）。
func mapMatrixText(j *cc.JobSpec, fn func(string) string) {
	mapValues := func(m map[string]string) {
		for k, v := range m {
			m[k] = fn(v)
		}
	}
	j.Image, j.RunsOn.Zone = fn(j.Image), fn(j.RunsOn.Zone)
	for i := range j.RunsOn.Labels {
		j.RunsOn.Labels[i] = fn(j.RunsOn.Labels[i])
	}
	mapValues(j.Env)
	mapValues(j.With)
	for i := range j.Services {
		j.Services[i].Image = fn(j.Services[i].Image)
		mapValues(j.Services[i].Env)
	}
	for i := range j.Steps {
		st := &j.Steps[i]
		st.Name, st.Run, st.Image = fn(st.Name), fn(st.Run), fn(st.Image)
		mapValues(st.With)
		mapValues(st.Env)
	}
}

// requireNoMatrixRef 普通作业里写了 ${{ matrix.<键> }} 即报错：它不会被替换，留到运行期只会变成残缺的文本。
func requireNoMatrixRef(j *cc.JobSpec) error {
	found := ""
	scan := func(s string) string {
		if found == "" && strings.Contains(s, "${{") {
			found = matrixRefPattern.FindString(s)
		}
		return s
	}
	mapMatrixText(j, scan)
	scan(j.If)
	if found != "" {
		return cerr(0, "job %q: %s is used but the job has no strategy.matrix", j.Name, found)
	}
	return nil
}

// matrixIf 把 if 表达式里的矩阵引用换成字符串字面量：引号外的 matrix.<键> 与 ${{ matrix.<键> }} 换成带引号的取值，
// 引号内的 ${{ matrix.<键> }} 换成转义后的取值。矩阵取值在表达式里一律是字符串。
func matrixIf(expr string, lookup func(string) string) string {
	if !strings.Contains(expr, "matrix.") {
		return expr
	}
	escape := func(v string) string {
		return strings.NewReplacer(`\`, `\\`, `'`, `\'`, `"`, `\"`).Replace(v)
	}
	identByte := func(c byte, first bool) bool {
		letter := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		return letter || (!first && (c == '.' || c == '-' || (c >= '0' && c <= '9')))
	}
	var b strings.Builder
	var quote byte
	for i := 0; i < len(expr); {
		c := expr[i]
		if loc := matrixRefAt(expr[i:]); loc != nil {
			v := escape(lookup(expr[i+loc[2] : i+loc[3]]))
			if quote == 0 {
				v = "'" + v + "'"
			}
			b.WriteString(v)
			i += loc[1]
			continue
		}
		switch {
		case quote != 0:
			if c == '\\' && i+1 < len(expr) {
				b.WriteByte(c)
				i++
				c = expr[i]
			} else if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"':
			quote = c
		case identByte(c, true):
			end := i + 1
			for end < len(expr) && identByte(expr[end], false) {
				end++
			}
			if key, ok := strings.CutPrefix(expr[i:end], "matrix."); ok {
				b.WriteString("'" + escape(lookup(key)) + "'")
			} else {
				b.WriteString(expr[i:end])
			}
			i = end
			continue
		}
		b.WriteByte(c)
		i++
	}
	return b.String()
}

// matrixRefAt s 以 ${{ matrix.<键> }} 开头时返回其子匹配位置，否则 nil。
func matrixRefAt(s string) []int {
	if !strings.HasPrefix(s, "${{") {
		return nil
	}
	if loc := matrixRefPattern.FindStringSubmatchIndex(s); loc != nil && loc[0] == 0 {
		return loc
	}
	return nil
}

// requireMatrix 功能开关：矩阵作业关闭时拒绝为含矩阵作业的规格建运行（编译 / 校验是纯函数，照常展开供编辑器预览）。
func requireMatrix(ctx context.Context, settings SettingRepo, spec *cc.Spec) error {
	for i := range spec.Jobs {
		if spec.Jobs[i].MatrixOf == "" {
			continue
		}
		s, err := settings.Get(ctx)
		if err != nil {
			return err
		}
		if !s.FeatureEnabled(cc.FeatureMatrix) {
			return detail(ErrFeatureDisabled, "job %q uses strategy.matrix, which is disabled by the platform", spec.Jobs[i].MatrixOf)
		}
		return nil
	}
	return nil
}

// matrixSiblings 与第 i 个作业同属一个矩阵的全部作业下标（含自己）；不是矩阵作业时只有自己。
func matrixSiblings(spec *cc.Spec, i int) []int {
	of := spec.Jobs[i].MatrixOf
	if of == "" {
		return []int{i}
	}
	var out []int
	for k := range spec.Jobs {
		if spec.Jobs[k].MatrixOf == of {
			out = append(out, k)
		}
	}
	return out
}
