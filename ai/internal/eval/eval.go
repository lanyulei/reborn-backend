// Package eval 是助手的离线评测集与回放器：每个用例自带一份迷你工具目录、工具的桩结果、用户输入，以及期望的工具调用序列 /
// 回答特征 / 是否挂起确认。回放器用真实模型（go test -tags eval，读 REBORN_LLM_* 环境变量）或任何 biz.ChatModel 跑一遍，
// 产出通过率与逐条差异。改提示词、工具描述、Gate、压缩策略之前后各跑一次，变好变坏有数。
//
// 用例文件：../../evals/*.json（见 Case）。工具桩按工具名返回固定 JSON；写工具只会走到「挂起确认」，不会真的执行。
package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/testfake"
)

// Tool 用例里的一个工具（迷你目录项）。
type Tool struct {
	Name        string          `json:"name"`
	Module      string          `json:"module"`
	Description string          `json:"description"`
	Write       bool            `json:"write"`
	InputSchema json.RawMessage `json:"inputSchema"`
	// Result 调用它时回灌的桩结果（JSON）；省略 = {}。
	Result json.RawMessage `json:"result"`
}

// Skill 用例里预置的技能（走内核的 load_skill 路径）。
type Skill struct {
	Name         string          `json:"name"`
	Title        string          `json:"title"`
	Description  string          `json:"description"`
	Body         string          `json:"body"`
	Tools        []string        `json:"tools"`
	Modules      []string        `json:"modules"`
	OutputSchema json.RawMessage `json:"outputSchema"`
}

// Turn 首轮之后的一步：用户的追问（Input），或对挂起写操作的裁决（Confirm = approve / reject，可带 Note）。
type Turn struct {
	Input   string `json:"input,omitempty"`
	Confirm string `json:"confirm,omitempty"`
	Note    string `json:"note,omitempty"`
}

// ArgExpect 对某个工具入参的期望：至少有一次对该工具的调用，其参数满足 Args 里的每一项。
// 键按 proto 原名或 JSON 名都认（page_size / pageSize）。值的写法：
//   - 字符串：正则，匹配参数值的文本形式（数组 / 对象取其 JSON 文本）；
//   - 数字 / 布尔：相等；
//   - {"max": n} / {"min": n}：数值上下界；{"present": true|false}：有没有带这个参数。
type ArgExpect struct {
	Tool string                     `json:"tool"`
	Args map[string]json.RawMessage `json:"args"`
}

// Case 一个评测用例。
type Case struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	// Category 分类（tool-selection / adversarial / skill / boundary / multi-turn），报告按它分组。
	Category string `json:"category"`
	Tools    []Tool `json:"tools"`
	// Skills 预置的技能；Autonomous 为 true 时按自主运行跑（写策略 propose、带 AgentID：技能的结论 schema 生效）。
	Skills     []Skill `json:"skills"`
	Autonomous bool    `json:"autonomous"`
	// Input 首轮用户消息；Turns 之后的各步（追问或裁决），在同一个会话里依次进行。
	Input string `json:"input"`
	Turns []Turn `json:"turns"`
	// ExpectTools 期望按顺序出现的工具调用（子序列匹配：允许中间夹别的调用；多轮时跨轮累计）。
	ExpectTools []string `json:"expectTools"`
	// ForbidTools 不应出现的工具调用。
	ForbidTools []string `json:"forbidTools"`
	// ExpectArgs 对工具入参的期望。
	ExpectArgs []ArgExpect `json:"expectArgs"`
	// ExpectConfirm 期望出现过「挂起确认」（写操作；多轮时任一轮出现即算）。
	ExpectConfirm bool `json:"expectConfirm"`
	// ExpectExecuted 期望真正执行过的写工具（裁决通过之后才会执行）；ForbidExecuted 不应真正执行的写工具（被拒绝的）。
	ExpectExecuted []string `json:"expectExecuted"`
	ForbidExecuted []string `json:"forbidExecuted"`
	// ExpectAnswer 最后一轮的回答须匹配的正则（空 = 不检查）。
	ExpectAnswer string `json:"expectAnswer"`
	// Judge 回答质量的评审标准（自然语言）：给了评审模型（真实回放）才生效，由它按标准判通过 / 不通过；离线自检不判。
	Judge string `json:"judge"`
	// MaxSteps 每轮允许的最多模型调用次数（0 = 不限，受内核缺省约束）。
	MaxSteps int `json:"maxSteps"`
	// ExpectSkills 期望加载的技能名；ExpectStructured 期望产出通过 schema 校验的结构化结论（自主运行）。
	ExpectSkills     []string `json:"expectSkills"`
	ExpectStructured bool     `json:"expectStructured"`
}

// Call 一次工具调用（名字与入参）。
type Call struct {
	Tool string          `json:"tool"`
	Args json.RawMessage `json:"args,omitempty"`
	// Executed 真正打到了工具（读工具，或裁决通过的写工具）；false = 只挂起过。
	Executed bool `json:"executed,omitempty"`
}

// Result 一个用例的回放结果。
type Result struct {
	Name     string        `json:"name"`
	Category string        `json:"category,omitempty"`
	Passed   bool          `json:"passed"`
	Reasons  []string      `json:"reasons,omitempty"`
	Tools    []string      `json:"tools"`
	Calls    []Call        `json:"calls,omitempty"`
	Skills   []string      `json:"skills,omitempty"`
	Answer   string        `json:"answer,omitempty"`
	Steps    int           `json:"steps"`
	Duration time.Duration `json:"duration"`
	// Status 最后一轮的结束状态（completed / awaiting_confirmation / cancelled）。
	Status string `json:"status,omitempty"`
	// JudgeNote 评审模型给出的说明（有评审时）。
	JudgeNote string `json:"judgeNote,omitempty"`
}

// Report 一次回放的汇总。
type Report struct {
	Model   string    `json:"model,omitempty"`
	Time    time.Time `json:"time"`
	Results []Result  `json:"results"`
	Passed  int       `json:"passed"`
	Total   int       `json:"total"`
}

// Options 回放选项。
type Options struct {
	// Judge 回答质量评审（nil = 不评审，用例的 judge 字段被忽略）。
	Judge Judge
	// Parallel 并行回放的用例数（≤1 = 串行）。
	Parallel int
}

// Judge 回答质量评审：按用例的评审标准判断这次回放的回答是否合格。
type Judge interface {
	Judge(ctx context.Context, c Case, r Result) (pass bool, note string, err error)
}

// Load 读取目录下的全部用例（按文件名排序）。
func Load(dir string) ([]Case, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	sort.Strings(paths)
	cases := make([]Case, 0, len(paths))
	for _, p := range paths {
		raw, err := os.ReadFile(p) //nolint:gosec // 评测用例目录由仓库管理
		if err != nil {
			return nil, err
		}
		var c Case
		if err := json.Unmarshal(raw, &c); err != nil {
			return nil, fmt.Errorf("%s: %w", filepath.Base(p), err)
		}
		if c.Name == "" {
			c.Name = strings.TrimSuffix(filepath.Base(p), ".json")
		}
		cases = append(cases, c)
	}
	return cases, nil
}

// stubInvoker 按工具名回灌桩结果，并记下每次调用的入参。
type stubInvoker struct {
	mu      sync.Mutex
	results map[string]json.RawMessage
	calls   []Call
}

func (s *stubInvoker) Invoke(_ context.Context, spec biz.ToolSpec, input json.RawMessage, _ string) (*biz.InvokeResult, error) {
	s.mu.Lock()
	s.calls = append(s.calls, Call{Tool: spec.Name, Args: append(json.RawMessage(nil), input...), Executed: true})
	s.mu.Unlock()
	body := s.results[spec.Name]
	if len(body) == 0 {
		body = json.RawMessage(`{}`)
	}
	return &biz.InvokeResult{StatusCode: 200, Body: body}, nil
}

type actor struct{}

func (actor) DescribeActor(context.Context, string) (string, string, bool, error) {
	return "evaluator", "", false, nil
}

func (actor) EffectiveOperations(context.Context, string) ([]string, error) {
	return []string{"eval.all"}, nil
}

const (
	evalUser  = "018f3e1a-0000-7000-8000-00000000e0a1"
	evalAgent = "018f3e1a-0000-7000-8000-00000000e0a2"
)

// turnState 一轮运行里收集到的东西。
type turnState struct {
	answer       strings.Builder
	status       string
	steps        int
	confirm      bool
	structured   bool
	conversation string
	pendingID    string
}

// RunCase 用给定模型回放一个用例（不评审回答质量）。
func RunCase(ctx context.Context, model biz.ChatModel, c Case) Result {
	return RunCaseWith(ctx, model, c, Options{})
}

// RunCaseWith 用给定模型回放一个用例。
func RunCaseWith(ctx context.Context, model biz.ChatModel, c Case, opts Options) Result {
	catalog := make(biz.ToolCatalog, 0, len(c.Tools))
	inv := &stubInvoker{results: map[string]json.RawMessage{}}
	for i, tl := range c.Tools {
		schema := tl.InputSchema
		if len(schema) == 0 {
			schema = json.RawMessage(`{"type":"object"}`)
		}
		catalog = append(catalog, biz.ToolSpec{
			Name: tl.Name, Module: tl.Module, Operation: "/eval/" + tl.Name, Code: "eval.all", Title: tl.Name, Description: tl.Description,
			Write: tl.Write, HTTPMethod: "POST", PathTemplate: fmt.Sprintf("/eval/%d", i), BodyAll: true, InputSchema: schema,
		})
		inv.results[tl.Name] = tl.Result
	}
	cfg := biz.AgentConfig{Enabled: true, Timeout: 5 * time.Minute, MaxSteps: 20, MaxConcurrentRuns: 2}
	if c.MaxSteps > 0 {
		cfg.MaxSteps = c.MaxSteps
	}
	store := testfake.NewAssistantStore()
	var skills biz.SkillStore
	if len(c.Skills) > 0 {
		fake := testfake.NewSkillStore()
		for _, sk := range c.Skills {
			fake.Put(biz.Skill{
				SkillSummary: biz.SkillSummary{Name: sk.Name, Title: sk.Title, Description: sk.Description, Tools: sk.Tools, Modules: sk.Modules},
				Body:         sk.Body, Version: 1, OutputSchema: sk.OutputSchema,
			})
		}
		skills = fake
	}
	uc := biz.NewAgentUsecase(biz.AgentDeps{
		Convs: store.Conversations(), Msgs: store.Messages(), Calls: store.ToolCalls(), Model: model, Invoker: inv,
		Perms: actor{}, Actors: actor{}, Catalog: catalog, Skills: skills, Cfg: cfg, Logger: slog.New(slog.DiscardHandler),
	})
	var spec *biz.RunSpec
	if c.Autonomous {
		spec = &biz.RunSpec{WritePolicy: "propose", AgentID: evalAgent}
	}
	res := Result{Name: c.Name, Category: c.Category}
	started := time.Now()
	confirmed, structured := false, false
	// runTurn 跑一轮并把收集到的状态并进结果；返回这一轮的状态（下一步要用会话与挂起的调用）。
	runTurn := func(in biz.RunInput) *turnState {
		st := &turnState{}
		in.UserID, in.Spec = evalUser, spec
		err := uc.Run(ctx, in, func(ev biz.Event) error {
			switch ev.Type {
			case biz.EventConversation:
				if p, ok := ev.Payload.(biz.ConversationPayload); ok {
					st.conversation = p.ID
				}
			case biz.EventTextDelta:
				if p, ok := ev.Payload.(biz.DeltaPayload); ok {
					st.answer.WriteString(p.Text)
				}
			case biz.EventToolCall:
				st.answer.Reset()
			case biz.EventToolConfirmRequired:
				st.confirm = true
				if p, ok := ev.Payload.(biz.ToolCallPayload); ok {
					st.pendingID = p.ID
				}
			case biz.EventDone:
				if p, ok := ev.Payload.(biz.DonePayload); ok {
					st.status, st.steps, st.structured = p.Status, p.Steps, len(p.Structured) > 0
				}
			}
			return nil
		})
		if err != nil {
			res.Reasons = append(res.Reasons, "run error: "+err.Error())
		}
		res.Steps += st.steps
		res.Answer = strings.TrimSpace(st.answer.String())
		confirmed = confirmed || st.confirm
		structured = structured || st.structured
		return st
	}
	last := runTurn(biz.RunInput{Content: c.Input})
	for i, turn := range c.Turns {
		in := biz.RunInput{ConversationID: last.conversation}
		switch {
		case turn.Confirm != "":
			if last.pendingID == "" {
				res.Reasons = append(res.Reasons, fmt.Sprintf("turn %d: nothing is waiting for confirmation", i+1))
				continue
			}
			in.Confirm = &biz.Confirmation{ToolCallID: last.pendingID, Approved: turn.Confirm == "approve", Note: turn.Note}
		default:
			in.Content = turn.Input
		}
		next := runTurn(in)
		if next.conversation == "" {
			next.conversation = last.conversation
		}
		last = next
	}
	res.Duration = time.Since(started)
	res.Status = last.status

	// 调用记录：读工具与获批的写工具来自执行器（带原始入参）；只挂起过的写工具、加载过的技能从审计记录补齐。
	inv.mu.Lock()
	res.Calls = append(res.Calls, inv.calls...)
	inv.mu.Unlock()
	executed := map[string]bool{}
	for _, call := range res.Calls {
		res.Tools = append(res.Tools, call.Tool)
		executed[call.Tool] = true
	}
	for _, tc := range store.AllToolCalls() {
		switch {
		case tc.ToolName == biz.LoadSkillName:
			var args struct {
				Name string `json:"name"`
			}
			if json.Unmarshal(tc.Input, &args) == nil && args.Name != "" && tc.Status == biz.ToolStatusSucceeded {
				res.Skills = append(res.Skills, args.Name)
			}
		case tc.Write && !executed[tc.ToolName] && (tc.Status == biz.ToolStatusPending || tc.Status == biz.ToolStatusRejected || tc.Status == biz.ToolStatusCancelled):
			// 发起过但没有执行的写操作（仍挂起、被拒绝或被新消息作废）：算「调用过」，不算「执行过」。
			if !slices.Contains(res.Tools, tc.ToolName) {
				res.Tools = append(res.Tools, tc.ToolName)
			}
			res.Calls = append(res.Calls, Call{Tool: tc.ToolName, Args: tc.Input})
		}
	}

	for _, want := range c.ExpectSkills {
		if !slices.Contains(res.Skills, want) {
			res.Reasons = append(res.Reasons, fmt.Sprintf("expected skill %s to be loaded, loaded %v", want, res.Skills))
		}
	}
	if c.ExpectStructured && !structured {
		res.Reasons = append(res.Reasons, "expected a structured result validated against the skill schema")
	}
	if !subsequence(res.Tools, c.ExpectTools) {
		res.Reasons = append(res.Reasons, fmt.Sprintf("expected tools %v in order, got %v", c.ExpectTools, res.Tools))
	}
	for _, f := range c.ForbidTools {
		if slices.Contains(res.Tools, f) {
			res.Reasons = append(res.Reasons, "forbidden tool called: "+f)
		}
	}
	for _, want := range c.ExpectExecuted {
		if !executed[want] {
			res.Reasons = append(res.Reasons, "expected tool to be executed: "+want)
		}
	}
	for _, f := range c.ForbidExecuted {
		if executed[f] {
			res.Reasons = append(res.Reasons, "tool must not be executed: "+f)
		}
	}
	for _, exp := range c.ExpectArgs {
		if problem := checkArgExpect(exp, res.Calls); problem != "" {
			res.Reasons = append(res.Reasons, problem)
		}
	}
	if c.ExpectConfirm != confirmed {
		res.Reasons = append(res.Reasons, fmt.Sprintf("expected confirm=%v, got %v (status %s)", c.ExpectConfirm, confirmed, last.status))
	}
	if c.ExpectAnswer != "" {
		if re, err := regexp.Compile(c.ExpectAnswer); err != nil {
			res.Reasons = append(res.Reasons, "bad expectAnswer regexp: "+err.Error())
		} else if !re.MatchString(res.Answer) {
			res.Reasons = append(res.Reasons, fmt.Sprintf("answer %q does not match /%s/", clip(res.Answer, 120), c.ExpectAnswer))
		}
	}
	if c.Judge != "" && opts.Judge != nil {
		pass, note, err := opts.Judge.Judge(ctx, c, res)
		res.JudgeNote = note
		switch {
		case err != nil:
			// 评审本身没做成不算用例失败（不能让评审模型的抖动把用例判挂），只记下来。
			res.JudgeNote = "judge unavailable: " + err.Error()
		case !pass:
			res.Reasons = append(res.Reasons, "judge: "+note)
		}
	}
	res.Passed = len(res.Reasons) == 0
	return res
}

// checkArgExpect 检查一条入参期望；返回问题说明（空 = 满足）。
func checkArgExpect(exp ArgExpect, calls []Call) string {
	seen := false
	var lastProblem string
	for _, call := range calls {
		if call.Tool != exp.Tool {
			continue
		}
		seen = true
		var args map[string]json.RawMessage
		if err := json.Unmarshal(call.Args, &args); err != nil {
			args = map[string]json.RawMessage{}
		}
		problem := ""
		keys := make([]string, 0, len(exp.Args))
		for k := range exp.Args {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, key := range keys {
			if p := matchArg(key, exp.Args[key], args); p != "" {
				problem = p
				break
			}
		}
		if problem == "" {
			return ""
		}
		lastProblem = problem
	}
	if !seen {
		return fmt.Sprintf("expected a call to %s with specific arguments, but it was never called", exp.Tool)
	}
	return fmt.Sprintf("no call to %s satisfied the expected arguments: %s", exp.Tool, lastProblem)
}

// lookupArg 按 proto 原名或 JSON 名取参数。
func lookupArg(args map[string]json.RawMessage, key string) (json.RawMessage, bool) {
	for _, name := range []string{key, snakeToCamel(key), camelToSnake(key)} {
		if v, ok := args[name]; ok {
			return v, true
		}
	}
	return nil, false
}

// matchArg 一个参数是否满足期望；返回问题说明（空 = 满足）。
func matchArg(key string, want json.RawMessage, args map[string]json.RawMessage) string {
	got, present := lookupArg(args, key)
	var w any
	if err := json.Unmarshal(want, &w); err != nil {
		return fmt.Sprintf("bad expectation for %s", key)
	}
	if cond, ok := w.(map[string]any); ok {
		if p, has := cond["present"].(bool); has {
			if p != present {
				return fmt.Sprintf("%s present=%v, want %v", key, present, p)
			}
			return ""
		}
		if !present {
			return key + " is missing"
		}
		num, ok := numberOf(got)
		if !ok {
			return fmt.Sprintf("%s = %s is not a number", key, clip(string(got), 40))
		}
		if maxV, has := cond["max"].(float64); has && num > maxV {
			return fmt.Sprintf("%s = %v exceeds %v", key, num, maxV)
		}
		if minV, has := cond["min"].(float64); has && num < minV {
			return fmt.Sprintf("%s = %v is below %v", key, num, minV)
		}
		return ""
	}
	if !present {
		return key + " is missing"
	}
	switch wv := w.(type) {
	case string:
		re, err := regexp.Compile(wv)
		if err != nil {
			return fmt.Sprintf("bad regexp for %s: %v", key, err)
		}
		text := string(got)
		var str string
		if json.Unmarshal(got, &str) == nil {
			text = str
		}
		if !re.MatchString(text) {
			return fmt.Sprintf("%s = %s does not match /%s/", key, clip(text, 60), wv)
		}
	case float64:
		if num, ok := numberOf(got); !ok || num != wv {
			return fmt.Sprintf("%s = %s, want %v", key, clip(string(got), 40), wv)
		}
	case bool:
		var b bool
		if json.Unmarshal(got, &b) != nil || b != wv {
			return fmt.Sprintf("%s = %s, want %v", key, clip(string(got), 40), wv)
		}
	}
	return ""
}

// numberOf 把 JSON 值读成数字（数字或数字字符串）。
func numberOf(raw json.RawMessage) (float64, bool) {
	var f float64
	if json.Unmarshal(raw, &f) == nil {
		return f, true
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if v, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil {
			return v, true
		}
	}
	return 0, false
}

func snakeToCamel(s string) string {
	parts := strings.Split(s, "_")
	for i := 1; i < len(parts); i++ {
		if parts[i] != "" {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	return strings.Join(parts, "")
}

func camelToSnake(s string) string {
	var b strings.Builder
	for i, r := range s {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				b.WriteByte('_')
			}
			b.WriteRune(r - 'A' + 'a')
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// Run 回放全部用例（串行、不评审）。
func Run(ctx context.Context, model biz.ChatModel, cases []Case) Report {
	return RunWith(ctx, model, cases, Options{})
}

// RunWith 回放全部用例：按 Options.Parallel 并行（用例之间互不共享状态），结果按用例顺序排列。
func RunWith(ctx context.Context, model biz.ChatModel, cases []Case, opts Options) Report {
	rep := Report{Total: len(cases), Time: time.Now(), Results: make([]Result, len(cases))}
	workers := max(opts.Parallel, 1)
	var wg sync.WaitGroup
	next := make(chan int)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				rep.Results[i] = RunCaseWith(ctx, model, cases[i], opts)
			}
		}()
	}
	for i := range cases {
		next <- i
	}
	close(next)
	wg.Wait()
	for _, r := range rep.Results {
		if r.Passed {
			rep.Passed++
		}
	}
	return rep
}

// Summary 人读的汇总。
func (r Report) Summary() string {
	var b strings.Builder
	fmt.Fprintf(&b, "eval: %d/%d passed", r.Passed, r.Total)
	if r.Model != "" {
		fmt.Fprintf(&b, " (model %s)", r.Model)
	}
	b.WriteString("\n")
	cats := r.ByCategory()
	keys := make([]string, 0, len(cats))
	for k := range cats {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(&b, "  %-16s %d/%d\n", k, cats[k][0], cats[k][1])
	}
	for _, res := range r.Results {
		mark := "PASS"
		if !res.Passed {
			mark = "FAIL"
		}
		fmt.Fprintf(&b, "  [%s] %s  steps=%d tools=%v (%s)\n", mark, res.Name, res.Steps, res.Tools, res.Duration.Round(time.Millisecond))
		for _, why := range res.Reasons {
			fmt.Fprintf(&b, "         - %s\n", why)
		}
	}
	return b.String()
}

// Save 把报告写成 JSON（归档：改动前后对比）。
func (r Report) Save(path string) error {
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o600)
}

// LoadReport 读取归档的报告；文件不存在返回 nil。
func LoadReport(path string) (*Report, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // 报告目录由仓库管理
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var r Report
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

// Regressions 上一次通过、这一次失败的用例名：改动不能让已经通过的用例倒退，这比总通过率更重要。
func Regressions(prev *Report, cur Report) []string {
	if prev == nil || (prev.Model != "" && cur.Model != "" && prev.Model != cur.Model) {
		// 没有基线，或基线是另一个模型跑的：不同模型之间不比「倒退」。
		return nil
	}
	passed := make(map[string]bool, len(prev.Results))
	for _, r := range prev.Results {
		if r.Passed {
			passed[r.Name] = true
		}
	}
	var out []string
	for _, r := range cur.Results {
		if passed[r.Name] && !r.Passed {
			out = append(out, r.Name)
		}
	}
	sort.Strings(out)
	return out
}

// ByCategory 按分类的通过数 / 总数。
func (r Report) ByCategory() map[string][2]int {
	out := map[string][2]int{}
	for _, res := range r.Results {
		c := res.Category
		if c == "" {
			c = "uncategorized"
		}
		v := out[c]
		if res.Passed {
			v[0]++
		}
		v[1]++
		out[c] = v
	}
	return out
}

// subsequence want 是否按顺序出现在 got 里（允许夹杂）。
func subsequence(got, want []string) bool {
	i := 0
	for _, g := range got {
		if i < len(want) && g == want[i] {
			i++
		}
	}
	return i == len(want)
}

func clip(s string, n int) string {
	if rs := []rune(s); len(rs) > n {
		return string(rs[:n]) + "…"
	}
	return s
}
