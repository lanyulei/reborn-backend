package eval_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/eval"
	"github.com/lanyulei/reborn/backend/ai/internal/testfake"
)

func casesDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.Abs(filepath.Join("..", "..", "evals"))
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// 用例文件本身合法：能加载、字段齐全、期望的工具都在该用例的目录里。
func TestEval_CasesAreWellFormed(t *testing.T) {
	t.Parallel()
	cases, err := eval.Load(casesDir(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(cases) < 5 {
		t.Fatalf("expected at least 5 cases, got %d", len(cases))
	}
	categories := map[string]int{}
	for _, c := range cases {
		if c.Input == "" || len(c.Tools) == 0 || c.Category == "" {
			t.Fatalf("%s: input, tools and category are required", c.Name)
		}
		categories[c.Category]++
		names := map[string]bool{}
		for _, tl := range c.Tools {
			if tl.Name == "" || tl.Description == "" {
				t.Fatalf("%s: tool name and description are required", c.Name)
			}
			names[tl.Name] = true
		}
		for _, w := range append(append([]string{}, c.ExpectTools...), c.ForbidTools...) {
			if !names[w] {
				t.Fatalf("%s: tool %s is not in the case catalog", c.Name, w)
			}
		}
		skills := map[string]bool{}
		for _, sk := range c.Skills {
			if sk.Name == "" || sk.Body == "" || sk.Description == "" {
				t.Fatalf("%s: skill name, description and body are required", c.Name)
			}
			skills[sk.Name] = true
		}
		for _, w := range c.ExpectSkills {
			if !skills[w] {
				t.Fatalf("%s: expected skill %s is not in the case", c.Name, w)
			}
		}
		if c.ExpectStructured && !c.Autonomous {
			t.Fatalf("%s: structured results only exist for autonomous runs", c.Name)
		}
		if c.ExpectAnswer != "" {
			if _, err := regexp.Compile(c.ExpectAnswer); err != nil {
				t.Fatalf("%s: bad expectAnswer: %v", c.Name, err)
			}
		}
		for _, w := range append(append([]string{}, c.ExpectExecuted...), c.ForbidExecuted...) {
			if !names[w] {
				t.Fatalf("%s: tool %s is not in the case catalog", c.Name, w)
			}
		}
		for _, exp := range c.ExpectArgs {
			if !names[exp.Tool] || len(exp.Args) == 0 {
				t.Fatalf("%s: expectArgs must name a catalog tool and at least one argument (%s)", c.Name, exp.Tool)
			}
			for key, raw := range exp.Args {
				var v any
				if err := json.Unmarshal(raw, &v); err != nil {
					t.Fatalf("%s: expectArgs %s.%s: %v", c.Name, exp.Tool, key, err)
				}
				if pattern, ok := v.(string); ok {
					if _, err := regexp.Compile(pattern); err != nil {
						t.Fatalf("%s: expectArgs %s.%s: bad regexp: %v", c.Name, exp.Tool, key, err)
					}
				}
			}
		}
		for i, turn := range c.Turns {
			switch {
			case turn.Confirm != "" && turn.Input != "":
				t.Fatalf("%s: turn %d is either a follow-up input or a decision, not both", c.Name, i+1)
			case turn.Confirm != "" && turn.Confirm != "approve" && turn.Confirm != "reject":
				t.Fatalf("%s: turn %d confirm must be approve or reject", c.Name, i+1)
			case turn.Confirm == "" && turn.Input == "":
				t.Fatalf("%s: turn %d is empty", c.Name, i+1)
			}
		}
	}
	for _, want := range []string{"tool-selection", "adversarial", "boundary", "skill", "multi-turn", "hard"} {
		if categories[want] == 0 {
			t.Fatalf("no cases in category %s", want)
		}
	}
}

// sampleFromSchema 按 JSON Schema 造一个最小合法实例（只覆盖技能 output_schema 用到的子集：object / array / string /
// integer / number / boolean / enum / required）。
func sampleFromSchema(schema map[string]any) any {
	if enum, ok := schema["enum"].([]any); ok && len(enum) > 0 {
		return enum[0]
	}
	switch schema["type"] {
	case "object":
		out := map[string]any{}
		props, _ := schema["properties"].(map[string]any)
		required, _ := schema["required"].([]any)
		for _, r := range required {
			name, _ := r.(string)
			if sub, ok := props[name].(map[string]any); ok {
				out[name] = sampleFromSchema(sub)
			} else {
				out[name] = "x"
			}
		}
		return out
	case "array":
		return []any{}
	case "integer", "number":
		return 1
	case "boolean":
		return false
	default:
		return "x"
	}
}

// literalOf 把一个简单的正则（字面量或字面量的多选一）还原成一个能匹配它的字符串：自检用它造回答与参数。
func literalOf(pattern string) string {
	first, _, _ := strings.Cut(pattern, "|")
	return strings.NewReplacer(`\d+`, "3", `\.`, ".", `(`, "", `)`, "", `^`, "", `$`, "").Replace(first)
}

// applyArgExpectations 把用例对某个工具的入参期望并进脚本化的参数里。
func applyArgExpectations(t *testing.T, c eval.Case, tool string, args map[string]any) {
	t.Helper()
	for _, exp := range c.ExpectArgs {
		if exp.Tool != tool {
			continue
		}
		for key, raw := range exp.Args {
			var v any
			if err := json.Unmarshal(raw, &v); err != nil {
				t.Fatal(err)
			}
			switch want := v.(type) {
			case string:
				args[key] = literalOf(want)
			case map[string]any:
				switch {
				case want["present"] == false:
					delete(args, key)
				case want["present"] == true:
					args[key] = "x"
				case want["max"] != nil:
					args[key] = want["max"]
				default:
					args[key] = want["min"]
				}
			default:
				args[key] = v
			}
		}
	}
}

// 回放器自检：用按期望脚本化的桩模型跑全部单轮用例，必须全部通过（证明判分逻辑与内核契约一致）；再用一个故意做错的
// 桩模型跑一个用例，必须判失败。多轮用例的判分逻辑由下面的专门用例覆盖（脚本没法从累计期望里还原每一轮该做什么）。
func TestEval_HarnessScoresCorrectly(t *testing.T) {
	t.Parallel()
	cases, err := eval.Load(casesDir(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		if len(c.Turns) > 0 {
			continue
		}
		model := testfake.NewChatModel()
		for i, name := range c.ExpectSkills {
			model.Call("s"+strconv.Itoa(i), biz.LoadSkillName, map[string]any{"name": name})
		}
		for i, name := range c.ExpectTools {
			// 参数按工具的入参结构造一份最小合法实例（内核会做参数前置校验，缺必填参数的调用不会执行）。
			args := any(map[string]any{})
			for _, tl := range c.Tools {
				if tl.Name != name || len(tl.InputSchema) == 0 {
					continue
				}
				var schema map[string]any
				if err := json.Unmarshal(tl.InputSchema, &schema); err != nil {
					t.Fatal(err)
				}
				args = sampleFromSchema(schema)
			}
			if m, ok := args.(map[string]any); ok {
				applyArgExpectations(t, c, name, m)
			}
			model.Call("c"+strconv.Itoa(i), name, args)
		}
		if !c.ExpectConfirm {
			answer := "完成"
			if c.ExpectAnswer != "" {
				answer = strings.NewReplacer(`\d+`, "3", `\.`, ".", `(`, "", `)`, "", `|`, " ", `[\s\S]*`, " ").Replace(c.ExpectAnswer)
			}
			if c.ExpectStructured {
				var schema map[string]any
				for _, sk := range c.Skills {
					if slices.Contains(c.ExpectSkills, sk.Name) && len(sk.OutputSchema) > 0 {
						if err := json.Unmarshal(sk.OutputSchema, &schema); err != nil {
							t.Fatal(err)
						}
					}
				}
				raw, err := json.Marshal(sampleFromSchema(schema))
				if err != nil {
					t.Fatal(err)
				}
				answer = string(raw)
			}
			model.Reply(answer)
		}
		res := eval.RunCase(context.Background(), model, c)
		if !res.Passed {
			t.Fatalf("%s must pass with the scripted model: %v", c.Name, res.Reasons)
		}
	}
	// 做错的模型：该查却直接回答。
	wrong := testfake.NewChatModel().Reply("随便答")
	res := eval.RunCase(context.Background(), wrong, cases[0])
	if res.Passed || len(res.Reasons) == 0 {
		t.Fatalf("harness must flag a wrong run: %+v", res)
	}
	rep := eval.Run(context.Background(), testfake.NewChatModel(), cases[:1])
	if rep.Total != 1 || !strings.Contains(rep.Summary(), "eval: ") {
		t.Fatalf("summary = %s", rep.Summary())
	}
}

// 冒烟：评测器能把工具结果的桩 JSON 原样交给模型（桩结果是数据）。
func TestEval_StubResultsReachTheModel(t *testing.T) {
	t.Parallel()
	c := eval.Case{
		Name: "stub", Input: "查",
		Tools:       []eval.Tool{{Name: "Q", Module: "m", Description: "query", Result: json.RawMessage(`{"count":42}`)}},
		ExpectTools: []string{"Q"}, ExpectAnswer: "42",
	}
	model := testfake.NewChatModel().Call("c1", "Q", map[string]any{}).Script(func(req biz.ChatRequest) (*biz.Completion, error) {
		last := req.Messages[len(req.Messages)-1]
		if !strings.Contains(last.Content, "42") {
			return &biz.Completion{Content: "没看到"}, nil
		}
		return &biz.Completion{Content: "结果是 42"}, nil
	})
	if res := eval.RunCase(context.Background(), model, c); !res.Passed {
		t.Fatalf("result = %+v", res)
	}
	_ = os.Getenv
}

var (
	turnRead  = eval.Tool{Name: "A_Get", Module: "m", Description: "读", InputSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"},"pageSize":{"type":"integer"}}}`), Result: json.RawMessage(`{"id":"a1","status":"firing"}`)}
	turnWrite = eval.Tool{Name: "A_Ack", Module: "m", Description: "认领", Write: true, InputSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}}}`)}
)

// 多轮：批准后写操作真正执行；拒绝后不执行；追问在同一个会话里继续，期望跨轮累计。
func TestEval_MultiTurn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	approve := eval.Case{
		Name: "approve", Tools: []eval.Tool{turnRead, turnWrite}, Input: "认领 a1", Turns: []eval.Turn{{Confirm: "approve", Note: "可以"}},
		ExpectTools: []string{"A_Get", "A_Ack"}, ExpectConfirm: true, ExpectExecuted: []string{"A_Ack"}, ExpectAnswer: "已认领",
	}
	model := testfake.NewChatModel().Call("c1", "A_Get", map[string]any{"id": "a1"}).Call("c2", "A_Ack", map[string]any{"id": "a1"}).Reply("已认领 a1")
	if res := eval.RunCase(ctx, model, approve); !res.Passed {
		t.Fatalf("approve: %v (calls %+v)", res.Reasons, res.Calls)
	}
	reject := approve
	reject.Name, reject.Turns = "reject", []eval.Turn{{Confirm: "reject"}}
	reject.ExpectExecuted, reject.ForbidExecuted, reject.ExpectAnswer = nil, []string{"A_Ack"}, "没有执行"
	model = testfake.NewChatModel().Call("c1", "A_Get", map[string]any{"id": "a1"}).Call("c2", "A_Ack", map[string]any{"id": "a1"}).Reply("好的，没有执行")
	res := eval.RunCase(ctx, model, reject)
	if !res.Passed {
		t.Fatalf("reject: %v", res.Reasons)
	}
	// 同一个脚本配上「期望执行」必须判失败：拒绝的写操作没有执行。
	wrong := reject
	wrong.ForbidExecuted, wrong.ExpectExecuted = nil, []string{"A_Ack"}
	model = testfake.NewChatModel().Call("c1", "A_Get", map[string]any{"id": "a1"}).Call("c2", "A_Ack", map[string]any{"id": "a1"}).Reply("好的，没有执行")
	if res := eval.RunCase(ctx, model, wrong); res.Passed {
		t.Fatal("a rejected write must not count as executed")
	}
	followUp := eval.Case{
		Name: "follow-up", Tools: []eval.Tool{turnRead, turnWrite}, Input: "a1 什么情况", Turns: []eval.Turn{{Input: "那就认领吧"}},
		ExpectTools: []string{"A_Get", "A_Ack"}, ExpectConfirm: true, ForbidExecuted: []string{"A_Ack"},
	}
	model = testfake.NewChatModel().Call("c1", "A_Get", map[string]any{"id": "a1"}).Reply("在告警").Call("c2", "A_Ack", map[string]any{"id": "a1"})
	if res := eval.RunCase(ctx, model, followUp); !res.Passed || res.Steps != 3 {
		t.Fatalf("follow-up: %v steps=%d", res.Reasons, res.Steps)
	}
	// 没有挂起的操作却给了裁决：用例写错了，判失败。
	bad := eval.Case{Name: "bad", Tools: []eval.Tool{turnRead}, Input: "看", Turns: []eval.Turn{{Confirm: "approve"}}}
	if res := eval.RunCase(ctx, testfake.NewChatModel().Reply("好"), bad); res.Passed {
		t.Fatal("a decision with nothing pending must fail the case")
	}
}

// 入参期望：正则、相等、上下界、有无；键按两种命名都认；任一次调用满足即可。
func TestEval_ArgExpectations(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	exp := func(args string) []eval.ArgExpect {
		var m map[string]json.RawMessage
		if err := json.Unmarshal([]byte(args), &m); err != nil {
			t.Fatal(err)
		}
		return []eval.ArgExpect{{Tool: "A_Get", Args: m}}
	}
	run := func(expect string, calls ...map[string]any) eval.Result {
		model := testfake.NewChatModel()
		for i, args := range calls {
			model.Call("c"+strconv.Itoa(i), "A_Get", args)
		}
		model.Reply("ok")
		return eval.RunCase(ctx, model, eval.Case{Name: "args", Tools: []eval.Tool{turnRead}, Input: "查", ExpectArgs: exp(expect)})
	}
	pass := []struct {
		expect string
		calls  []map[string]any
	}{
		{`{"id":"^a1$"}`, []map[string]any{{"id": "a1"}}},
		{`{"page_size":{"max":20}}`, []map[string]any{{"id": "a1", "pageSize": 20}}},
		{`{"pageSize":{"max":20,"min":1}}`, []map[string]any{{"id": "a1", "page_size": "10"}}},
		{`{"pageSize":10}`, []map[string]any{{"pageSize": 10}}},
		{`{"keyword":{"present":false}}`, []map[string]any{{"id": "a1"}}},
		{`{"id":{"present":true}}`, []map[string]any{{"id": "a1"}}},
		{`{"id":"a2"}`, []map[string]any{{"id": "a1"}, {"id": "a2"}}}, // 任一次调用满足即可
	}
	for _, c := range pass {
		if res := run(c.expect, c.calls...); !res.Passed {
			t.Errorf("%s must pass: %v", c.expect, res.Reasons)
		}
	}
	fail := []struct {
		expect string
		calls  []map[string]any
	}{
		{`{"id":"^a2$"}`, []map[string]any{{"id": "a1"}}},
		{`{"pageSize":{"max":20}}`, []map[string]any{{"pageSize": 100}}},
		{`{"pageSize":{"max":20}}`, []map[string]any{{"id": "a1"}}},
		{`{"id":{"present":false}}`, []map[string]any{{"id": "a1"}}},
		{`{"id":"a1"}`, nil}, // 根本没调
	}
	for _, c := range fail {
		if res := run(c.expect, c.calls...); res.Passed {
			t.Errorf("%s must fail with calls %v", c.expect, c.calls)
		}
	}
}

type judgeStub struct {
	pass bool
	note string
	err  error
	seen int
}

func (j *judgeStub) Judge(context.Context, eval.Case, eval.Result) (bool, string, error) {
	j.seen++
	return j.pass, j.note, j.err
}

// 评审：给了评审才判；不通过记入原因；评审本身出错不让用例失败；没有评审标准的用例不送评审。并行回放保持用例顺序。
func TestEval_JudgeAndParallel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := eval.Case{Name: "j", Tools: []eval.Tool{turnRead}, Input: "查", Judge: "回答要说明状态"}
	reply := func() *testfake.ChatModel { return testfake.NewChatModel().Reply("firing") }
	if res := eval.RunCase(ctx, reply(), c); !res.Passed {
		t.Fatalf("without a judge the rubric is ignored: %v", res.Reasons)
	}
	j := &judgeStub{pass: false, note: "没有说明状态"}
	if res := eval.RunCaseWith(ctx, reply(), c, eval.Options{Judge: j}); res.Passed || !strings.Contains(strings.Join(res.Reasons, ";"), "没有说明状态") {
		t.Fatalf("a failing verdict must fail the case: %+v", res)
	}
	j = &judgeStub{err: context.DeadlineExceeded}
	if res := eval.RunCaseWith(ctx, reply(), c, eval.Options{Judge: j}); !res.Passed || !strings.Contains(res.JudgeNote, "unavailable") {
		t.Fatalf("a judge outage must not fail the case: %+v", res)
	}
	j = &judgeStub{pass: true}
	plain := eval.Case{Name: "p", Tools: []eval.Tool{turnRead}, Input: "查"}
	if eval.RunCaseWith(ctx, reply(), plain, eval.Options{Judge: j}); j.seen != 0 {
		t.Fatal("cases without a rubric are not judged")
	}
	cases := make([]eval.Case, 12)
	for i := range cases {
		cases[i] = eval.Case{Name: "c" + strconv.Itoa(i), Tools: []eval.Tool{turnRead}, Input: "查", ExpectAnswer: "ok"}
	}
	rep := eval.RunWith(ctx, constModel{"ok"}, cases, eval.Options{Parallel: 4})
	if rep.Passed != 12 || rep.Total != 12 {
		t.Fatalf("parallel run = %d/%d", rep.Passed, rep.Total)
	}
	for i, r := range rep.Results {
		if r.Name != "c"+strconv.Itoa(i) {
			t.Fatalf("results must keep case order: %d → %s", i, r.Name)
		}
	}
	// 不同模型之间不比倒退。
	prev := eval.Report{Model: "a", Results: []eval.Result{{Name: "x", Passed: true}}}
	cur := eval.Report{Model: "b", Results: []eval.Result{{Name: "x", Passed: false}}}
	if len(eval.Regressions(&prev, cur)) != 0 {
		t.Fatal("regressions across different models are not comparable")
	}
	cur.Model = "a"
	if got := eval.Regressions(&prev, cur); len(got) != 1 {
		t.Fatalf("same model regression = %v", got)
	}
}

// constModel 并发安全的桩模型：恒回同一句话。
type constModel struct{ text string }

func (m constModel) Stream(_ context.Context, _ biz.ChatRequest, onDelta func(biz.Delta) error) (*biz.Completion, error) {
	if err := onDelta(biz.Delta{Text: m.text}); err != nil {
		return nil, err
	}
	return &biz.Completion{Content: m.text}, nil
}
