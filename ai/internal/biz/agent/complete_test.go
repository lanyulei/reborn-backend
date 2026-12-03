package biz

import (
	"context"
	"errors"
	"strings"
	"testing"

	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

type scriptedModel struct {
	text   string
	usage  int64
	fail   error
	called int
}

func (m *scriptedModel) Stream(_ context.Context, _ bizassistant.ChatRequest, onDelta func(bizassistant.Delta) error) (*bizassistant.Completion, error) {
	m.called++
	if m.fail != nil {
		return nil, m.fail
	}
	for _, chunk := range strings.SplitAfter(m.text, " ") {
		if err := onDelta(bizassistant.Delta{Text: chunk}); err != nil {
			return &bizassistant.Completion{PromptTokens: m.usage, CompletionTokens: m.usage}, err
		}
	}
	return &bizassistant.Completion{Content: m.text, PromptTokens: m.usage, CompletionTokens: m.usage}, nil
}

type memBudgets struct {
	stubBudgets
	scoped map[string]*Budget
}

func (b *memBudgets) AddScoped(_ context.Context, scope, key, period string, calls int32, prompt, completion int64) error {
	if b.scoped == nil {
		b.scoped = map[string]*Budget{}
	}
	k := scope + "|" + key + "|" + period
	cur := b.scoped[k]
	if cur == nil {
		cur = &Budget{}
		b.scoped[k] = cur
	}
	cur.Tasks += calls
	cur.PromptTokens += prompt
	cur.CompletionTokens += completion
	return nil
}

func (b *memBudgets) GetScoped(_ context.Context, scope, key, period string) (*Budget, error) {
	if cur := b.scoped[scope+"|"+key+"|"+period]; cur != nil {
		return cur, nil
	}
	return &Budget{}, nil
}

func TestComplete_BudgetAndAudit(t *testing.T) {
	model := &scriptedModel{text: "a short summary", usage: 40}
	budgets := &memBudgets{}
	uc := NewCompleteUsecase(model, budgets, nil, CompleteConfig{DailyPromptBudget: 100, DailyCompletionBudget: 100, MaxConcurrent: 1}, bizassistant.AgentConfig{Enabled: true})
	resp, err := uc.Complete(context.Background(), "core", aicontract.CompleteRequest{Purpose: "monitor.summary", Prompt: "p"})
	if err != nil || resp.Text != "a short summary" || resp.PromptTokens != 40 {
		t.Fatalf("complete = %+v, %v", resp, err)
	}
	// 用量按调用方落账；第三次超出日预算 → 429。
	if _, err := uc.Complete(context.Background(), "core", aicontract.CompleteRequest{Prompt: "p"}); err != nil {
		t.Fatal(err)
	}
	used, _ := budgets.GetScoped(context.Background(), BudgetScopeComplete, "core", dayKey(uc.now()))
	if used.Tasks != 2 || used.PromptTokens != 80 {
		t.Fatalf("usage = %+v", used)
	}
	if _, err := uc.Complete(context.Background(), "core", aicontract.CompleteRequest{Prompt: "p"}); err != nil {
		t.Fatal(err)
	}
	if _, err := uc.Complete(context.Background(), "core", aicontract.CompleteRequest{Prompt: "p"}); !errors.Is(err, ErrCompleteBudget) {
		t.Fatalf("over budget = %v", err)
	}
	// 别的调用方不受影响。
	if _, err := uc.Complete(context.Background(), "other", aicontract.CompleteRequest{Prompt: "p"}); err != nil {
		t.Fatalf("other caller = %v", err)
	}
}

func TestComplete_Guards(t *testing.T) {
	model := &scriptedModel{text: strings.Repeat("word ", 100), usage: 1}
	uc := NewCompleteUsecase(model, &memBudgets{}, nil, NewCompleteConfig(nil), bizassistant.AgentConfig{Enabled: true})
	if _, err := uc.Complete(context.Background(), "core", aicontract.CompleteRequest{Prompt: "   "}); !errors.Is(err, ErrCompleteArgument) {
		t.Fatalf("empty prompt = %v", err)
	}
	resp, err := uc.Complete(context.Background(), "core", aicontract.CompleteRequest{Prompt: "p", MaxBytes: 20})
	if err != nil || !resp.Truncated || len(resp.Text) < 20 || len(resp.Text) > 40 {
		t.Fatalf("truncated = %+v, %v", resp, err)
	}
	disabled := NewCompleteUsecase(model, &memBudgets{}, nil, NewCompleteConfig(nil), bizassistant.AgentConfig{})
	if _, err := disabled.Complete(context.Background(), "core", aicontract.CompleteRequest{Prompt: "p"}); !errors.Is(err, bizassistant.ErrDisabled) {
		t.Fatalf("disabled = %v", err)
	}
	failing := NewCompleteUsecase(&scriptedModel{fail: bizassistant.ErrLLMUnavailable}, &memBudgets{}, nil, NewCompleteConfig(nil), bizassistant.AgentConfig{Enabled: true})
	if _, err := failing.Complete(context.Background(), "core", aicontract.CompleteRequest{Prompt: "p"}); !errors.Is(err, bizassistant.ErrLLMUnavailable) {
		t.Fatalf("model failure = %v", err)
	}
}
