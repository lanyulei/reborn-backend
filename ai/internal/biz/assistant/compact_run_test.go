package biz_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
)

// routingModel 按请求形态应答：摘要器请求（没有工具、系统提示是摘要器的）回摘要，其余回固定文本；记录全部请求。
type routingModel struct {
	mu          sync.Mutex
	requests    []biz.ChatRequest
	compactions int
}

func (m *routingModel) Stream(_ context.Context, req biz.ChatRequest, onDelta func(biz.Delta) error) (*biz.Completion, error) {
	m.mu.Lock()
	m.requests = append(m.requests, req)
	compaction := len(req.Tools) == 0 && strings.Contains(req.System, "摘要器")
	if compaction {
		m.compactions++
	}
	m.mu.Unlock()
	if compaction {
		return &biz.Completion{Content: "摘要：用户反复发送长文本", FinishReason: "stop"}, nil
	}
	if err := onDelta(biz.Delta{Text: "好的"}); err != nil {
		return nil, err
	}
	return &biz.Completion{Content: "好的", FinishReason: "stop"}, nil
}

func (m *routingModel) last() biz.ChatRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.requests[len(m.requests)-1]
}

// 第二级压缩端到端：历史长到窗口装不下时，本轮结束后把丢弃的早期轮次摘要进会话；下一轮把摘要作为历史开头
// 送给模型，被覆盖的消息不再发送。关闭压缩时什么都不写。
func TestCompaction_SummarizesDroppedHistory(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{true, false} {
		h := newRunHarness()
		h.cfg.Compaction = enabled
		model := &routingModel{}
		h.rebuild(model)
		// 每轮一条 ~100KB 的用户消息：第二轮起窗口（256KB 上限）装不下更早的轮次。
		big := strings.Repeat("历", 100<<10/3)
		var convID string
		for range 4 {
			if err := h.run(context.Background(), biz.RunInput{ConversationID: convID, Content: big}); err != nil {
				t.Fatal(err)
			}
			convID = h.conversationID(t)
		}
		conv := h.store.Conversation(convID)
		if !enabled {
			if conv.Summary != "" || model.compactions != 0 {
				t.Fatal("compaction disabled must not call the model nor write a summary")
			}
			continue
		}
		if conv.Summary == "" || conv.SummarySeq == 0 || model.compactions == 0 {
			t.Fatalf("expected a summary after dropping history, conv = %+v, compactions = %d", conv, model.compactions)
		}
		if err := h.run(context.Background(), biz.RunInput{ConversationID: convID, Content: "接着聊"}); err != nil {
			t.Fatal(err)
		}
		last := model.last()
		if first := last.Messages[0]; first.Role != biz.RoleUser || !strings.Contains(first.Content, "摘要：用户反复发送长文本") {
			t.Fatalf("summary must lead the history, got %s %.40s", first.Role, first.Content)
		}
		for _, m := range last.Messages[1:] {
			if m.Seq != 0 && m.Seq <= conv.SummarySeq {
				t.Fatalf("message seq %d is covered by the summary and must not be sent", m.Seq)
			}
		}
	}
}

// 摘要压缩在会话租约释放之后进行：压缩调用进行时租约已经不在，下一轮不必等它。
func TestCompaction_RunsAfterLeaseRelease(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.cfg.Compaction = true
	h.rebuild(h.model)
	var heldDuringCompaction, sawCompaction bool
	var convID string
	h.model.Script(func(req biz.ChatRequest) (*biz.Completion, error) {
		if len(req.Tools) == 0 && strings.Contains(req.System, "摘要器") {
			sawCompaction = true
			heldDuringCompaction = h.store.LeaseHeld(convID)
			return &biz.Completion{Content: "摘要", FinishReason: "stop"}, nil
		}
		return &biz.Completion{Content: "好的", FinishReason: "stop"}, nil
	})
	for range 3 {
		h.model.Script(func(req biz.ChatRequest) (*biz.Completion, error) {
			if len(req.Tools) == 0 && strings.Contains(req.System, "摘要器") {
				sawCompaction = true
				heldDuringCompaction = h.store.LeaseHeld(convID)
				return &biz.Completion{Content: "摘要", FinishReason: "stop"}, nil
			}
			return &biz.Completion{Content: "好的", FinishReason: "stop"}, nil
		})
	}
	big := strings.Repeat("历", 100<<10/3)
	for range 4 {
		if err := h.run(context.Background(), biz.RunInput{ConversationID: convID, Content: big}); err != nil {
			t.Fatal(err)
		}
		convID = h.conversationID(t)
	}
	if !sawCompaction {
		for i, req := range h.model.Requests() {
			t.Logf("request %d: tools=%d system=%.40q msgs=%d", i, len(req.Tools), req.System, len(req.Messages))
		}
		t.Fatalf("precondition: compaction must have run (summary=%q)", h.store.Conversation(convID).Summary)
	}
	if heldDuringCompaction {
		t.Fatal("lease must be released before compaction")
	}
	if h.store.LeaseHeld(convID) {
		t.Fatal("lease must not remain after the run")
	}
}
