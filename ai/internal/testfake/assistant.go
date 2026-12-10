package testfake

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	dataassistant "github.com/lanyulei/reborn/backend/ai/internal/data/assistant"
)

// 编译期断言：视图类型实现 assistant 域仓储接口。
var (
	_ biz.ConversationRepo = conversationView{}
	_ biz.MessageRepo      = messageView{}
	_ biz.ToolCallRepo     = toolCallView{}
	_ biz.ChatModel        = (*ChatModel)(nil)
	_ biz.SkillStore       = (*SkillStore)(nil)
	_ biz.MemoryStore      = (*MemoryStore)(nil)
)

// AssistantStore 是 assistant 域三个仓储接口的内存实现（独立于 Store：三个
// 接口的 Create/List 方法签名互斥，经 Conversations/Messages/ToolCalls 视图暴露）。
// 语义对齐 data 层：租约条件更新、状态条件迁移、按用户隔离、软删。
type AssistantStore struct {
	mu            sync.RWMutex
	conversations map[string]*conversationEntry
	messages      map[string][]*biz.Message
	toolCalls     map[string]*biz.ToolCall
}

type conversationEntry struct {
	conv       biz.Conversation
	runToken   string
	leaseUntil time.Time
	deleted    bool
}

// NewAssistantStore new an AssistantStore。
func NewAssistantStore() *AssistantStore {
	return &AssistantStore{
		conversations: make(map[string]*conversationEntry),
		messages:      make(map[string][]*biz.Message),
		toolCalls:     make(map[string]*biz.ToolCall),
	}
}

// Conversations 返回 biz.ConversationRepo 视图。
func (s *AssistantStore) Conversations() biz.ConversationRepo { return conversationView{s} }

// Messages 返回 biz.MessageRepo 视图。
func (s *AssistantStore) Messages() biz.MessageRepo { return messageView{s} }

// ToolCalls 返回 biz.ToolCallRepo 视图。
func (s *AssistantStore) ToolCalls() biz.ToolCallRepo { return toolCallView{s} }

// ToolCall 测试辅助：按 ID 读取审计记录副本；不存在返回 nil。
func (s *AssistantStore) ToolCall(id string) *biz.ToolCall {
	s.mu.RLock()
	defer s.mu.RUnlock()
	tc, ok := s.toolCalls[id]
	if !ok {
		return nil
	}
	cp := *tc
	return &cp
}

// Conversation 测试辅助：按 ID 读取会话副本（含摘要列）；不存在返回 nil。
func (s *AssistantStore) Conversation(id string) *biz.Conversation {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.conversations[id]
	if !ok {
		return nil
	}
	cp := e.conv
	return &cp
}

// AllToolCalls 全部审计记录的副本（评测与断言用）。
func (s *AssistantStore) AllToolCalls() []*biz.ToolCall {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*biz.ToolCall, 0, len(s.toolCalls))
	for _, tc := range s.toolCalls {
		cp := *tc
		out = append(out, &cp)
	}
	slices.SortFunc(out, func(a, b *biz.ToolCall) int { return a.CreateTime.Compare(b.CreateTime) })
	return out
}

// LeaseUntil 会话当前租约的到期时间（零值 = 没有租约）。
func (s *AssistantStore) LeaseUntil(id string) time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if e, ok := s.conversations[id]; ok && e.runToken != "" {
		return e.leaseUntil
	}
	return time.Time{}
}

// LeaseHeld 会话当前是否有未过期的租约。
func (s *AssistantStore) LeaseHeld(id string) bool { return s.LeaseUntil(id).After(time.Now()) }

// SeedToolCall 测试辅助：预置一条审计记录（如伪造 pending 以验证回环授权）。
func (s *AssistantStore) SeedToolCall(tc *biz.ToolCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *tc
	s.toolCalls[tc.ID] = &cp
}

type conversationView struct{ s *AssistantStore }

func (v conversationView) Create(_ context.Context, c *biz.Conversation) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	v.s.conversations[c.ID] = &conversationEntry{conv: *c}
	return nil
}

func (v conversationView) Get(_ context.Context, id, userID string) (*biz.Conversation, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	e, ok := v.s.conversations[id]
	if !ok || e.deleted || e.conv.UserID != userID {
		return nil, biz.ErrConversationNotFound
	}
	cp := e.conv
	return &cp, nil
}

func (v conversationView) List(_ context.Context, userID string, page, pageSize int64) ([]*biz.Conversation, int64, error) {
	v.s.mu.RLock()
	items := make([]*biz.Conversation, 0, len(v.s.conversations))
	for _, e := range v.s.conversations {
		if e.deleted || e.conv.UserID != userID {
			continue
		}
		cp := e.conv
		items = append(items, &cp)
	}
	v.s.mu.RUnlock()
	slices.SortFunc(items, func(a, b *biz.Conversation) int {
		if a.UpdateTime != b.UpdateTime {
			return b.UpdateTime.Compare(a.UpdateTime)
		}
		return strings.Compare(b.ID, a.ID)
	})
	total := int64(len(items))
	start := (page - 1) * pageSize
	if start >= total {
		return nil, total, nil
	}
	return items[start:min(start+pageSize, total)], total, nil
}

func (v conversationView) Touch(_ context.Context, id string, at time.Time) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if e, ok := v.s.conversations[id]; ok {
		e.conv.UpdateTime = at
	}
	return nil
}

func (v conversationView) SoftDelete(_ context.Context, id, userID string, _ time.Time) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.conversations[id]
	if !ok || e.deleted || e.conv.UserID != userID {
		return biz.ErrConversationNotFound
	}
	e.deleted = true
	for _, child := range v.s.conversations {
		if child.conv.ParentID == id && child.conv.UserID == userID {
			child.deleted = true
		}
	}
	return nil
}

func (v conversationView) AcquireLease(_ context.Context, id, userID, token string, ttl time.Duration) (bool, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.conversations[id]
	if !ok || e.deleted || e.conv.UserID != userID {
		return false, nil
	}
	if e.runToken != "" && e.leaseUntil.After(time.Now()) {
		return false, nil
	}
	e.runToken, e.leaseUntil = token, time.Now().Add(ttl)
	return true, nil
}

func (v conversationView) RenewLease(_ context.Context, id, token string, ttl time.Duration) (bool, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.conversations[id]
	if !ok || e.runToken != token {
		return false, nil
	}
	e.leaseUntil = time.Now().Add(ttl)
	return true, nil
}

func (v conversationView) ReleaseLease(_ context.Context, id, token string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if e, ok := v.s.conversations[id]; ok && e.runToken == token {
		e.runToken, e.leaseUntil = "", time.Time{}
	}
	return nil
}

func (v conversationView) SaveSummary(_ context.Context, id, summary string, upToSeq int32) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if e, ok := v.s.conversations[id]; ok && !e.deleted && e.conv.SummarySeq < upToSeq {
		e.conv.Summary, e.conv.SummarySeq = summary, upToSeq
	}
	return nil
}

func (v conversationView) SavePlan(_ context.Context, id string, plan json.RawMessage) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if e, ok := v.s.conversations[id]; ok {
		e.conv.Plan = append(json.RawMessage(nil), plan...)
	}
	return nil
}

func (v conversationView) MarkTainted(_ context.Context, id string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if e, ok := v.s.conversations[id]; ok {
		e.conv.Tainted = true
	}
	return nil
}

func (v conversationView) MarkUntrusted(_ context.Context, id string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if e, ok := v.s.conversations[id]; ok {
		e.conv.Untrusted = true
	}
	return nil
}

// SkillStore 是 biz.SkillStore 的内存实现：按名字登记技能，停用的不可见。
type SkillStore struct {
	mu     sync.RWMutex
	skills map[string]*biz.Skill
	// Err 非 nil 时两个方法都返回它（模拟技能表不可用）。
	Err error
}

// NewSkillStore new a SkillStore。
func NewSkillStore() *SkillStore { return &SkillStore{skills: map[string]*biz.Skill{}} }

// Put 登记（或覆盖）一个启用的技能。
func (s *SkillStore) Put(skill biz.Skill) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := skill
	cp.Tools = slices.Clone(skill.Tools)
	s.skills[skill.Name] = &cp
}

// Remove 删除（停用）一个技能。
func (s *SkillStore) Remove(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.skills, name)
}

// ListEnabled implements biz.SkillStore。
func (s *SkillStore) ListEnabled(context.Context) ([]biz.SkillSummary, error) {
	if s.Err != nil {
		return nil, s.Err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]biz.SkillSummary, 0, len(s.skills))
	for _, sk := range s.skills {
		out = append(out, biz.SkillSummary{Name: sk.Name, Title: sk.Title, Description: sk.Description, Tools: slices.Clone(sk.Tools)})
	}
	slices.SortFunc(out, func(a, b biz.SkillSummary) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// GetEnabled implements biz.SkillStore。
func (s *SkillStore) GetEnabled(_ context.Context, name string) (*biz.Skill, error) {
	if s.Err != nil {
		return nil, s.Err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	sk, ok := s.skills[name]
	if !ok {
		return nil, biz.ErrSkillNotFound
	}
	cp := *sk
	cp.Tools = slices.Clone(sk.Tools)
	return &cp, nil
}

type messageView struct{ s *AssistantStore }

func (v messageView) Append(_ context.Context, m *biz.Message) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var maxSeq int32
	for _, existing := range v.s.messages[m.ConversationID] {
		maxSeq = max(maxSeq, existing.Seq)
	}
	m.Seq = maxSeq + 1
	cp := *m
	cp.ToolCalls = slices.Clone(m.ToolCalls)
	v.s.messages[m.ConversationID] = append(v.s.messages[m.ConversationID], &cp)
	return nil
}

func (v messageView) UpdateToolCalls(_ context.Context, m *biz.Message) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	for _, existing := range v.s.messages[m.ConversationID] {
		if existing.ID == m.ID {
			existing.ToolCalls = slices.Clone(m.ToolCalls)
		}
	}
	return nil
}

func (v messageView) List(ctx context.Context, conversationID string) ([]*biz.Message, error) {
	return v.ListRecent(ctx, conversationID, 0)
}

// ListRecent 最近 limit 条（seq 正序）；limit <= 0 表示全量。
func (v messageView) ListRecent(_ context.Context, conversationID string, limit int) ([]*biz.Message, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	all := v.s.messages[conversationID]
	if limit > 0 && len(all) > limit {
		all = all[len(all)-limit:]
	}
	items := make([]*biz.Message, 0, len(all))
	for _, m := range all {
		cp := *m
		cp.ToolCalls = slices.Clone(m.ToolCalls)
		items = append(items, &cp)
	}
	return items, nil
}

type toolCallView struct{ s *AssistantStore }

func (v toolCallView) Create(_ context.Context, tc *biz.ToolCall) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cp := *tc
	v.s.toolCalls[tc.ID] = &cp
	return nil
}

func (v toolCallView) ListActive(_ context.Context, conversationID, messageID string) ([]*biz.ToolCall, error) {
	return v.list(conversationID, func(tc *biz.ToolCall) bool {
		return tc.Status == biz.ToolStatusPending || (messageID != "" && tc.MessageID == messageID)
	}), nil
}

func (v toolCallView) ListSince(_ context.Context, conversationID string, since time.Time) ([]*biz.ToolCall, error) {
	return v.list(conversationID, func(tc *biz.ToolCall) bool { return !tc.CreateTime.Before(since) }), nil
}

// list 会话内满足 keep 的审计记录副本，按发起时间正序。
func (v toolCallView) list(conversationID string, keep func(*biz.ToolCall) bool) []*biz.ToolCall {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	items := make([]*biz.ToolCall, 0, 8)
	for _, tc := range v.s.toolCalls {
		if tc.ConversationID == conversationID && keep(tc) {
			cp := *tc
			items = append(items, &cp)
		}
	}
	slices.SortFunc(items, func(a, b *biz.ToolCall) int {
		if a.CreateTime != b.CreateTime {
			return a.CreateTime.Compare(b.CreateTime)
		}
		return strings.Compare(a.ID, b.ID)
	})
	return items
}

func (v toolCallView) Transition(_ context.Context, id, conversationID, from, to string, at time.Time) (bool, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	tc, ok := v.s.toolCalls[id]
	if !ok || tc.ConversationID != conversationID || tc.Status != from {
		return false, nil
	}
	tc.Status = to
	tc.ResolveTime = &at
	return true, nil
}

func (v toolCallView) Finish(_ context.Context, in *biz.ToolCall) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	tc, ok := v.s.toolCalls[in.ID]
	if !ok {
		return errors.New("testfake: tool call not found")
	}
	tc.Status, tc.Output, tc.Error, tc.DurationMS, tc.ResolveTime = in.Status, in.Output, in.Error, in.DurationMS, in.ResolveTime
	tc.FullOutput = in.FullOutput
	return nil
}

func (v toolCallView) GetOutput(_ context.Context, id, conversationID string) (json.RawMessage, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	tc, ok := v.s.toolCalls[id]
	if !ok || tc.ConversationID != conversationID || len(tc.FullOutput) == 0 {
		return nil, nil
	}
	return append(json.RawMessage(nil), tc.FullOutput...), nil
}

// TurnStore 是 biz.TurnRecorder 的内存实现。
type TurnStore struct {
	mu    sync.Mutex
	Turns []*biz.Turn
	// Feedbacks 轮次 → 分值。
	Feedbacks map[string]int
}

// NewTurnStore new a TurnStore。
func NewTurnStore() *TurnStore { return &TurnStore{Feedbacks: map[string]int{}} }

// Record implements biz.TurnRecorder。
func (t *TurnStore) Record(_ context.Context, turn *biz.Turn) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	cp := *turn
	t.Turns = append(t.Turns, &cp)
	return nil
}

// Feedback implements biz.TurnRecorder。
func (t *TurnStore) Feedback(_ context.Context, turnID, userID string, score int, _ string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, turn := range t.Turns {
		if turn.ID == turnID && turn.UserID == userID {
			t.Feedbacks[turnID] = score
			return nil
		}
	}
	return biz.ErrConversationNotFound
}

// Last 最近记录的一轮（没有返回 nil）。
func (t *TurnStore) Last() *biz.Turn {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.Turns) == 0 {
		return nil
	}
	cp := *t.Turns[len(t.Turns)-1]
	return &cp
}

// MemoryStore 是 biz.MemoryStore 的内存实现。
type MemoryStore struct {
	mu      sync.Mutex
	Entries []biz.MemoryEntry
	Err     error
}

// NewMemoryStore new a MemoryStore。
func NewMemoryStore() *MemoryStore { return &MemoryStore{} }

// Recall implements biz.MemoryStore（只返回 active 的）。
func (m *MemoryStore) Recall(_ context.Context, scopes []biz.MemoryScope, _ string, limit int) ([]biz.MemoryItem, error) {
	if m.Err != nil {
		return nil, m.Err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []biz.MemoryItem
	for i := len(m.Entries) - 1; i >= 0 && len(out) < limit; i-- {
		e := m.Entries[i]
		if e.Status != biz.MemoryActive {
			continue
		}
		for _, sc := range scopes {
			if sc.Scope == e.Scope && sc.Key == e.Key {
				out = append(out, biz.MemoryItem{Scope: e.Scope, Key: e.Key, Content: e.Content})
				break
			}
		}
	}
	return out, nil
}

// Save implements biz.MemoryStore。
func (m *MemoryStore) Save(_ context.Context, e biz.MemoryEntry) error {
	if m.Err != nil {
		return m.Err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Entries = append(m.Entries, e)
	return nil
}

// ChatModel 是 biz.ChatModel 的脚本桩：按调用次序返回预置的 Completion，
// 脚本耗尽后回复固定文本；记录每次请求供断言（如提供给模型的工具集）。
type ChatModel struct {
	mu       sync.Mutex
	steps    []func(req biz.ChatRequest) (*biz.Completion, error)
	requests []biz.ChatRequest
}

// NewChatModel new a ChatModel。
func NewChatModel() *ChatModel { return &ChatModel{} }

// Script 追加一步脚本。
func (m *ChatModel) Script(step func(req biz.ChatRequest) (*biz.Completion, error)) *ChatModel {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.steps = append(m.steps, step)
	return m
}

// Reply 追加一步纯文本回复。
func (m *ChatModel) Reply(text string) *ChatModel {
	return m.Script(func(biz.ChatRequest) (*biz.Completion, error) {
		return &biz.Completion{Content: text, FinishReason: "stop"}, nil
	})
}

// Call 追加一步工具调用。
func (m *ChatModel) Call(id, tool string, args any) *ChatModel {
	raw, _ := json.Marshal(args)
	return m.Script(func(biz.ChatRequest) (*biz.Completion, error) {
		return &biz.Completion{
			ToolCalls:    []biz.ToolCallRef{{ID: id, Name: tool, Arguments: string(raw)}},
			FinishReason: "tool_calls",
		}, nil
	})
}

// Requests 返回已记录的请求副本。
func (m *ChatModel) Requests() []biz.ChatRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.requests)
}

// Stream implements biz.ChatModel。
func (m *ChatModel) Stream(ctx context.Context, req biz.ChatRequest, onDelta func(biz.Delta) error) (*biz.Completion, error) {
	m.mu.Lock()
	m.requests = append(m.requests, req)
	var step func(biz.ChatRequest) (*biz.Completion, error)
	if len(m.steps) > 0 {
		step = m.steps[0]
		m.steps = m.steps[1:]
	}
	m.mu.Unlock()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if step == nil {
		step = func(biz.ChatRequest) (*biz.Completion, error) {
			return &biz.Completion{Content: "好的。", FinishReason: "stop"}, nil
		}
	}
	c, err := step(req)
	if err != nil {
		return nil, err
	}
	if c.Reasoning != "" {
		if err := onDelta(biz.Delta{Reasoning: c.Reasoning}); err != nil {
			return nil, err
		}
	}
	if c.Content != "" {
		if err := onDelta(biz.Delta{Text: c.Content}); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// Loopback 是回环执行器的测试脚手架：复用 data 层真实 HTTP 回环实现，目标
// 地址在 httptest 服务器启动后经 SetURL 注入，使工具调用真实经过
// auth/authz 中间件链（权限隔离的端到端验证）。
type Loopback struct {
	url atomic.Value
	*dataassistant.LoopbackInvoker
}

// NewLoopback new a Loopback。
func NewLoopback() *Loopback {
	l := &Loopback{}
	l.url.Store("http://127.0.0.1:0")
	l.LoopbackInvoker = dataassistant.NewLoopbackInvokerWithResolver(func() string {
		return l.url.Load().(string)
	}, 5*time.Second)
	return l
}

// SetURL 注入回环目标地址。
func (l *Loopback) SetURL(u string) { l.url.Store(u) }

// FollowupStore 跟进事项存储的内存桩：记下登记的条目；同一条链重复登记返回 ErrFollowupExists；Fail 非 nil 时返回它。
type FollowupStore struct {
	mu      sync.Mutex
	Entries []biz.FollowupEntry
	Fail    error
}

// NewFollowupStore new a FollowupStore.
func NewFollowupStore() *FollowupStore { return &FollowupStore{} }

// Schedule implements biz.FollowupStore.
func (s *FollowupStore) Schedule(_ context.Context, e biz.FollowupEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Fail != nil {
		return s.Fail
	}
	for _, old := range s.Entries {
		if old.RootRunID == e.RootRunID {
			return biz.ErrFollowupExists
		}
	}
	s.Entries = append(s.Entries, e)
	return nil
}
