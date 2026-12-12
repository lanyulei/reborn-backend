//go:build integration

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/ai/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// newIntegrationData 真实连接池并清空助手表与技能表（库名须含 test，见 kit/dbx/dbtest）。
func newIntegrationData(t *testing.T) *basedata.Data {
	t.Helper()
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE assistant_conversation, assistant_message, assistant_tool_call, agent_skill"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return d
}

// 技能来源：只读启用且未删除的；索引带缓存，正文按需读取。
func TestIntegration_SkillStore(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	for _, row := range []struct {
		id, name string
		enabled  bool
		deleted  bool
	}{
		{"018f3e1a-0000-7000-8000-000000000001", "b_enabled", true, false},
		{"018f3e1a-0000-7000-8000-000000000002", "a_disabled", false, false},
		{"018f3e1a-0000-7000-8000-000000000003", "c_deleted", true, true},
	} {
		var deleted any
		if row.deleted {
			deleted = time.Now()
		}
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO agent_skill (id, name, title, description, body, tools, enabled, delete_time) VALUES ($1, $2, 't', 'd', 'body', '["X"]', $3, $4)`,
			row.id, row.name, row.enabled, deleted); err != nil {
			t.Fatal(err)
		}
	}
	store := NewSkillStore(d)
	items, err := store.ListEnabled(ctx)
	if err != nil || len(items) != 1 || items[0].Name != "b_enabled" || len(items[0].Tools) != 1 {
		t.Fatalf("ListEnabled = %+v, %v", items, err)
	}
	// 缓存：新插入的行在 TTL 内看不到。
	if _, err := d.Pool.Exec(ctx, `INSERT INTO agent_skill (id, name, title, body) VALUES ('018f3e1a-0000-7000-8000-000000000004', 'd_new', 't', 'b')`); err != nil {
		t.Fatal(err)
	}
	if items, _ = store.ListEnabled(ctx); len(items) != 1 {
		t.Fatalf("cached index must be served within TTL, got %d", len(items))
	}
	store.now = func() time.Time { return time.Now().Add(skillIndexTTL + time.Second) }
	if items, _ = store.ListEnabled(ctx); len(items) != 2 {
		t.Fatalf("expired index must refresh, got %d", len(items))
	}
	skill, err := store.GetEnabled(ctx, "b_enabled")
	if err != nil || skill.Body != "body" || skill.Version != 1 {
		t.Fatalf("GetEnabled = %+v, %v", skill, err)
	}
	for _, name := range []string{"a_disabled", "c_deleted", "missing"} {
		if _, err := store.GetEnabled(ctx, name); !errors.Is(err, biz.ErrSkillNotFound) {
			t.Fatalf("GetEnabled(%s) error = %v", name, err)
		}
	}
}

// 会话摘要：只向前推进（seq 更大才覆盖）、不再要求持有租约；污染标记幂等持久化；读会话时带回这两列。
func TestIntegration_ConversationSummary(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	repo := NewConversationRepo(d)
	conv := &biz.Conversation{ID: "018f3e1a-0000-7000-8000-000000000010", UserID: "018f3e1a-0000-7000-8000-0000000000aa", Title: "t", CreateTime: time.Now(), UpdateTime: time.Now()}
	if err := repo.Create(ctx, conv); err != nil {
		t.Fatal(err)
	}
	if err := repo.SaveSummary(ctx, conv.ID, "first", 5); err != nil {
		t.Fatal(err)
	}
	if err := repo.SaveSummary(ctx, conv.ID, "stale", 3); err != nil {
		t.Fatal(err)
	}
	got, err := repo.Get(ctx, conv.ID, conv.UserID)
	if err != nil || got.Summary != "first" || got.SummarySeq != 5 || got.Tainted || got.Untrusted {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	if err := repo.SaveSummary(ctx, conv.ID, "further", 9); err != nil {
		t.Fatal(err)
	}
	if got, _ = repo.Get(ctx, conv.ID, conv.UserID); got.Summary != "further" || got.SummarySeq != 9 {
		t.Fatalf("summary must advance: %+v", got)
	}
	for range 2 {
		if err := repo.MarkTainted(ctx, conv.ID); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ = repo.Get(ctx, conv.ID, conv.UserID); !got.Tainted || got.Untrusted {
		t.Fatalf("tainted flag must persist (and must not set untrusted): %+v", got)
	}
	// 「读过用户内容」是独立的一列：幂等、持久。
	for range 2 {
		if err := repo.MarkUntrusted(ctx, conv.ID); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ = repo.Get(ctx, conv.ID, conv.UserID); !got.Untrusted || !got.Tainted {
		t.Fatalf("untrusted flag must persist: %+v", got)
	}
	// 租约：续租只对持有者有效；物理清理只删软删超过保留期的会话及其消息。
	if ok, _ := repo.AcquireLease(ctx, conv.ID, conv.UserID, "018f3e1a-0000-7000-8000-0000000000bb", time.Minute); !ok {
		t.Fatal("acquire lease")
	}
	if ok, _ := repo.RenewLease(ctx, conv.ID, "018f3e1a-0000-7000-8000-0000000000cc", time.Minute); ok {
		t.Fatal("renew with another token must fail")
	}
	if ok, err := repo.RenewLease(ctx, conv.ID, "018f3e1a-0000-7000-8000-0000000000bb", time.Minute); err != nil || !ok {
		t.Fatalf("renew = %v, %v", ok, err)
	}
	msgs := NewMessageRepo(d)
	if err := msgs.Append(ctx, &biz.Message{ID: "018f3e1a-0000-7000-8000-000000000011", ConversationID: conv.ID, Role: biz.RoleUser, Content: "x", CreateTime: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE assistant_conversation SET delete_time = now() - interval '8 days' WHERE id = $1", conv.ID); err != nil {
		t.Fatal(err)
	}
	fresh := &biz.Conversation{ID: "018f3e1a-0000-7000-8000-000000000012", UserID: conv.UserID, Title: "fresh", CreateTime: time.Now(), UpdateTime: time.Now()}
	if err := repo.Create(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	// 子代理会话随父会话一起软删。
	child := &biz.Conversation{ID: "018f3e1a-0000-7000-8000-000000000013", UserID: conv.UserID, ParentID: fresh.ID, Title: "child", CreateTime: time.Now(), UpdateTime: time.Now()}
	if err := repo.Create(ctx, child); err != nil {
		t.Fatal(err)
	}
	if got, err := repo.Get(ctx, child.ID, conv.UserID); err != nil || got.ParentID != fresh.ID {
		t.Fatalf("child Get = %+v, %v", got, err)
	}
	if err := repo.SoftDelete(ctx, fresh.ID, fresh.UserID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := repo.SoftDelete(ctx, fresh.ID, fresh.UserID, time.Now()); err == nil {
		t.Fatal("deleting twice must report not found")
	}
	if _, err := repo.Get(ctx, child.ID, conv.UserID); !errors.Is(err, biz.ErrConversationNotFound) {
		t.Fatalf("child of a deleted parent must be gone: %v", err)
	}
	if n, err := repo.PurgeDeleted(ctx, 7*24*time.Hour, 100); err != nil || n != 1 {
		t.Fatalf("PurgeDeleted = %d, %v", n, err)
	}
	var left, leftMsgs int
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM assistant_conversation WHERE id IN ($1, $2)", conv.ID, fresh.ID).Scan(&left); err != nil || left != 1 {
		t.Fatalf("conversations left = %d, %v (only the recently deleted one must remain)", left, err)
	}
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM assistant_message WHERE conversation_id = $1", conv.ID).Scan(&leftMsgs); err != nil || leftMsgs != 0 {
		t.Fatalf("messages of purged conversation left = %d, %v", leftMsgs, err)
	}
}

// 轮次度量：发起方只落不带语义的来源标识 origin_id（自主运行填、交互对话为空），不再写已停用的 agent_id；
// 反馈只有本人能评，别人或不存在的轮次按会话不存在处理。
func TestIntegration_TurnRepo(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE assistant_turn"); err != nil {
		t.Fatal(err)
	}
	const (
		conv      = "018f3e1a-0000-7000-8000-00000000c501"
		user      = "018f3e1a-0000-7000-8000-00000000c502"
		stranger  = "018f3e1a-0000-7000-8000-00000000c503"
		origin    = "018f3e1a-0000-7000-8000-00000000a501"
		agentTurn = "018f3e1a-0000-7000-8000-00000000d501"
		chatTurn  = "018f3e1a-0000-7000-8000-00000000d502"
	)
	repo := NewTurnRepo(d)
	if err := repo.Record(ctx, &biz.Turn{
		ID: agentTurn, ConversationID: conv, UserID: user, OriginID: origin, Kind: biz.TurnKindAgent, Model: "m1", Status: "completed",
		Steps: 3, PromptTokens: 100, CompletionToks: 20, Duration: 1500 * time.Millisecond, ToolCalls: 2, GuardBlocks: 1, VerifyStatus: "verified",
	}); err != nil {
		t.Fatal(err)
	}
	if err := repo.Record(ctx, &biz.Turn{ID: chatTurn, ConversationID: conv, UserID: user, Kind: biz.TurnKindChat, Status: "completed"}); err != nil {
		t.Fatal(err)
	}
	var (
		originID, legacy *string
		steps, duration  int
		verify           string
	)
	if err := d.Pool.QueryRow(ctx, "SELECT origin_id::text, agent_id::text, steps, duration_ms, verify_status FROM assistant_turn WHERE id = $1", agentTurn).
		Scan(&originID, &legacy, &steps, &duration, &verify); err != nil {
		t.Fatal(err)
	}
	if originID == nil || *originID != origin || legacy != nil || steps != 3 || duration != 1500 || verify != "verified" {
		t.Fatalf("agent turn row = origin %v, agent_id %v, steps %d, duration %d, verify %q", originID, legacy, steps, duration, verify)
	}
	if err := d.Pool.QueryRow(ctx, "SELECT origin_id::text FROM assistant_turn WHERE id = $1", chatTurn).Scan(&originID); err != nil || originID != nil {
		t.Fatalf("chat turn origin = %v, %v", originID, err)
	}
	if err := repo.Feedback(ctx, chatTurn, stranger, 1, "x"); !errors.Is(err, biz.ErrConversationNotFound) {
		t.Fatalf("feedback by another user error = %v", err)
	}
	if err := repo.Feedback(ctx, chatTurn, user, -1, "答非所问"); err != nil {
		t.Fatal(err)
	}
	var feedback int
	var note string
	if err := d.Pool.QueryRow(ctx, "SELECT feedback, feedback_note FROM assistant_turn WHERE id = $1", chatTurn).Scan(&feedback, &note); err != nil || feedback != -1 || note != "答非所问" {
		t.Fatalf("feedback = %d %q, %v", feedback, note, err)
	}
}
