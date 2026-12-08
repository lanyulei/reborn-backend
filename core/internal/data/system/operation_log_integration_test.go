//go:build integration

package data

import (
	"context"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// TestIntegration_OperationLogList 操作日志列表（dbx.Cond / dbx.Page 样板）：过滤（用户名模糊、用户 ID、
// 操作码前缀、对象、仅失败、时间范围含端点）、排序（create_time DESC, id DESC）与分页 total；
// 没有命中时 total=0 且不再查页数据。
func TestIntegration_OperationLogList(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE system_operation_log"); err != nil {
		t.Fatalf("truncate operation log: %v", err)
	}
	repo := NewOperationLogRepo(d, &AuditRetention{OperationLog: defaultLogRetention, LoginLog: defaultLogRetention})
	base := time.Date(2026, 11, 2, 9, 0, 0, 0, time.UTC)
	const alice, bob = "018f3e1a-0002-7000-8000-000000000001", "018f3e1a-0002-7000-8000-000000000002"
	logs := []*biz.OperationLog{
		{ID: "018f3e1a-00a0-7000-8000-000000000001", UserID: alice, Username: "alice", Operation: "/system.v1.UserService/CreateUser", Code: "c1", Title: "新建用户", Target: "u-1", IP: "10.0.0.1", Status: 0, Latency: 12 * time.Millisecond, Request: `{"a":1}`, CreateTime: base},
		{ID: "018f3e1a-00a0-7000-8000-000000000002", UserID: alice, Username: "alice", Operation: "/system.v1.UserService/UpdateUser", Code: "c2", Title: "更新用户", Target: "u-1", Status: 3, Reason: "permission denied", CreateTime: base.Add(time.Minute)},
		{ID: "018f3e1a-00a0-7000-8000-000000000003", UserID: bob, Username: "bob", Operation: "/system.v1.RoleService/CreateRole", Code: "c3", Title: "新建角色", Target: "r-1", Status: 0, CreateTime: base.Add(2 * time.Minute)},
		{ID: "018f3e1a-00a0-7000-8000-000000000004", Username: "anonymous", Operation: "/system.v1.AuthService/Login", Code: "c4", Title: "登录", Target: "", Status: 16, Reason: "wrong password", CreateTime: base.Add(3 * time.Minute)},
	}
	if err := repo.WriteOperationLogs(ctx, logs); err != nil {
		t.Fatalf("WriteOperationLogs() error = %v", err)
	}

	list := func(t *testing.T, f biz.OperationLogFilter, page, size int64) ([]*biz.OperationLog, int64) {
		t.Helper()
		items, total, err := repo.ListOperationLogs(ctx, f, page, size)
		if err != nil {
			t.Fatalf("ListOperationLogs(%+v) error = %v", f, err)
		}
		return items, total
	}

	t.Run("sorted desc with pagination and round-trip", func(t *testing.T) {
		items, total := list(t, biz.OperationLogFilter{}, 1, 3)
		if total != 4 || len(items) != 3 || items[0].ID != logs[3].ID || items[2].ID != logs[1].ID {
			t.Fatalf("page 1 = total %d, %d items (first %s)", total, len(items), items[0].ID)
		}
		page2, _ := list(t, biz.OperationLogFilter{}, 2, 3)
		if len(page2) != 1 || page2[0].ID != logs[0].ID {
			t.Fatalf("page 2 = %+v", page2)
		}
		got := page2[0]
		// request 是 jsonb：回读是规范化后的文本（`{"a": 1}`），按去空白比对。
		if got.UserID != alice || got.IP != "10.0.0.1" || got.Latency != 12*time.Millisecond || strings.ReplaceAll(got.Request, " ", "") != `{"a":1}` || got.ConversationID != "" {
			t.Errorf("round-trip mismatch: %+v", got)
		}
		// 可空列：匿名操作的 user_id / ip 为 NULL，回读为空串。
		anon, _ := list(t, biz.OperationLogFilter{Username: "anonym"}, 1, 10)
		if len(anon) != 1 || anon[0].UserID != "" || anon[0].IP != "" {
			t.Errorf("anonymous row = %+v", anon)
		}
	})

	t.Run("filters", func(t *testing.T) {
		if _, total := list(t, biz.OperationLogFilter{Username: "ali"}, 1, 10); total != 2 {
			t.Errorf("username filter total = %d, want 2", total)
		}
		if _, total := list(t, biz.OperationLogFilter{Username: "%"}, 1, 10); total != 0 {
			t.Errorf("LIKE metacharacter must be escaped, total = %d", total)
		}
		if _, total := list(t, biz.OperationLogFilter{UserID: bob}, 1, 10); total != 1 {
			t.Errorf("user id filter total = %d, want 1", total)
		}
		if _, total := list(t, biz.OperationLogFilter{Operation: "/system.v1.UserService/"}, 1, 10); total != 2 {
			t.Errorf("operation prefix total = %d, want 2", total)
		}
		if items, total := list(t, biz.OperationLogFilter{ID: logs[2].ID}, 1, 10); total != 1 || items[0].ID != logs[2].ID {
			t.Fatalf("filter by id: total = %d", total)
		}
		if _, total := list(t, biz.OperationLogFilter{Target: "r-1"}, 1, 10); total != 1 {
			t.Errorf("target filter total = %d, want 1", total)
		}
		failed, ok := true, false
		if _, total := list(t, biz.OperationLogFilter{Failed: &failed}, 1, 10); total != 2 {
			t.Errorf("failed filter total = %d, want 2", total)
		}
		if _, total := list(t, biz.OperationLogFilter{Failed: &ok}, 1, 10); total != 2 {
			t.Errorf("succeeded filter total = %d, want 2", total)
		}
		start, end := base.Add(time.Minute), base.Add(2*time.Minute)
		if _, total := list(t, biz.OperationLogFilter{StartTime: &start, EndTime: &end}, 1, 10); total != 2 {
			t.Errorf("time range (inclusive) total = %d, want 2", total)
		}
		items, total := list(t, biz.OperationLogFilter{Username: "nobody"}, 1, 10)
		if total != 0 || items != nil {
			t.Errorf("no match = (%d, %v), want (0, nil)", total, items)
		}
	})
}
