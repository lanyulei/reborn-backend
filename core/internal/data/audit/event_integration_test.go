//go:build integration

package data

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/audit"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 用例专用的模块码：audit_event 是各模块共用的表，这里只清理、只断言自己写的行，不 TRUNCATE。
const (
	itModule = "audit_it"
	itOther  = "audit_it_other"
)

var (
	itMod = auditevent.MustModule(itModule, "集成测试",
		[]auditevent.Object{{Type: "thing", Name: "东西"}, {Type: "part", Name: "部件"}},
		[]auditevent.Action{{Code: "create", Name: "新建"}, {Code: "update", Name: "修改"}, {Code: "delete", Name: "删除"}})
	itOtherMod = auditevent.MustModule(itOther, "集成测试二",
		[]auditevent.Object{{Type: "thing", Name: "东西"}}, []auditevent.Action{{Code: "create", Name: "新建"}})
)

func newIntegrationAuditData(t *testing.T) *basedata.Data {
	t.Helper()
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	clear := func() {
		if _, err := d.Pool.Exec(context.Background(), "DELETE FROM audit_event WHERE module IN ($1, $2)", itModule, itOther); err != nil {
			t.Errorf("clear audit events: %v", err)
		}
	}
	clear()
	t.Cleanup(clear)
	return d
}

const itOperator = "018f3e1a-0e00-7000-8000-0000000000a1"

// 经 kit/auditevent 写入（真实事务管理器）再由仓储读出：各列原样往返，操作人 / IP / 请求 ID 取自 ctx，时间取库时钟。
func TestIntegration_RecordAndList(t *testing.T) {
	d := newIntegrationAuditData(t)
	txs := basedata.NewTxManager(d)
	repo := NewEventRepo(d)
	ctx := operator.WithRequestID(operator.WithActor(operator.WithID(context.Background(), itOperator),
		operator.Actor{Name: "it_root", IP: "10.9.8.7"}), "it-req-1")

	record := func(ctx context.Context, m auditevent.Module, e auditevent.Entry) {
		t.Helper()
		if err := txs.WithinTx(ctx, func(tx txrun.Tx) error { return m.Record(ctx, tx, e) }); err != nil {
			t.Fatalf("record %s %s: %v", e.ObjectID, e.Action, err)
		}
	}
	record(ctx, itMod, auditevent.Entry{
		ObjectType: "thing", ObjectID: "t-1", ObjectName: "第一个", Scope: "grp-a", Action: "create", Summary: "建了第一个",
		Detail: map[string]any{"after": map[string]any{"name": "第一个", "password": "s3cret", "count": 3}},
	})
	record(ctx, itMod, auditevent.Entry{ObjectType: "part", ObjectID: "p-1", ObjectName: "100%_部件", Scope: "grp-a", Action: "update"})
	record(context.Background(), itMod, auditevent.Entry{ObjectType: "thing", ObjectID: "t-2", Scope: "grp-b", Action: "delete", RequestID: "task-7"})
	record(ctx, itOtherMod, auditevent.Entry{ObjectType: "thing", ObjectID: "t-1", Action: "create"})

	list := func(f biz.EventFilter) []*biz.Event {
		t.Helper()
		items, total, err := repo.ListEvents(context.Background(), f, 1, 50)
		if err != nil {
			t.Fatalf("ListEvents(%+v): %v", f, err)
		}
		if int(total) != len(items) {
			t.Fatalf("ListEvents(%+v): total = %d, items = %d", f, total, len(items))
		}
		return items
	}
	ids := func(items []*biz.Event) string {
		out := make([]string, 0, len(items))
		for _, e := range items {
			out = append(out, e.ObjectID)
		}
		return strings.Join(out, ",")
	}

	// 时间倒序（同一时刻按记录 ID 倒序：UUIDv7 随写入顺序递增）。
	all := list(biz.EventFilter{Module: itModule})
	if ids(all) != "t-2,p-1,t-1" {
		t.Fatalf("module filter / order = %s", ids(all))
	}
	first := all[2]
	if first.Module != itModule || first.ObjectType != "thing" || first.ObjectName != "第一个" || first.Scope != "grp-a" ||
		first.Action != "create" || first.Summary != "建了第一个" || first.OperatorID != itOperator || first.OperatorName != "it_root" ||
		first.ClientIP != "10.9.8.7" || first.RequestID != "it-req-1" || time.Since(first.CreateTime) > time.Minute {
		t.Fatalf("first event = %+v", first)
	}
	// 凭据类取值落库前已打码；其余内容原样。
	if strings.Contains(first.Detail, "s3cret") || !strings.Contains(first.Detail, `"password": "***"`) || !strings.Contains(first.Detail, `"count": 3`) {
		t.Fatalf("detail = %s", first.Detail)
	}
	// 后台任务的记录：没有操作人，请求 ID 用显式给的任务标识。
	if bg := all[0]; bg.OperatorID != "" || bg.OperatorName != "" || bg.ClientIP != "" || bg.RequestID != "task-7" || bg.Detail != "{}" {
		t.Fatalf("background event = %+v", bg)
	}

	for name, c := range map[string]struct {
		filter biz.EventFilter
		want   string
	}{
		"object type":         {biz.EventFilter{Module: itModule, ObjectType: "part"}, "p-1"},
		"object id":           {biz.EventFilter{Module: itModule, ObjectID: "t-1"}, "t-1"},
		"scope":               {biz.EventFilter{Module: itModule, Scope: "grp-a"}, "p-1,t-1"},
		"action":              {biz.EventFilter{Module: itModule, Action: "delete"}, "t-2"},
		"operator id":         {biz.EventFilter{Module: itModule, OperatorID: itOperator}, "p-1,t-1"},
		"operator name":       {biz.EventFilter{Module: itModule, Operator: "IT_ro"}, "p-1,t-1"},
		"keyword name":        {biz.EventFilter{Module: itModule, Keyword: "第一"}, "t-1"},
		"keyword summary":     {biz.EventFilter{Module: itModule, Keyword: "建了"}, "t-1"},
		"keyword is literal":  {biz.EventFilter{Module: itModule, Keyword: "100%_"}, "p-1"},
		"keyword no wildcard": {biz.EventFilter{Module: itModule, Keyword: "1__%"}, ""},
		"request id":          {biz.EventFilter{RequestID: "task-7"}, "t-2"},
		"no match":            {biz.EventFilter{Module: itModule, Action: "create", ObjectType: "part"}, ""},
	} {
		if got := ids(list(c.filter)); got != c.want {
			t.Errorf("%s: got %q, want %q", name, got, c.want)
		}
	}
	// 请求 ID 跨模块：同一次调用在两个模块里各留一条。
	if got := list(biz.EventFilter{RequestID: "it-req-1"}); len(got) != 3 {
		t.Errorf("request id across modules = %d events, want 3", len(got))
	}
	// 时间窗口。
	future, past := time.Now().Add(time.Hour), time.Now().Add(-time.Hour)
	if got := list(biz.EventFilter{Module: itModule, StartTime: &future}); len(got) != 0 {
		t.Errorf("start time in the future must match nothing, got %d", len(got))
	}
	if got := list(biz.EventFilter{Module: itModule, StartTime: &past, EndTime: &future}); len(got) != 3 {
		t.Errorf("time window = %d events, want 3", len(got))
	}
	// 分页：每页 2 条，第二页剩 1 条，总数不变。
	page2, total, err := repo.ListEvents(context.Background(), biz.EventFilter{Module: itModule}, 2, 2)
	if err != nil || total != 3 || ids(page2) != "t-1" {
		t.Fatalf("page 2 = %s, total = %d, err = %v", ids(page2), total, err)
	}
}

// 与业务同事务：事务回滚则记录不落库；提交后旁路写（RecordDetached）在请求已取消时照样落库。
func TestIntegration_RecordIsTransactional(t *testing.T) {
	d := newIntegrationAuditData(t)
	txs := basedata.NewTxManager(d)
	count := func() int {
		t.Helper()
		var n int
		if err := d.Pool.QueryRow(context.Background(), "SELECT count(*) FROM audit_event WHERE module = $1", itModule).Scan(&n); err != nil {
			t.Fatalf("count: %v", err)
		}
		return n
	}
	entry := auditevent.Entry{ObjectType: "thing", ObjectID: "tx-1", Action: "create"}
	boom := errors.New("business write failed")
	err := txs.WithinTx(context.Background(), func(tx txrun.Tx) error {
		if err := itMod.Record(context.Background(), tx, entry); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) || count() != 0 {
		t.Fatalf("rolled back transaction must leave no record: err = %v, rows = %d", err, count())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	itMod.RecordDetached(ctx, txs, entry)
	if count() != 1 {
		t.Fatalf("detached record must be written even when the request is cancelled, rows = %d", count())
	}
	// 超长的文本按列宽截断，不让留痕把业务事务带回滚。
	long := strings.Repeat("长", 600)
	if err := txs.WithinTx(context.Background(), func(tx txrun.Tx) error {
		return itMod.Record(context.Background(), tx, auditevent.Entry{
			ObjectType: "thing", ObjectID: long, ObjectName: long, Scope: long, Action: "update", Summary: long,
			OperatorName: long, ClientIP: long, RequestID: long,
		})
	}); err != nil {
		t.Fatalf("over-long values must be clipped, not rejected: %v", err)
	}
	if count() != 2 {
		t.Fatalf("rows = %d, want 2", count())
	}
}
