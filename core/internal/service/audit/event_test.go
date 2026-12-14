package service

import (
	"context"
	"testing"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/audit/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/audit"
	"github.com/lanyulei/reborn/backend/kit/auditevent"

	"google.golang.org/protobuf/types/known/timestamppb"
)

type readerStub struct {
	filter biz.EventFilter
	events []*biz.Event
}

func (r *readerStub) ListEvents(_ context.Context, filter biz.EventFilter, _, _ int64) ([]*biz.Event, int64, error) {
	r.filter = filter
	return r.events, int64(len(r.events)), nil
}

func newService(t *testing.T, reader *readerStub) *AuditEventService {
	t.Helper()
	uc, err := biz.NewEventUsecase(reader, biz.Modules{
		auditevent.MustModule("system", "系统管理",
			[]auditevent.Object{{Type: "user", Name: "用户"}, {Type: "role", Name: "角色"}},
			[]auditevent.Action{{Code: "create", Name: "新建"}}),
		auditevent.MustModule("cmdb", "资源管理",
			[]auditevent.Object{{Type: "model", Name: "模型"}},
			[]auditevent.Action{{Code: "update", Name: "修改"}, {Code: "delete", Name: "删除"}}),
	})
	if err != nil {
		t.Fatalf("NewEventUsecase: %v", err)
	}
	return NewAuditEventService(uc)
}

func TestListEventsMapsFilterAndRows(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	reader := &readerStub{events: []*biz.Event{
		{
			ID: "e1", Module: "system", ObjectType: "user", ObjectID: "u1", ObjectName: "alice", Scope: "s", Action: "create",
			Summary: "建了用户", Detail: `{"after":{"username":"alice","is_admin":false}}`, OperatorID: "op1", OperatorName: "root",
			ClientIP: "10.0.0.1", RequestID: "req-1", CreateTime: at,
		},
		{ID: "e2", Module: "cmdb", ObjectType: "model", ObjectID: "host", Action: "update", Detail: "not json"},
		{ID: "e3", Module: "cmdb", ObjectType: "model", ObjectID: "host", Action: "delete"},
	}}
	svc := newService(t, reader)
	module, keyword, operatorName := "system", "ali", "ro"
	start, end := at.Add(-time.Hour), at.Add(time.Hour)
	resp, err := svc.ListEvents(context.Background(), &v1.ListEventsRequest{
		Page: 1, PageSize: 20, Module: &module, Keyword: &keyword, Operator: &operatorName,
		StartTime: timestamppb.New(start), EndTime: timestamppb.New(end),
	})
	if err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	f := reader.filter
	if f.Module != "system" || f.Keyword != "ali" || f.Operator != "ro" || f.StartTime == nil || !f.StartTime.Equal(start) ||
		f.EndTime == nil || !f.EndTime.Equal(end) || f.ObjectID != "" || f.RequestID != "" {
		t.Fatalf("filter = %+v", f)
	}
	if resp.GetTotal() != 3 || len(resp.GetItems()) != 3 {
		t.Fatalf("total = %d, items = %d", resp.GetTotal(), len(resp.GetItems()))
	}
	first := resp.GetItems()[0]
	if first.GetId() != "e1" || first.GetObjectName() != "alice" || first.GetScope() != "s" || first.GetSummary() != "建了用户" ||
		first.GetOperatorId() != "op1" || first.GetOperatorName() != "root" || first.GetClientIp() != "10.0.0.1" ||
		first.GetRequestId() != "req-1" || !first.GetCreateTime().AsTime().Equal(at) {
		t.Fatalf("first item = %v", first)
	}
	after := first.GetDetail().GetFields()["after"].GetStructValue().GetFields()
	if after["username"].GetStringValue() != "alice" || after["is_admin"].GetBoolValue() {
		t.Fatalf("detail = %v", first.GetDetail())
	}
	// 坏的 / 空的明细给空对象，不拖垮整页。
	for _, item := range resp.GetItems()[1:] {
		if item.GetDetail() == nil || len(item.GetDetail().GetFields()) != 0 {
			t.Fatalf("item %s detail = %v, want empty object", item.GetId(), item.GetDetail())
		}
	}
}

func TestListModules(t *testing.T) {
	t.Parallel()
	resp, err := newService(t, &readerStub{}).ListModules(context.Background(), &v1.ListModulesRequest{})
	if err != nil {
		t.Fatalf("ListModules: %v", err)
	}
	items := resp.GetItems()
	if len(items) != 2 || items[0].GetCode() != "cmdb" || items[1].GetCode() != "system" {
		t.Fatalf("modules = %v", items)
	}
	sys := items[1]
	if sys.GetName() != "系统管理" || len(sys.GetObjects()) != 2 || sys.GetObjects()[1].GetType() != "role" || sys.GetObjects()[1].GetName() != "角色" ||
		len(sys.GetActions()) != 1 || sys.GetActions()[0].GetCode() != "create" || sys.GetActions()[0].GetName() != "新建" {
		t.Fatalf("system module = %v", sys)
	}
}
