package biz

import (
	"context"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
)

type readerStub struct {
	filter         EventFilter
	page, pageSize int64
}

func (r *readerStub) ListEvents(_ context.Context, filter EventFilter, page, pageSize int64) ([]*Event, int64, error) {
	r.filter, r.page, r.pageSize = filter, page, pageSize
	return []*Event{{ID: "e1"}}, 1, nil
}

func module(code string) auditevent.Module {
	return auditevent.MustModule(code, code+" 名称",
		[]auditevent.Object{{Type: "thing", Name: "东西"}}, []auditevent.Action{{Code: "create", Name: "新建"}})
}

func TestNewEventUsecaseSortsAndRejectsDuplicates(t *testing.T) {
	t.Parallel()
	input := Modules{module("plugin"), module("cmdb"), module("system")}
	uc, err := NewEventUsecase(&readerStub{}, input)
	if err != nil {
		t.Fatalf("NewEventUsecase: %v", err)
	}
	got := uc.Modules()
	if len(got) != 3 || got[0].Code() != "cmdb" || got[1].Code() != "plugin" || got[2].Code() != "system" {
		t.Fatalf("modules not sorted by code: %v %v %v", got[0].Code(), got[1].Code(), got[2].Code())
	}
	if input[0].Code() != "plugin" {
		t.Fatal("input slice must not be reordered")
	}
	// 返回的是副本：改它不影响用例里的清单。
	got[0] = module("zzz")
	if uc.Modules()[0].Code() != "cmdb" {
		t.Fatal("Modules must return a copy")
	}
	if _, err := NewEventUsecase(&readerStub{}, Modules{module("cmdb"), module("cmdb")}); err == nil {
		t.Fatal("duplicate module code must be rejected")
	}
	if _, err := NewEventUsecase(&readerStub{}, Modules{auditevent.Module{}}); err == nil {
		t.Fatal("zero module must be rejected")
	}
}

func TestEventUsecaseListNormalizesPaging(t *testing.T) {
	t.Parallel()
	reader := &readerStub{}
	uc, err := NewEventUsecase(reader, Modules{module("cmdb")})
	if err != nil {
		t.Fatalf("NewEventUsecase: %v", err)
	}
	items, total, err := uc.List(context.Background(), EventFilter{Module: "cmdb"}, 0, 100000)
	if err != nil || total != 1 || len(items) != 1 {
		t.Fatalf("List = %v, %d, %v", items, total, err)
	}
	if reader.page != 1 || reader.pageSize < 1 || reader.pageSize > 100 || reader.filter.Module != "cmdb" {
		t.Fatalf("paging not normalized: page=%d size=%d filter=%+v", reader.page, reader.pageSize, reader.filter)
	}
}
