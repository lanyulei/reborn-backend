package biz

import (
	"strings"
	"testing"
)

// 必填依赖缺了在构造时就报错，并一次说清缺了哪些；可选能力（Ext 里的）不要求。
func TestNewUsecase_RequiresDeps(t *testing.T) {
	t.Parallel()
	_, err := NewUsecase(Deps{Catalog: catalogStub{}, Store: storeStub{}})
	if err == nil || !strings.Contains(err.Error(), "Reader") || !strings.Contains(err.Error(), "Txs") || strings.Contains(err.Error(), "Catalog") {
		t.Fatalf("NewUsecase(partial deps) error = %v, want the missing ones listed", err)
	}
	if _, err := NewCatalogUsecase(CatalogDeps{}); err == nil || !strings.Contains(err.Error(), "Reader") {
		t.Fatalf("NewCatalogUsecase(no deps) error = %v", err)
	}
	// 类型化的 nil 同样算缺。
	var nilAccess *Access
	if _, err := NewUsecase(Deps{Access: nilAccess}); err == nil || !strings.Contains(err.Error(), "Access") {
		t.Fatalf("a typed nil must count as missing: %v", err)
	}
}

type (
	catalogStub struct{ CatalogReader }
	storeStub   struct{ TicketStore }
)
