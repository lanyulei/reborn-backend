package biz

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// scopedCMDB 资源目录的替身：cards 是存在的资源，只有 prod 之外的环境对操作人可见。
type scopedCMDB struct {
	CMDB
	cards   map[string]*CICard
	lookups int
}

func (c *scopedCMDB) Cards(_ context.Context, ids []string) ([]*CICard, error) {
	c.lookups++
	var out []*CICard
	for _, id := range ids[:min(len(ids), MaxCardsPerLookup)] {
		if card, ok := c.cards[id]; ok {
			out = append(out, card)
		}
	}
	return out, nil
}

func (c *scopedCMDB) Viewer(context.Context, string) (func(modelCode, env string) bool, error) {
	return func(_, env string) bool { return env != "prod" }, nil
}

func ciID(n int) string { return fmt.Sprintf("0190a000-0000-7000-8000-%012d", n) }

// 新加的受影响资源必须存在且在操作人的数据范围内；不存在与无权同样拒绝；格式不对的不查库。
func TestCheckAffected(t *testing.T) {
	cmdb := &scopedCMDB{cards: map[string]*CICard{}}
	for i := range 450 {
		cmdb.cards[ciID(i)] = &CICard{ID: ciID(i), ModelCode: "host", Env: "test"}
	}
	cmdb.cards[ciID(900)] = &CICard{ID: ciID(900), ModelCode: "host", Env: "prod"}
	uc := &IncidentUsecase{d: &Deps{CMDB: cmdb}, now: time.Now}
	ctx := context.Background()

	if err := uc.checkAffected(ctx, "u1", nil); err != nil || cmdb.lookups != 0 {
		t.Fatalf("checkAffected(nothing added) = %v (lookups %d)", err, cmdb.lookups)
	}
	if err := uc.checkAffected(ctx, "u1", []string{ciID(1), ciID(2)}); err != nil {
		t.Fatalf("checkAffected(in scope) error = %v", err)
	}
	for name, ids := range map[string][]string{
		"outside the scope": {ciID(1), ciID(900)},
		"missing":           {ciID(1), ciID(999)},
		"malformed":         {"web-01"},
	} {
		if err := uc.checkAffected(ctx, "u1", ids); !errors.Is(err, ErrInvalid) {
			t.Errorf("checkAffected(%s) error = %v, want ErrInvalid", name, err)
		}
	}
	// 超过单次读取上限的要分批读，不能把「没读到」当成「不存在」。
	many := make([]string, 0, 450)
	for i := range 450 {
		many = append(many, ciID(i))
	}
	before := cmdb.lookups
	if err := uc.checkAffected(ctx, "u1", many); err != nil || cmdb.lookups-before != 3 {
		t.Fatalf("checkAffected(450 resources) = %v (lookups %d, want 3)", err, cmdb.lookups-before)
	}
}

func TestAddedTo(t *testing.T) {
	if got := addedTo([]string{"a", "b", "c"}, []string{"b"}); len(got) != 2 || got[0] != "a" || got[1] != "c" {
		t.Fatalf("addedTo() = %v", got)
	}
	if got := addedTo([]string{"a"}, []string{"a", "z"}); len(got) != 0 {
		t.Fatalf("addedTo(nothing new) = %v", got)
	}
}
