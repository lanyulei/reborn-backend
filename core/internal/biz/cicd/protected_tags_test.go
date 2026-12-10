package biz

import (
	"context"
	"errors"
	"testing"
)

// 受保护标签规则只有项目管理档能改；不涉及这一项、或原样带回当前值的编辑不需要管理档。
func TestNormalizeProtectedTagsRequiresProjectAdmin(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	scopes, _ := newScopeGuard() // dev：p1 管理档、p2 开发档
	uc := &ApplicationUsecase{d: ApplicationDeps{Scopes: scopes}}
	cur := []string{"v*"}

	// 不涉及这一项：任何人都不受影响。
	if set, err := uc.normalizeProtectedTags(ctx, "dev", "p2", &ApplicationInput{}, &cur); set || err != nil {
		t.Fatalf("untouched: set = %v, err = %v", set, err)
	}
	// 原样带回当前值：不算修改。
	same := []string{" v* "}
	if set, err := uc.normalizeProtectedTags(ctx, "dev", "p2", &ApplicationInput{ProtectedTags: &same}, &cur); set || err != nil {
		t.Fatalf("unchanged value: set = %v, err = %v", set, err)
	}
	// 未配置的应用清空 = 没变化。
	if set, err := uc.normalizeProtectedTags(ctx, "dev", "p2", &ApplicationInput{ClearProtectedTags: true}, nil); set || err != nil {
		t.Fatalf("clearing an unconfigured rule: set = %v, err = %v", set, err)
	}
	// 开发档放宽 / 改写规则 → 拒绝。
	wide := []string{"*"}
	if _, err := uc.normalizeProtectedTags(ctx, "dev", "p2", &ApplicationInput{ProtectedTags: &wide}, &cur); !errors.Is(err, ErrForbidden) {
		t.Fatalf("developer widening the rule: err = %v, want ErrForbidden", err)
	}
	if _, err := uc.normalizeProtectedTags(ctx, "dev", "p2", &ApplicationInput{ClearProtectedTags: true}, &cur); !errors.Is(err, ErrForbidden) {
		t.Fatalf("developer resetting the rule: err = %v, want ErrForbidden", err)
	}
	// 管理档可以改；规整去重。
	in := &ApplicationInput{ProtectedTags: &[]string{"v*", " release-* ", "v*"}}
	set, err := uc.normalizeProtectedTags(ctx, "dev", "p1", in, nil)
	if err != nil || !set || len(*in.ProtectedTags) != 2 || (*in.ProtectedTags)[1] != "release-*" {
		t.Fatalf("admin sets the rule: set = %v, err = %v, tags = %v", set, err, *in.ProtectedTags)
	}
	// 非法通配。
	for _, bad := range []string{"", "-x", "a b"} {
		in := &ApplicationInput{ProtectedTags: &[]string{bad}}
		if _, err := uc.normalizeProtectedTags(ctx, "dev", "p1", in, nil); !errors.Is(err, ErrAppInvalid) {
			t.Fatalf("pattern %q: err = %v, want ErrAppInvalid", bad, err)
		}
	}
	both := &ApplicationInput{ProtectedTags: &wide, ClearProtectedTags: true}
	if _, err := uc.normalizeProtectedTags(ctx, "dev", "p1", both, nil); !errors.Is(err, ErrAppInvalid) {
		t.Fatalf("both set: err = %v, want ErrAppInvalid", err)
	}
}
