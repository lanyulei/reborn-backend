package biz

import (
	"context"
	"slices"
	"testing"
)

type holderRepoStub struct{ ids []string }

func (s holderRepoStub) ListActiveUserIDsByOperations(_ context.Context, _ []string, limit int) ([]string, error) {
	return s.ids[:min(len(s.ids), limit)], nil
}

type adminReaderStub struct{ ids []string }

func (s adminReaderStub) ListActiveAdminIDs(context.Context) ([]string, error) { return s.ids, nil }

func TestOperationHoldersUserIDs(t *testing.T) {
	ctx := context.Background()
	admins := adminReaderStub{ids: []string{"root1", "root2", "root3"}}
	// 有被授权的人：只返回他们，不带超级管理员。
	h := NewOperationHolders(holderRepoStub{ids: []string{"a", "b"}}, admins)
	if got, err := h.UserIDs(ctx, []string{"x.approve"}, 10); err != nil || !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("UserIDs() = %v, %v", got, err)
	}
	// 一个被授权的人都没有：退回超级管理员，并受 limit 约束。
	h = NewOperationHolders(holderRepoStub{}, admins)
	if got, err := h.UserIDs(ctx, []string{"x.approve"}, 2); err != nil || !slices.Equal(got, []string{"root1", "root2"}) {
		t.Fatalf("UserIDs() fallback = %v, %v", got, err)
	}
	// 没给权限码或 limit 不为正：空。
	if got, err := h.UserIDs(ctx, nil, 10); err != nil || got != nil {
		t.Fatalf("UserIDs(no operations) = %v, %v", got, err)
	}
}
