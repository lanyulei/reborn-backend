package service

import (
	"errors"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
)

// 开放接口按来源限量：令牌无效计数，达到上限后同一来源一律 429；成功与别的错误不计数；别的来源不受影响。
func TestOpenService_SourceFailureWindow(t *testing.T) {
	t.Parallel()
	s := NewOpenService(nil)
	unauthorized := func() (*biz.Instance, error) { return nil, biz.ErrClientUnauthorized }
	for i := range openMaxFailuresPerMinute {
		if _, err := s.guardFrom("203.0.113.9", unauthorized); !errors.Is(err, biz.ErrClientUnauthorized) {
			t.Fatalf("failure %d: error = %v", i+1, err)
		}
	}
	if _, err := s.guardFrom("203.0.113.9", unauthorized); !errors.Is(err, ErrOpenThrottled) {
		t.Fatalf("after the limit: error = %v, want throttled", err)
	}
	if out, err := s.guardFrom("198.51.100.7", func() (*biz.Instance, error) { return &biz.Instance{ID: "i1"}, nil }); err != nil || out.GetInstance().GetId() != "i1" {
		t.Fatalf("another source: %v, %v", out, err)
	}
	// 业务错误（非认证）不计数：同一来源连错许多次仍放行。
	for range openMaxFailuresPerMinute + 1 {
		if _, err := s.guardFrom("198.51.100.7", func() (*biz.Instance, error) { return nil, biz.ErrInstanceNotFound }); !errors.Is(err, biz.ErrInstanceNotFound) {
			t.Fatalf("business errors must not count: %v", err)
		}
	}
}
