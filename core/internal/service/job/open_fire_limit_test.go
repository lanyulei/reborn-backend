package service

import (
	"errors"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/job"
)

// 开放触发接口按来源限量：认证失败计数，达到上限后同一来源一律 429；别的来源与取不到来源的不受影响；
// 认证之外的错误不计数。
func TestOpenFire_SourceFailureWindow(t *testing.T) {
	t.Parallel()
	s := NewTriggerService(nil)
	unauthorized := func() (*biz.TriggerFire, error) { return nil, biz.ErrTriggerUnauthorized }
	for i := range openFireMaxFailuresPerMinute {
		if _, err := s.limitOpenFire("203.0.113.9", unauthorized); !errors.Is(err, biz.ErrTriggerUnauthorized) {
			t.Fatalf("failure %d: error = %v, want unauthorized passed through", i+1, err)
		}
	}
	if _, err := s.limitOpenFire("203.0.113.9", unauthorized); !errors.Is(err, ErrOpenFireThrottled) {
		t.Fatalf("after the limit: error = %v, want throttled", err)
	}
	if _, err := s.limitOpenFire("198.51.100.7", func() (*biz.TriggerFire, error) { return nil, biz.ErrTriggerDisabled }); !errors.Is(err, biz.ErrTriggerDisabled) {
		t.Fatalf("another source: error = %v, want its own error", err)
	}
	for range openFireMaxFailuresPerMinute + 1 {
		if _, err := s.limitOpenFire("", unauthorized); !errors.Is(err, biz.ErrTriggerUnauthorized) {
			t.Fatal("an unknown source is never throttled")
		}
	}
}
