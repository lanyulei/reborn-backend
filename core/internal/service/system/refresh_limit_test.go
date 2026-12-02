package service

import (
	"errors"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// 刷新令牌按来源限量：无效 / 过期令牌计数，达到上限后同一来源一律 429；成功不计数；别的来源不受影响。
func TestAuthService_RefreshFailureWindow(t *testing.T) {
	t.Parallel()
	s := NewAuthService(nil, nil, nil, nil)
	invalid := func() (*biz.TokenPair, error) { return nil, biz.ErrTokenInvalid }
	for i := range refreshMaxFailuresPerMinute {
		var err error
		if i%2 == 0 {
			_, err = s.refresh("203.0.113.9", invalid)
		} else {
			_, err = s.refresh("203.0.113.9", func() (*biz.TokenPair, error) { return nil, biz.ErrTokenExpired })
		}
		if err == nil || errors.Is(err, biz.ErrLoginThrottled) {
			t.Fatalf("failure %d: error = %v, want the token error passed through", i+1, err)
		}
	}
	if _, err := s.refresh("203.0.113.9", invalid); !errors.Is(err, biz.ErrLoginThrottled) {
		t.Fatalf("after the limit: error = %v, want throttled", err)
	}
	if pair, err := s.refresh("198.51.100.7", func() (*biz.TokenPair, error) { return &biz.TokenPair{AccessToken: "a"}, nil }); err != nil || pair.AccessToken != "a" {
		t.Fatalf("another source: %v, %v", pair, err)
	}
}
