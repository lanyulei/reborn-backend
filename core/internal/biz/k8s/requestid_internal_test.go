package biz

import (
	"context"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/operator"
)

// 写请求带着操作审计中间件给的服务端请求 ID：容器审计用它（两边能互相找到）；没有时自己生成，每次不同。
func TestRequestID(t *testing.T) {
	t.Parallel()
	const server = "0198c0de-0000-7000-8000-000000000001"
	if got := requestID(operator.WithRequestID(context.Background(), server)); got != server {
		t.Fatalf("requestID() = %q, want the server request id", got)
	}
	a, b := requestID(context.Background()), requestID(context.Background())
	if a == "" || a == b {
		t.Fatalf("without a server request id each call must generate its own: %q %q", a, b)
	}
}
