package telemetryplane

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/planeid"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

const testKey = "0123456789abcdef0123456789abcdef"

func newClient(t *testing.T, addr string) *Client {
	t.Helper()
	c, err := New(&conf.Telemetry{Addr: addr, InternalKey: testKey}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return c
}

// 未配置：不发请求，直接 503 TELEMETRY_PLANE_UNAVAILABLE。
func TestClientUnconfigured(t *testing.T) {
	t.Parallel()
	c := newClient(t, "")
	if c.Configured() {
		t.Fatal("client without addr must not be configured")
	}
	_, err := c.Call(context.Background(), tc.OpLogSearch, &tc.Envelope{})
	if !errors.Is(err, biz.ErrPlaneUnavailable) {
		t.Fatalf("want ErrPlaneUnavailable, got %v", err)
	}
	if _, err := c.Status(context.Background()); !errors.Is(err, biz.ErrPlaneUnavailable) {
		t.Fatalf("status: want ErrPlaneUnavailable, got %v", err)
	}
}

// 请求带着数据面验得过的 core 服务身份；成功体原样返回；错误体还原为同 reason、契约状态码的 kratos 错误。
func TestClientCallAndErrors(t *testing.T) {
	t.Parallel()
	keys, err := planeid.ParseKeyring(testKey)
	if err != nil {
		t.Fatal(err)
	}
	verifier := planeid.NewVerifier(keys)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var id planeid.Identity
		if err := verifier.Verify(r, &id); err != nil || id.Service != tc.ServiceCore {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":401,"reason":"TELEMETRY_IDENTITY_INVALID","message":"bad identity"}`))
			return
		}
		switch strings.TrimPrefix(r.URL.Path, tc.InternalPrefix) {
		case tc.OpLogSearch:
			_, _ = w.Write([]byte(`{"rows":[]}`))
		case tc.OpTraceSearch:
			// 状态码故意与契约不符：客户端按 reason 取契约里的状态码（429）。
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"code":500,"reason":"TELEMETRY_BUSY","message":"too many queries"}`))
		case tc.OpStatus:
			_, _ = w.Write([]byte(`{"kinds":{"loki":{"native":true}}}`))
		default:
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("<html>bad gateway</html>"))
		}
	}))
	defer srv.Close()
	c := newClient(t, srv.URL)

	raw, err := c.Call(context.Background(), tc.OpLogSearch, &tc.Envelope{DatasourceID: "x"})
	if err != nil || string(raw) != `{"rows":[]}` {
		t.Fatalf("call: %q, %v", raw, err)
	}

	_, err = c.Call(context.Background(), tc.OpTraceSearch, &tc.Envelope{})
	if ke := kerrors.FromError(err); ke.Reason != tc.ReasonBusy || ke.Code != http.StatusTooManyRequests || ke.Message != "too many queries" {
		t.Fatalf("plane error not restored: %v", err)
	}

	// 不是契约错误体（网关错误页）→ 数据面不可用。
	if _, err = c.Call(context.Background(), tc.OpLogFields, &tc.Envelope{}); !errors.Is(err, biz.ErrPlaneUnavailable) {
		t.Fatalf("want ErrPlaneUnavailable for a non-contract body, got %v", err)
	}

	st, err := c.Status(context.Background())
	if err != nil || !st.Kinds["loki"].Native {
		t.Fatalf("status: %+v, %v", st, err)
	}

	// ctx 已取消：原样返回 ctx.Err()，不包装成数据面不可用。
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = c.Call(ctx, tc.OpLogSearch, &tc.Envelope{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
}
