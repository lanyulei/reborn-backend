package data

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 出站额度：全进程的在途请求满了，等不到额度的请求报 TELEMETRY_BUSY；ctx 在排队前就已到期的按 ctx 的错误返回
// （用例层归成超时），不会被误报成「数据面忙」。额度在响应体 Close 时归还。
func TestClientSlots(t *testing.T) {
	t.Parallel()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("x")) }))
	defer ts.Close()
	c := NewClient(netguard.Policy{}, nil)
	tgt := target(ts.URL)
	ctx := context.Background()

	var bodies []io.ReadCloser
	for range maxInFlight {
		_, body, err := c.Stream(ctx, tgt, Call{Path: "/"}, 1<<20, errors.New("too large"))
		if err != nil {
			t.Fatal(err)
		}
		bodies = append(bodies, body)
	}
	if c.InFlight() != maxInFlight {
		t.Fatalf("in flight = %d, want %d", c.InFlight(), maxInFlight)
	}
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if _, _, err := c.Do(short, tgt, Call{Path: "/"}); tc.ReasonOf(err) != tc.ReasonBusy {
		t.Fatalf("slots exhausted = %v, want TELEMETRY_BUSY", err)
	}
	expired, cancel2 := context.WithCancel(ctx)
	cancel2()
	if _, _, err := c.Do(expired, tgt, Call{Path: "/"}); !errors.Is(err, context.Canceled) || tc.ReasonOf(err) != "" {
		t.Fatalf("expired ctx = %v, want the ctx error", err)
	}
	for _, b := range bodies {
		_ = b.Close()
	}
	if c.InFlight() != 0 {
		t.Fatalf("in flight after Close = %d", c.InFlight())
	}
	if _, _, err := c.Do(ctx, tgt, Call{Path: "/"}); err != nil {
		t.Fatal(err)
	}
}

// Stream 的非 2xx：状态码与响应体都交给调用方（它自己归类），额度照常在 Close 时归还。
func TestClientStreamNon2xx(t *testing.T) {
	t.Parallel()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"errors":[{"code":500,"msg":"storage down"}]}`, http.StatusInternalServerError)
	}))
	defer ts.Close()
	c := NewClient(netguard.Policy{}, nil)
	status, body, err := c.Stream(context.Background(), target(ts.URL), Call{Path: "/api/traces/abc"}, 1<<20, errors.New("too large"))
	if err != nil || status != http.StatusInternalServerError {
		t.Fatalf("stream = %d, %v", status, err)
	}
	if snippet := ReadSnippet(body); !strings.Contains(string(snippet), "storage down") {
		t.Fatalf("snippet = %q", snippet)
	}
	_ = body.Close()
	if c.InFlight() != 0 {
		t.Fatalf("in flight after Close = %d", c.InFlight())
	}
	if tc.ReasonOf(StatusError(status, nil)) != tc.ReasonDatasourceUnreachable {
		t.Fatal("5xx must map to TELEMETRY_DATASOURCE_UNREACHABLE")
	}
}

// 传输层自己的超时（建连 / 握手 / 等响应头）是连接层面的失败、计入熔断；调用方的 ctx 到期则原样返回 ctx 的错误。
func TestTransportErrorTimeouts(t *testing.T) {
	t.Parallel()
	c := NewClient(netguard.Policy{}, nil)
	tgt := target("http://example.invalid")
	timeout := &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "i/o timeout", IsTimeout: true}}
	var te *tc.Error
	err := c.transportError(context.Background(), tgt, "example.invalid", timeout)
	if !errors.As(err, &te) || te.Reason != tc.ReasonQueryTimeout || !te.Connectivity {
		t.Fatalf("transport timeout = %#v", err)
	}
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	err = c.transportError(expired, tgt, "example.invalid", timeout)
	if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &te) {
		t.Fatalf("ctx deadline = %#v, want the ctx error without Connectivity", err)
	}
	// 普通连接失败：不可达且计入熔断；5xx 这类状态码错误不计。
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connect: connection refused")}
	if err := c.transportError(context.Background(), tgt, "h", refused); !errors.As(err, &te) || !te.Connectivity {
		t.Fatalf("refused = %#v", err)
	}
	if err := StatusError(http.StatusBadGateway, nil); !errors.As(err, &te) || te.Connectivity {
		t.Fatalf("5xx must not count as connectivity: %#v", err)
	}
}
