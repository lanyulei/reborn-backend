package aiplane

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"
)

type stubPlane struct {
	configured bool
	status     *aicontract.PlaneStatus
	statusErr  error
	statusHits int
}

func (p *stubPlane) Configured() bool { return p.configured }
func (p *stubPlane) Call(context.Context, planeid.Identity, string, *aicontract.Envelope) (json.RawMessage, error) {
	return nil, errors.New("not used")
}

func (p *stubPlane) Stream(context.Context, planeid.Identity, string, *aicontract.Envelope) (io.ReadCloser, error) {
	return nil, errors.New("not used")
}

func (p *stubPlane) Complete(context.Context, planeid.Identity, aicontract.CompleteRequest) (*aicontract.CompleteResponse, error) {
	return &aicontract.CompleteResponse{Text: "ok"}, nil
}

func (p *stubPlane) Status(context.Context, planeid.Identity) (*aicontract.PlaneStatus, error) {
	p.statusHits++
	return p.status, p.statusErr
}

// Available：未配置恒 false；状态按 TTL 缓存；探测失败沿用上一次成功的结果，从未成功过则不可用。
func TestCompleter_Available(t *testing.T) {
	plane := &stubPlane{}
	c := NewCompleter(plane)
	now := time.Now()
	c.now = func() time.Time { return now }
	if c.Available() || plane.statusHits != 0 {
		t.Fatal("unconfigured plane must be unavailable without probing")
	}
	plane.configured = true
	plane.status = &aicontract.PlaneStatus{ModelEnabled: false}
	if c.Available() {
		t.Fatal("model disabled must be unavailable")
	}
	plane.status = &aicontract.PlaneStatus{ModelEnabled: true}
	if c.Available() || plane.statusHits != 1 {
		t.Fatalf("status must be cached within ttl: hits = %d", plane.statusHits)
	}
	now = now.Add(statusTTL + time.Second)
	if !c.Available() || plane.statusHits != 2 {
		t.Fatalf("expired status must be re-probed: hits = %d", plane.statusHits)
	}
	now = now.Add(statusTTL + time.Second)
	plane.statusErr = errors.New("down")
	if !c.Available() {
		t.Fatal("a probe failure must keep the last known good status")
	}
	now = now.Add(time.Second)
	if c.Available(); plane.statusHits != 3 {
		t.Fatalf("failures are cached for statusFailTTL: hits = %d", plane.statusHits)
	}
	fresh := NewCompleter(&stubPlane{configured: true, statusErr: errors.New("down")})
	if fresh.Available() {
		t.Fatal("never-probed plane with a failing status must be unavailable")
	}
}

type memAccounts struct{ acc map[string]*Account }

func (m memAccounts) Describe(_ context.Context, id string) (*Account, error) { return m.acc[id], nil }
