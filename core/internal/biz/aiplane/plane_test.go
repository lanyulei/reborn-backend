package aiplane

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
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

func (m memAccounts) Names(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

type memProfiles map[string]bool

func (m memProfiles) IsRegistered(_ context.Context, id string) (bool, error) { return m[id], nil }

type memMachine struct{ issued int }

func (m *memMachine) IssueMachineToken(_ context.Context, _ string, ttl time.Duration) (string, time.Time, error) {
	m.issued++
	return "tok", time.Now().Add(ttl), nil
}

type memAudit struct {
	seen    map[string]bool
	perUser map[string]int
}

func (a *memAudit) Issue(_ context.Context, rec MachineTokenRecord, perMinute int) (bool, error) {
	if a.seen[rec.RequestID] || a.perUser[rec.UserID] >= perMinute {
		return false, nil
	}
	a.seen[rec.RequestID] = true
	a.perUser[rec.UserID]++
	return true, nil
}

func (a *memAudit) Prune(context.Context, time.Duration, int) (int, error) { return 0, nil }

// 机器令牌：签发记录（审计）决定放行——重放与超限都不签；记录里带调用方与 Profile。
func TestPlaneUsecase_MachineTokenAudit(t *testing.T) {
	const bot = "018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b0a11"
	audit := &memAudit{seen: map[string]bool{}, perUser: map[string]int{}}
	machine := &memMachine{}
	uc := NewPlaneUsecase(&Deps{
		Accounts: memAccounts{acc: map[string]*Account{bot: {ID: bot, Username: "bot", Machine: true, Enabled: true}}},
		Profiles: memProfiles{bot: true}, Machine: machine, Tokens: audit, Logger: slog.New(slog.DiscardHandler),
	})
	ai := planeid.Identity{Service: aicontract.ServiceAI, RequestID: "r1"}
	if _, err := uc.MachineToken(context.Background(), ai, aicontract.MachineTokenRequest{UserID: bot, TTLSeconds: 60, ProfileID: "p1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := uc.MachineToken(context.Background(), ai, aicontract.MachineTokenRequest{UserID: bot, TTLSeconds: 60}); !errors.Is(err, ErrTooManyTokens) {
		t.Fatalf("replayed request id = %v", err)
	}
	if machine.issued != 1 {
		t.Fatalf("tokens issued = %d, want 1", machine.issued)
	}
	for i := range machineTokensPerMinute + 2 {
		id := planeid.Identity{Service: aicontract.ServiceAI, RequestID: "x" + string(rune('a'+i))}
		_, err := uc.MachineToken(context.Background(), id, aicontract.MachineTokenRequest{UserID: bot, TTLSeconds: 60})
		if i < machineTokensPerMinute-1 && err != nil {
			t.Fatalf("request %d = %v", i, err)
		}
		if i >= machineTokensPerMinute-1 && !errors.Is(err, ErrTooManyTokens) {
			t.Fatalf("request %d over the limit = %v", i, err)
		}
	}
	if _, err := uc.MachineToken(context.Background(), planeid.Identity{Service: aicontract.ServiceCore}, aicontract.MachineTokenRequest{UserID: bot, TTLSeconds: 60}); !errors.Is(err, ErrIdentity) {
		t.Fatalf("core identity must be rejected: %v", err)
	}
}
