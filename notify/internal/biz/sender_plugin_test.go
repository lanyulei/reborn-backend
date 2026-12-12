package biz

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"
)

const chPlugin = "018f3e1a-0a01-7000-8000-000000000009"

// notReadySender 模拟插件渠道的适配器：本实例还没加载对应插件时报 ErrChannelNotReady。
type notReadySender struct {
	ready bool
	calls int
	sent  []RenderedMessage
}

func (s *notReadySender) Supports(string) bool { return true }

func (s *notReadySender) Send(_ context.Context, _ *Channel, msg RenderedMessage) (SendResult, error) {
	s.calls++
	if !s.ready {
		return SendResult{}, fmt.Errorf("%w: plugin slack_webhook: not found", ErrChannelNotReady)
	}
	s.sent = append(s.sent, msg)
	return SendResult{ProviderMsgID: "p-1"}, nil
}

func pluginSnapshot() *Snapshot {
	channels := append(testChannels(), &Channel{
		ID: chPlugin, BizID: "default", Type: ChannelTypePlugin, Name: "slack", Enabled: true,
		Plugin: &PluginChannelConfig{Plugin: "slack_webhook", Config: []byte(`{"channel":"#ops"}`)}, Secret: "hook-token",
	})
	tpl := &Template{ID: "t1", BizID: "default", EventType: "*", ChannelType: "*", Version: 2, Subject: "S:{{.Title}}", Body: "B:{{.Title}}", Enabled: true}
	return NewSnapshot(ConfigVersions{"notify_channel": 1}, channels, nil, nil, []*Template{tpl}, nil, time.Now())
}

// 适配器报「本实例发不了」：任务放回、不落账（不计尝试、不进死信）、不计入熔断；本实例暂时不再领这个渠道。
// 插件加载好之后照常发送。
func TestSenderUsecase_ChannelNotReadyIsDeferredNotFailed(t *testing.T) {
	t.Parallel()
	adapter := &notReadySender{}
	repo := &dispatchRepoStub{events: map[string]*Event{"e1": testEvent("e1", "a.b", 2)}}
	uc := NewSenderUsecase(repo, newTestCache(t, pluginSnapshot()), limiterStub{ok: true}, adapter, NewRenderer(), testLogger())

	// 连续多次都发不了：每次都是放回，一次都不落账；熔断不因此打开（否则后面的调用到不了适配器）。
	for i := range 12 {
		repo.claims = []*ClaimedDispatch{claimed(fmt.Sprintf("d%d", i), chPlugin)}
		uc.pausedMu.Lock()
		delete(uc.paused, chPlugin) // 模拟跳过期已过，任务又被领到
		uc.pausedMu.Unlock()
		if _, err := uc.SendOnce(context.Background(), 10); err != nil {
			t.Fatalf("SendOnce #%d: %v", i, err)
		}
	}
	if adapter.calls != 12 {
		t.Fatalf("adapter reached %d times, want 12 (the breaker must not open on not-ready results)", adapter.calls)
	}
	if len(repo.finished) != 0 {
		t.Fatalf("not-ready dispatches must not be finished (no attempt, no dead letter): %+v", repo.finished)
	}
	want := make([]time.Duration, 12)
	for i := range want {
		want[i] = releaseNotReadyDelay
	}
	if !reflect.DeepEqual(repo.released, want) {
		t.Fatalf("released = %v", repo.released)
	}
	// 放回之后本实例暂时跳过这个渠道。
	uc.pausedMu.Lock()
	until, paused := uc.paused[chPlugin]
	uc.pausedMu.Unlock()
	if !paused || time.Until(until) <= 0 || time.Until(until) > releaseNotReadyDelay {
		t.Fatalf("channel must be paused on this instance for about %v, got %v (paused=%v)", releaseNotReadyDelay, time.Until(until), paused)
	}

	// 插件加载好了：照常发送并落账。
	adapter.ready = true
	repo.claims, repo.released = []*ClaimedDispatch{claimed("d-ok", chPlugin)}, nil
	uc.pausedMu.Lock()
	delete(uc.paused, chPlugin)
	uc.pausedMu.Unlock()
	if _, err := uc.SendOnce(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if len(adapter.sent) != 1 || adapter.sent[0].Subject != "S:t-e1" || len(repo.finished) != 1 || !repo.finished[0].OK || len(repo.released) != 0 {
		t.Fatalf("sent=%+v finished=%+v released=%v", adapter.sent, repo.finished, repo.released)
	}
}

// 内置渠道的失败路径不受影响：普通的发送错误照旧落账（这里不是 ErrChannelNotReady）。
func TestSenderUsecase_OrdinaryErrorsStillFinish(t *testing.T) {
	t.Parallel()
	repo := &dispatchRepoStub{claims: []*ClaimedDispatch{claimed("d1", chEmail)}}
	adapter := &senderStub{err: fmt.Errorf("smtp 550"), retryable: false}
	uc := newSender(t, repo, limiterStub{ok: true}, adapter)
	if _, err := uc.SendOnce(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if len(repo.finished) != 1 || repo.finished[0].OK || repo.finished[0].Retryable || len(repo.released) != 0 {
		t.Fatalf("finished=%+v released=%v", repo.finished, repo.released)
	}
}

// 插件渠道的收件解析与群机器人同一口径：显式群标识 > 路由固定收件 > 订阅者的目标 > 隐含 "$bot"。
func TestResolveTargets_PluginChannel(t *testing.T) {
	t.Parallel()
	snap := pluginSnapshot()
	subs := []Subscriber{
		{UserID: "u1", Prefs: map[string]any{"plugin": "$group:ops"}},
		{UserID: "u2", Prefs: map[string]any{"plugin": true}},
		{UserID: "u3", Prefs: map[string]any{"email": true}},
	}
	for name, tc := range map[string]struct {
		route    *Route
		explicit *ExplicitRecipients
		want     []Target
	}{
		"implicit target": {&Route{ChannelIDs: []string{chPlugin}}, nil, []Target{{ChannelID: chPlugin, Recipient: "$bot"}}},
		"fixed": {
			&Route{ChannelIDs: []string{chPlugin}, Recipient: RouteRecipient{Fixed: []string{"#alerts", "#oncall"}, Subscription: true}}, nil,
			[]Target{{ChannelID: chPlugin, Recipient: "#alerts"}, {ChannelID: chPlugin, Recipient: "#oncall"}},
		},
		"subscription": {
			&Route{ChannelIDs: []string{chPlugin}, Recipient: RouteRecipient{Subscription: true}}, nil,
			[]Target{{ChannelID: chPlugin, Recipient: "$group:ops"}, {ChannelID: chPlugin, Recipient: "$bot"}},
		},
		"explicit group": {
			&Route{ChannelIDs: []string{chPlugin}, Recipient: RouteRecipient{Fixed: []string{"#alerts"}}},
			ClassifyRecipients([]string{"$group:incident", "a@example.com"}, nil),
			[]Target{{ChannelID: chPlugin, Recipient: "$group:incident"}},
		},
	} {
		if got := ResolveTargets(snap, tc.route, tc.explicit, subs); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: targets = %v, want %v", name, got, tc.want)
		}
	}
}
