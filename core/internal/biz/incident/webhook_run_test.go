package biz

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

type webhookByID struct {
	WebhookRepo
	byID map[string]*Webhook
}

func (r webhookByID) Get(_ context.Context, id string) (*Webhook, error) {
	if w := r.byID[id]; w != nil {
		return w, nil
	}
	return nil, ErrWebhookNotFound
}

type claimOutbox struct {
	OutboxRepo
	items    []*OutboxItem
	finished map[string]int32
	notes    map[string]string
	retries  map[string]time.Duration
}

func (o *claimOutbox) Claim(context.Context, int, time.Duration) ([]*OutboxItem, error) {
	return o.items, nil
}

func (o *claimOutbox) Finish(_ context.Context, it *OutboxItem, status int32, note string) error {
	o.finished[it.ID], o.notes[it.ID] = status, note
	return nil
}

func (o *claimOutbox) Retry(_ context.Context, it *OutboxItem, backoff time.Duration, _ string) error {
	o.retries[it.ID] = backoff
	return nil
}

type plainCipher struct{ TokenCipher }

func (plainCipher) Open(sealed []byte) (string, error) { return string(sealed), nil }

type senderByURL struct {
	sent []string
	// fail URL → (retryable, err)
	fail map[string]struct {
		retryable bool
		err       error
	}
}

func (s *senderByURL) Send(_ context.Context, d WebhookDelivery) (bool, error) {
	s.sent = append(s.sent, d.URL)
	if f, ok := s.fail[d.URL]; ok {
		return f.retryable, f.err
	}
	return false, nil
}

// Webhook 出站：送达即完成；订阅已删除 / 停用、接收端明确拒绝、次数用尽直接丢弃；暂时性失败按退避重排；
// 同一轮里同一订阅只查一次。
func TestWebhookRun_OutcomesPerRow(t *testing.T) {
	t.Parallel()
	hooks := webhookByID{byID: map[string]*Webhook{
		"ok":   {ID: "ok", URL: "https://ok.example", Enabled: true},
		"off":  {ID: "off", URL: "https://off.example", Enabled: false},
		"flap": {ID: "flap", URL: "https://flap.example", Enabled: true, Secret: []byte("s3cr3t")},
		"nope": {ID: "nope", URL: "https://nope.example", Enabled: true},
	}}
	outbox := &claimOutbox{finished: map[string]int32{}, notes: map[string]string{}, retries: map[string]time.Duration{}, items: []*OutboxItem{
		{ID: "r1", WebhookID: "ok", Attempts: 1},
		{ID: "r2", WebhookID: "ok", Attempts: 1},
		{ID: "r3", WebhookID: "gone", Attempts: 1},
		{ID: "r4", WebhookID: "off", Attempts: 1},
		{ID: "r5", WebhookID: "flap", Attempts: 1},
		{ID: "r6", WebhookID: "flap", Attempts: outboxMaxAttempts},
		{ID: "r7", WebhookID: "nope", Attempts: 1},
	}}
	sender := &senderByURL{fail: map[string]struct {
		retryable bool
		err       error
	}{
		"https://flap.example": {true, errors.New("timeout")},
		"https://nope.example": {false, errors.New("410 gone")},
	}}
	uc := &WebhookUsecase{d: &CoreDeps{Outbox: outbox, Webhooks: hooks, Cipher: plainCipher{}, Sender: sender, Logger: testLogger()}, now: time.Now}

	n, err := uc.Run(context.Background())
	if err != nil || n != 7 {
		t.Fatalf("Run() = %d, %v; want all seven settled", n, err)
	}
	want := map[string]int32{"r1": OutboxDone, "r2": OutboxDone, "r3": OutboxDropped, "r4": OutboxDropped, "r6": OutboxDropped, "r7": OutboxDropped}
	for id, status := range want {
		if outbox.finished[id] != status {
			t.Errorf("%s finished with %d, want %d", id, outbox.finished[id], status)
		}
	}
	if outbox.notes["r3"] != "订阅已删除或停用" || outbox.notes["r7"] != "410 gone" || outbox.notes["r6"] != "timeout" {
		t.Errorf("drop reasons = %v", outbox.notes)
	}
	if _, ok := outbox.finished["r5"]; ok || outbox.retries["r5"] != outboxBackoffBase {
		t.Errorf("r5: finished %v, retry %s; want a retry after the base backoff", ok, outbox.retries["r5"])
	}
	// 订阅已删除 / 停用的行不发请求；每个真实地址各发一次（r5、r6 同一地址各一次）。
	slices.Sort(sender.sent)
	if !slices.Equal(sender.sent, []string{"https://flap.example", "https://flap.example", "https://nope.example", "https://ok.example", "https://ok.example"}) {
		t.Errorf("sent = %v", sender.sent)
	}
}
