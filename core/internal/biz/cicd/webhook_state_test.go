package biz

import (
	"context"
	"testing"
)

type webhookStateRepo struct {
	ApplicationRepo
	set map[string]string
}

func (r *webhookStateRepo) SetWebhookState(_ context.Context, id, state string) error {
	r.set[id] = state
	return nil
}

// 收到投递后，手动配置 / 创建失败 / 待创建的应用标为已连接；已连接的不重复写。
func TestMarkWebhookReceived(t *testing.T) {
	repo := &webhookStateRepo{set: map[string]string{}}
	apps := []*Application{
		{ID: "a", WebhookState: WebhookManual},
		{ID: "b", WebhookState: WebhookFailed},
		{ID: "c", WebhookState: WebhookPending},
		{ID: "d", WebhookState: WebhookOK},
	}
	markWebhookReceived(context.Background(), repo, apps)
	for _, id := range []string{"a", "b", "c"} {
		if repo.set[id] != WebhookOK {
			t.Errorf("app %s: state = %q, want %q", id, repo.set[id], WebhookOK)
		}
	}
	if _, ok := repo.set["d"]; ok {
		t.Error("app d is already ok and must not be written again")
	}
	for _, app := range apps {
		if app.WebhookState != WebhookOK {
			t.Errorf("app %s: in-memory state = %q", app.ID, app.WebhookState)
		}
	}
}
