//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// 吊销与进行中的轮换并发：轮换事务已经把旧行置为墓碑、插入了新令牌但还没提交时，吊销必须等它结束、
// 再把新令牌一并删掉。此前吊销的 DELETE 看不到那条未提交的新行，轮换一提交，新令牌就活了下来。
func TestIntegration_RefreshTokenRevokeWaitsForRotation(t *testing.T) {
	d := newIntegrationData(t)
	users := NewUserRepo(d)
	repo := NewRefreshTokenRepo(d)
	ctx := context.Background()

	user := newTestUser("018f3e1a-0002-7000-8000-0000000000a1", "race-user")
	if err := users.CreateUser(ctx, user); err != nil {
		t.Fatalf("CreateUser() error = %v", err)
	}
	for name, revoke := range map[string]func(familyID string) error{
		"by user":   func(string) error { return repo.DeleteByUser(ctx, user.ID) },
		"by family": func(familyID string) error { return repo.DeleteByFamily(ctx, familyID) },
	} {
		old := newRefreshToken(mustTestID(t), user.ID, "old-"+name, time.Hour)
		if err := repo.Save(ctx, old); err != nil {
			t.Fatalf("%s: Save() error = %v", name, err)
		}
		// 手工走到轮换的中途：取共享锁、旧行置墓碑、插入新行，先不提交。
		tx, err := d.Pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := lockUserSessions(ctx, tx, user.ID, false); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "UPDATE system_refresh_token SET rotated_at = now() WHERE id = $1", old.ID); err != nil {
			t.Fatal(err)
		}
		next := newRefreshToken(mustTestID(t), user.ID, "new-"+name, time.Hour)
		next.FamilyID = old.ID
		if err := insertRefreshToken(ctx, tx, next); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- revoke(old.ID) }()
		select {
		case err := <-done:
			_ = tx.Rollback(ctx)
			t.Fatalf("%s: the revocation finished while a rotation was in flight (err = %v)", name, err)
		case <-time.After(300 * time.Millisecond):
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s: revoke error = %v", name, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: the revocation did not finish after the rotation committed", name)
		}
		var left int
		if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM system_refresh_token WHERE user_id = $1", user.ID).Scan(&left); err != nil {
			t.Fatal(err)
		}
		if left != 0 {
			t.Fatalf("%s: %d refresh tokens survived the revocation", name, left)
		}
	}
	// 同一用户的两次轮换互不阻塞（共享锁）。
	a, err := d.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Rollback(ctx) }()
	b, err := d.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Rollback(ctx) }()
	short, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := lockUserSessions(short, a, user.ID, false); err != nil {
		t.Fatal(err)
	}
	if err := lockUserSessions(short, b, user.ID, false); err != nil {
		t.Fatalf("two rotations of one user must not block each other: %v", err)
	}
}

func mustTestID(t *testing.T) string {
	t.Helper()
	id, err := idgen.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}
