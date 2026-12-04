package biz

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// contendedDocs 模拟别的实例抢先领走了某些文档的复审提醒：ClaimReviewNotice 对它们返回未领到。
type contendedDocs struct {
	*fakeDocumentRepo
	lost map[string]bool
}

func (c *contendedDocs) ClaimReviewNotice(ctx context.Context, id string, at time.Time) (bool, error) {
	if c.lost[id] {
		return false, nil
	}
	return c.fakeDocumentRepo.ClaimReviewNotice(ctx, id, at)
}

// rejectingNotices 对指定标题的事件报错（通知写不进去）。
type rejectingNotices struct {
	reviewNotices
	rejectTitle string
}

func (r *rejectingNotices) NotifyEvent(ctx context.Context, tx txrun.Tx, e biznotify.Notice) (*biznotify.Event, error) {
	if e.Title == r.rejectTitle {
		return nil, errors.New("rejected")
	}
	return r.reviewNotices.NotifyEvent(ctx, tx, e)
}

// 复审巡检先以条件更新领取再发通知：别的实例已领走的不发；通知写不进去则领取作废（下一轮再试）；领到并发出的
// 下一轮不再提醒；到期后再提醒一次。
func TestReviewPatrolClaimsBeforeNotifying(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)
	docs := newFakeDocumentRepo()
	mk := func(id, title string, reviewAt time.Time) {
		at := reviewAt
		docs.docs[id] = &Document{ID: id, SpaceID: "s1", Title: title, Status: DocStatusPublished, OwnerID: "u1", ReviewAt: &at}
	}
	mk("d1", "一", now.Add(3*24*time.Hour))
	mk("d2", "二", now.Add(2*24*time.Hour)) // 被别的实例领走
	mk("d3", "三", now.Add(24*time.Hour))   // 通知被拒
	notices := &rejectingNotices{rejectTitle: "知识文档即将到期复审：三"}
	uc := NewGovernanceUsecase(GovernanceDeps{
		Docs: &contendedDocs{fakeDocumentRepo: docs, lost: map[string]bool{"d2": true}}, Spaces: &fakeSpaceRepo{}, Txm: fakeTxm{},
		Notify: notices, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	uc.now = func() time.Time { return now }

	if n, err := uc.ReviewPatrol(ctx); err != nil || n != 1 || notices.n != 1 {
		t.Fatalf("ReviewPatrol() = %d, %v with %d notices; want only d1 notified", n, err, notices.n)
	}
	if docs.docs["d1"].ReviewNotifyTime == nil || docs.docs["d2"].ReviewNotifyTime != nil {
		t.Fatalf("d1 must be marked, d2 (claimed elsewhere) must be left alone: %v / %v", docs.docs["d1"].ReviewNotifyTime, docs.docs["d2"].ReviewNotifyTime)
	}
	// 内存桩不会回滚：d3 的通知被拒后领取仍在。真实仓储里领取随事务回滚；这里只核对它没有被计数、没有通知。
	// 第二轮：d1 已提醒过、d2 仍是别人的，什么都不发。
	notices.rejectTitle = ""
	docs.docs["d3"].ReviewNotifyTime = nil
	if n, err := uc.ReviewPatrol(ctx); err != nil || n != 1 || notices.n != 2 {
		t.Fatalf("second round = %d, %v with %d notices; want d3 retried only", n, err, notices.n)
	}
	// 到期之后再提醒一次：d1 与 d3 都已过了复审时间，各再提醒一次；d2 仍是别人的。
	uc.now = func() time.Time { return now.Add(4 * 24 * time.Hour) }
	if n, err := uc.ReviewPatrol(ctx); err != nil || n != 2 || notices.n != 4 {
		t.Fatalf("overdue round = %d, %v with %d notices; want d1 and d3 reminded again", n, err, notices.n)
	}
	if n, err := uc.ReviewPatrol(ctx); err != nil || n != 0 || notices.n != 4 {
		t.Fatalf("repeat overdue round = %d, %v with %d notices; want nothing (already reminded after the due date)", n, err, notices.n)
	}
}
