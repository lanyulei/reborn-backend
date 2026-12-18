package biz_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
)

// 假的访问密钥 ID：不是任何云上的真实密钥。
const (
	auditReadKey  = "TESTREADKEY000001"
	auditWriteKey = "TESTWRITEKEY00002"
	auditRunID    = "018f0000-0000-7000-8000-00000000b001"
	auditRun2ID   = "018f0000-0000-7000-8000-00000000b002"
)

var auditNow = time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

type auditFixture struct {
	store *biztest.AuditStore
	uc    *biz.AuditUsecase
}

// newAuditFixture 一个阿里云账号、一个地域；水位线在 5 分钟前。
func newAuditFixture(t *testing.T) *auditFixture {
	t.Helper()
	cipher := biztest.NewCipher()
	seal := func(s string) []byte {
		out, err := cipher.Seal(s)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	store := biztest.NewAuditStore()
	store.Targets_ = []biz.AuditTarget{{
		AccountID: accountID, Provider: "alicloud", Region: "cn-hangzhou",
		ReadEnv:    seal(fmt.Sprintf(`{"ALICLOUD_ACCESS_KEY":%q,"ALICLOUD_SECRET_KEY":"read-secret"}`, auditReadKey)),
		WriteEnv:   seal(fmt.Sprintf(`{"ALICLOUD_ACCESS_KEY":%q,"ALICLOUD_SECRET_KEY":"write-secret"}`, auditWriteKey)),
		Identities: []byte(`[{"match":"name","value":"backup-bot"},{"match":"principal","value":"300000000000000001"}]`),
		Cursor:     auditNow.Add(-5 * time.Minute), Now: auditNow,
	}}
	uc := biz.NewAuditUsecase(store, store, store, cipher, slog.New(slog.NewTextHandler(io.Discard, nil)))
	uc.WithOptions(biz.AuditOptions{Retention: time.Hour, Pace: time.Millisecond})
	return &auditFixture{store: store, uc: uc}
}

func auditEvent(id, name, resource string, mod func(*biz.CloudEvent)) biz.CloudEvent {
	ev := biz.CloudEvent{
		ID: id, Name: name, Service: "Ecs", Region: "cn-hangzhou", Time: auditNow.Add(-3 * time.Minute),
		Resources: []biz.CloudResource{{Type: "ACS::ECS::Instance", ID: resource}},
		ActorType: "ram-user", ActorID: "200000000000000001", ActorName: "alice", AccessKeyID: "TESTHUMANKEY00003",
		SourceIP: "203.0.113.7", RequestID: "req-" + id,
	}
	if mod != nil {
		mod(&ev)
	}
	return ev
}

func TestAuditPullClassifies(t *testing.T) {
	f := newAuditFixture(t)
	f.store.Managed_["i-managed"] = stackID
	f.store.Spans = []biz.RunSpan{{ID: auditRunID, Start: auditNow.Add(-10 * time.Minute)}}
	f.store.Pages = []biztest.AuditPage{{Events: []biz.CloudEvent{
		// 人改了受管资源 → 入库，带栈。
		auditEvent("e1", "ModifyInstanceAttribute", "i-managed", nil),
		// 人改了不受管的资源 → 不入库。
		auditEvent("e2", "ModifyInstanceAttribute", "i-other", nil),
		// 平台（写凭据的访问密钥）改了受管资源 → 不入库。
		auditEvent("e3", "ModifyInstanceAttribute", "i-managed", func(e *biz.CloudEvent) { e.AccessKeyID = auditWriteKey }),
		// 平台创建了一个还不在状态里的资源 → 入库，不带栈，带运行（那个时刻只有一个执行）。
		auditEvent("e4", "RunInstances", "i-new", func(e *biz.CloudEvent) { e.AccessKeyID = auditWriteKey }),
		// 平台对不受管的资源做了非创建类的写操作 → 不入库。
		auditEvent("e5", "DeleteInstance", "i-gone", func(e *biz.CloudEvent) { e.AccessKeyID = auditWriteKey }),
		// 云服务自身 → 入库，归为服务。
		auditEvent("e6", "RenewInstance", "i-managed", func(e *biz.CloudEvent) { e.ServiceActor, e.AccessKeyID = true, "" }),
		// 登记的自动化身份（按名字、按身份标识）→ 入库，归为自动化。
		auditEvent("e7", "CreateSnapshot", "i-managed", func(e *biz.CloudEvent) { e.ActorName = "backup-bot" }),
		auditEvent("e8", "ModifyInstanceSpec", "i-managed", func(e *biz.CloudEvent) { e.ActorID, e.ActorName = "300000000000000001", "" }),
		// 没有事件标识、没有资源标识的事件 → 丢弃。
		auditEvent("", "ModifyInstanceAttribute", "i-managed", nil),
		auditEvent("e9", "ModifyInstanceAttribute", "", nil),
	}}}
	n, err := f.uc.Pull(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("pull = %d, %v", n, err)
	}
	if len(f.store.Saved) != 1 || len(f.store.Failed) != 0 {
		t.Fatalf("saved %d failed %v", len(f.store.Saved), f.store.Failed)
	}
	got := map[string]biz.AuditRow{}
	for _, r := range f.store.Saved[0].Rows {
		got[r.EventID] = r
	}
	if len(got) != 5 {
		t.Fatalf("stored events: %v", got)
	}
	for id, want := range map[string]struct{ kind, stack, run string }{
		"e1": {provisioncontract.ActorHuman, stackID, ""},
		"e4": {provisioncontract.ActorPlatform, "", auditRunID},
		"e6": {provisioncontract.ActorService, stackID, ""},
		"e7": {provisioncontract.ActorAutomation, stackID, ""},
		"e8": {provisioncontract.ActorAutomation, stackID, ""},
	} {
		r, ok := got[id]
		if !ok || r.ActorKind != want.kind || r.StackID != want.stack || r.RunID != want.run {
			t.Errorf("%s: %+v, want %+v", id, r, want)
		}
	}
	// 访问密钥只留打码后的形式；请求参数不入库。
	if r := got["e1"]; r.AccessKey != "TEST****0003" || strings.Contains(string(r.Detail), "TESTHUMANKEY") || r.SourceIP != "203.0.113.7" {
		t.Errorf("e1 row: %+v %s", r, r.Detail)
	}
	// 查询用只读凭据，时间窗 = [水位线 - 回看, 现在 - 沉淀)，水位线推进到窗口末端。
	q := f.store.Queries[0]
	if q.KeyID != auditReadKey || q.Secret != "read-secret" || q.Kind != provisioncontract.STSAliyun || q.Region != "cn-hangzhou" {
		t.Errorf("query credentials: %+v", q)
	}
	if !q.From.Equal(auditNow.Add(-15*time.Minute)) || !q.To.Equal(auditNow.Add(-time.Minute)) || !f.store.Saved[0].Cursor.Equal(q.To) {
		t.Errorf("window %v ~ %v, cursor %v", q.From, q.To, f.store.Saved[0].Cursor)
	}
}

// 会话名谁都可以起：只有对得上这个账号在那个时刻的一次执行才算平台身份。
func TestAuditSessionNameMustMatchARun(t *testing.T) {
	f := newAuditFixture(t)
	f.store.Managed_["i-managed"] = stackID
	f.store.Spans = []biz.RunSpan{
		{ID: auditRunID, Start: auditNow.Add(-10 * time.Minute)},
		{ID: auditRun2ID, Start: auditNow.Add(-2 * time.Hour), End: auditNow.Add(-time.Hour)},
	}
	session := func(run string) func(*biz.CloudEvent) {
		return func(e *biz.CloudEvent) {
			e.ActorType, e.AccessKeyID, e.Session = "assumed-role", "STS.TESTTEMPKEY0004", provisioncontract.STSSessionName(run)
		}
	}
	f.store.Pages = []biztest.AuditPage{{Events: []biz.CloudEvent{
		auditEvent("ok", "ModifyInstanceAttribute", "i-managed", session(auditRunID)),
		auditEvent("new", "CreateDisk", "d-new", session(auditRunID)),
		// 运行存在，但事件发生时它早已结束。
		auditEvent("late", "ModifyInstanceAttribute", "i-managed", session(auditRun2ID)),
		// 根本没有这次运行。
		auditEvent("fake", "ModifyInstanceAttribute", "i-managed", session("018f0000-0000-7000-8000-00000000ffff")),
	}}}
	if _, err := f.uc.Pull(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := map[string]biz.AuditRow{}
	for _, r := range f.store.Saved[0].Rows {
		got[r.EventID] = r
	}
	if _, stored := got["ok"]; stored {
		t.Error("a write by the platform's own run must not be stored")
	}
	if r := got["new"]; r.ActorKind != provisioncontract.ActorPlatform || r.RunID != auditRunID {
		t.Errorf("platform create: %+v", r)
	}
	for _, id := range []string{"late", "fake"} {
		if r, ok := got[id]; !ok || r.ActorKind != provisioncontract.ActorHuman || r.StackID != stackID {
			t.Errorf("%s must be treated as a human write: %+v", id, r)
		}
	}
}

// 长期密钥、同一时刻有两个执行：是平台身份，但不知道是哪次运行。
func TestAuditPlatformKeyAmbiguousRun(t *testing.T) {
	f := newAuditFixture(t)
	f.store.Spans = []biz.RunSpan{{ID: auditRunID, Start: auditNow.Add(-10 * time.Minute)}, {ID: auditRun2ID, Start: auditNow.Add(-8 * time.Minute)}}
	f.store.Pages = []biztest.AuditPage{{Events: []biz.CloudEvent{
		auditEvent("e1", "CreateVpc", "vpc-new", func(e *biz.CloudEvent) { e.AccessKeyID = auditWriteKey }),
	}}}
	if _, err := f.uc.Pull(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rows := f.store.Saved[0].Rows; len(rows) != 1 || rows[0].ActorKind != provisioncontract.ActorPlatform || rows[0].RunID != "" {
		t.Fatalf("rows: %+v", rows)
	}
}

// 新段读不完就减半重读；减到下限仍读不完时读到多少算多少并越过，水位线照常推进（严格大于原水位线）。
// 回看段读不完只记说明，不挡水位线。
func TestAuditWindowHalvesThenSkips(t *testing.T) {
	f := newAuditFixture(t)
	cursor := auditNow.Add(-3 * time.Hour)
	f.store.Targets_[0].Cursor = cursor
	f.store.Managed_["i-managed"] = stackID
	// 每一页都说「还有下一页」。
	for i := 0; i < 400; i++ {
		f.store.Pages = append(f.store.Pages, biztest.AuditPage{
			Events: []biz.CloudEvent{auditEvent(fmt.Sprintf("e%d", i), "ModifyInstanceAttribute", "i-managed", nil)},
			Next:   fmt.Sprintf("t%d", i+1),
		})
	}
	n, err := f.uc.Pull(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("pull = %d, %v; want the loop to come straight back (still behind)", n, err)
	}
	save := f.store.Saved[0]
	if !save.Cursor.Equal(cursor.Add(time.Minute)) || len(save.Rows) == 0 {
		t.Fatalf("cursor %v rows %d; want the minimum new segment past the old cursor and the events that were read", save.Cursor, len(save.Rows))
	}
	if !strings.Contains(save.Note, "回看") || !strings.Contains(save.Note, "只处理了前面的部分") {
		t.Fatalf("note %q; want both the look-back and the skipped segment explained", save.Note)
	}
	// 整窗一次 + 回看段一次 + 新段 60 → 30 → 15 → 7.5 → 3.75 → 1.875 → 1 分钟七次：九个窗口，每个读满 20 页。
	if len(f.store.Queries) != 9*20 {
		t.Fatalf("queries = %d", len(f.store.Queries))
	}
	// 第二页起带上一页给的翻页标记；每个新窗口从第一页开始。
	if f.store.Queries[1].NextToken == "" || f.store.Queries[20].NextToken != "" {
		t.Fatalf("page tokens: %q %q", f.store.Queries[1].NextToken, f.store.Queries[20].NextToken)
	}
	// 回看段的查询止于水位线，新段的查询起于水位线。
	if q := f.store.Queries[20]; !q.From.Equal(cursor.Add(-10*time.Minute)) || !q.To.Equal(cursor) {
		t.Fatalf("look-back window %v ~ %v", q.From, q.To)
	}
	if q := f.store.Queries[179]; !q.From.Equal(cursor) || !q.To.Equal(cursor.Add(time.Minute)) {
		t.Fatalf("last new segment %v ~ %v", q.From, q.To)
	}
}

// 一段 12 分钟的时段里写操作多到任何包含它的查询都读不完：水位线每一轮都严格前进，有限轮内越过这个时段，
// 之后回到正常（修复前：减半后的窗口末端落在水位线之前，水位线永远不动）。
func TestAuditCursorPassesDensePeriod(t *testing.T) {
	f := newAuditFixture(t)
	f.store.Managed_["i-managed"] = stackID
	denseFrom := auditNow.Add(-90 * time.Minute)
	denseTo := denseFrom.Add(12 * time.Minute)
	cursor := denseFrom.Add(-2 * time.Minute)
	f.store.Targets_[0].Cursor = cursor
	seq := 0
	f.store.LookupFn = func(q biz.AuditQuery) ([]biz.CloudEvent, string) {
		if !q.From.Before(denseTo) || !q.To.After(denseFrom) {
			return nil, "" // 与密集时段没有交集：读完，没有事件
		}
		seq++
		ev := auditEvent(fmt.Sprintf("d%d", seq), "ModifyInstanceAttribute", "i-managed", func(e *biz.CloudEvent) { e.Time = denseFrom })
		return []biz.CloudEvent{ev}, fmt.Sprintf("t%d", seq)
	}
	rounds, noted := 0, false
	for ; rounds < 60; rounds++ {
		behind, err := f.uc.Pull(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(f.store.Failed) != 0 || len(f.store.Saved) != rounds+1 {
			t.Fatalf("round %d: failed %v saved %d", rounds, f.store.Failed, len(f.store.Saved))
		}
		save := f.store.Saved[rounds]
		if !save.Cursor.After(cursor) {
			t.Fatalf("round %d: cursor %v did not move past %v", rounds, save.Cursor, cursor)
		}
		noted = noted || save.Note != ""
		cursor = save.Cursor // 仓储按 GREATEST 保存
		f.store.Targets_[0].Cursor = cursor
		if behind == 0 {
			break
		}
	}
	// 回看段在水位线越过密集时段 10 分钟之后才不再碰到它。
	if !cursor.After(denseTo.Add(10*time.Minute)) || rounds >= 60 {
		t.Fatalf("cursor %v after %d rounds; want it past the dense period %v", cursor, rounds, denseTo)
	}
	if !noted {
		t.Fatal("skipping part of the dense period must leave a note")
	}
	if last := f.store.Saved[len(f.store.Saved)-1]; last.Note != "" || !last.Cursor.Equal(auditNow.Add(-time.Minute)) {
		t.Fatalf("after the dense period pulls are back to normal: cursor %v note %q", last.Cursor, last.Note)
	}
}

// 平台的长期密钥在没有任何执行在跑的时刻改了受管资源：不是平台在操作，按人工记下；用它新建的不受管资源
// 仍作为孤儿线索入库（身份记为平台，运行未知）。
func TestAuditPlatformKeyOutsideAnyRun(t *testing.T) {
	f := newAuditFixture(t)
	f.store.Managed_["i-managed"] = stackID
	// 有一次执行，但事件发生时它早已结束。
	f.store.Spans = []biz.RunSpan{{ID: auditRunID, Start: auditNow.Add(-2 * time.Hour), End: auditNow.Add(-time.Hour)}}
	key := func(e *biz.CloudEvent) { e.AccessKeyID = auditWriteKey }
	f.store.Pages = []biztest.AuditPage{{Events: []biz.CloudEvent{
		auditEvent("w1", "ModifyInstanceAttribute", "i-managed", key),
		auditEvent("w2", "ModifyInstanceAttribute", "i-managed", func(e *biz.CloudEvent) { e.AccessKeyID = auditReadKey }),
		auditEvent("c1", "RunInstances", "i-new", key),
		auditEvent("o1", "DeleteInstance", "i-other", key),
	}}}
	if _, err := f.uc.Pull(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := map[string]biz.AuditRow{}
	for _, r := range f.store.Saved[0].Rows {
		got[r.EventID] = r
	}
	for _, id := range []string{"w1", "w2"} {
		if r, ok := got[id]; !ok || r.ActorKind != provisioncontract.ActorHuman || r.StackID != stackID {
			t.Errorf("%s: a write with the platform key outside any run must be stored as a human write: %+v", id, r)
		}
	}
	if r, ok := got["c1"]; !ok || r.ActorKind != provisioncontract.ActorPlatform || r.RunID != "" || r.StackID != "" {
		t.Errorf("c1: a create with the platform key stays an orphan lead: %+v", r)
	}
	if _, ok := got["o1"]; ok || len(got) != 3 {
		t.Errorf("stored: %v", got)
	}
}

// 积压：窗口读完但离现在还远，返回大于零让循环立即续跑；水位线只推进到窗口末端。
func TestAuditCatchesUpWindowByWindow(t *testing.T) {
	f := newAuditFixture(t)
	f.store.Targets_[0].Cursor = auditNow.Add(-5 * time.Hour)
	n, err := f.uc.Pull(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("pull = %d, %v", n, err)
	}
	want := auditNow.Add(-5 * time.Hour).Add(time.Hour)
	if got := f.store.Saved[0].Cursor; !got.Equal(want) {
		t.Fatalf("cursor = %v, want %v", got, want)
	}
}

// 第一次拉取只往回看一小段；刚拉过（没有新的时段）什么都不做。
func TestAuditFirstPullAndIdle(t *testing.T) {
	f := newAuditFixture(t)
	f.store.Targets_[0].Cursor = time.Time{}
	if _, err := f.uc.Pull(context.Background()); err != nil {
		t.Fatal(err)
	}
	if q := f.store.Queries[0]; !q.From.Equal(auditNow.Add(-25*time.Minute)) || !q.To.Equal(auditNow.Add(-time.Minute)) {
		t.Fatalf("first window %v ~ %v", q.From, q.To)
	}
	f.store.Targets_[0].Cursor = auditNow.Add(-30 * time.Second)
	f.store.Queries, f.store.Saved = nil, nil
	if n, err := f.uc.Pull(context.Background()); err != nil || n != 0 || len(f.store.Queries) != 0 || len(f.store.Saved) != 0 {
		t.Fatalf("idle pull: %d %v %d queries", n, err, len(f.store.Queries))
	}
}

// 失败只记在那个目标上，不推进水位线，不影响其它目标；失败原因里没有凭据。
func TestAuditFailuresAreRecordedPerTarget(t *testing.T) {
	f := newAuditFixture(t)
	bad := f.store.Targets_[0]
	bad.Provider = "aws"
	noCred := f.store.Targets_[0]
	noCred.ReadEnv = nil
	badRegion := f.store.Targets_[0]
	badRegion.Region = "cn-hangzhou.evil.example/"
	f.store.Targets_ = []biz.AuditTarget{bad, noCred, badRegion, f.store.Targets_[0]}
	if _, err := f.uc.Pull(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(f.store.Failed) != 3 || len(f.store.Saved) != 1 {
		t.Fatalf("failed %v saved %d", f.store.Failed, len(f.store.Saved))
	}
	for _, reason := range f.store.Failed {
		if strings.Contains(reason, "read-secret") || strings.Contains(reason, auditReadKey) {
			t.Fatalf("failure reason leaks a credential: %s", reason)
		}
	}
	// 云拒绝查询。
	f.store.LookupErr = fmt.Errorf("%w: HTTP 403 Forbidden.RAM", biz.ErrAuditDenied)
	f.store.Targets_ = f.store.Targets_[3:]
	f.store.Failed, f.store.Saved = nil, nil
	if _, err := f.uc.Pull(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(f.store.Failed) != 1 || !strings.Contains(f.store.Failed[0], "Forbidden.RAM") || len(f.store.Saved) != 0 {
		t.Fatalf("failed %v saved %d", f.store.Failed, len(f.store.Saved))
	}
}

// 停机：不把被取消的查询记成失败。
func TestAuditPullStopsOnCancel(t *testing.T) {
	f := newAuditFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := f.uc.Pull(ctx); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if len(f.store.Failed) != 0 || len(f.store.Saved) != 0 {
		t.Fatalf("failed %v saved %d", f.store.Failed, len(f.store.Saved))
	}
}

func TestAuditPurge(t *testing.T) {
	f := newAuditFixture(t)
	f.store.Stored = 4500
	n, err := f.uc.Purge(context.Background())
	if err != nil || n != 4500 || f.store.Stored != 0 {
		t.Fatalf("purge = %d, %v, left %d", n, err, f.store.Stored)
	}
	// 保留期 0 = 永久保留。
	f.uc.WithOptions(biz.AuditOptions{})
	f.store.Stored = 10
	if n, err := f.uc.Purge(context.Background()); err != nil || n != 0 || f.store.Stored != 10 {
		t.Fatalf("purge with no retention = %d, %v", n, err)
	}
}
