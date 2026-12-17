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

// 一个时间窗读不完就减半重读；减到下限仍读不完时读到多少算多少并越过，水位线照常推进。
func TestAuditWindowHalvesThenSkips(t *testing.T) {
	f := newAuditFixture(t)
	f.store.Targets_[0].Cursor = auditNow.Add(-3 * time.Hour)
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
	from := auditNow.Add(-3*time.Hour - 10*time.Minute)
	save := f.store.Saved[0]
	if !save.Cursor.Equal(from.Add(time.Minute)) || save.Note == "" || len(save.Rows) == 0 {
		t.Fatalf("cursor %v note %q rows %d; want the minimum window, a note, and the events that were read", save.Cursor, save.Note, len(save.Rows))
	}
	// 60 → 30 → 15 → 7.5 → 3.75 → 1.875 → 1 分钟：七个窗口，每个读满 20 页。
	if len(f.store.Queries) != 7*20 {
		t.Fatalf("queries = %d", len(f.store.Queries))
	}
	// 第二页起带上一页给的翻页标记；每个新窗口从第一页开始。
	if f.store.Queries[1].NextToken == "" || f.store.Queries[20].NextToken != "" {
		t.Fatalf("page tokens: %q %q", f.store.Queries[1].NextToken, f.store.Queries[20].NextToken)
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
	want := auditNow.Add(-5*time.Hour - 10*time.Minute).Add(time.Hour)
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
