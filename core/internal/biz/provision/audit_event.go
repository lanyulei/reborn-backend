package biz

import (
	"context"
	"encoding/json"
	"time"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/auditevent"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// ---------------------------------------------------------------------------
// 云操作审计日志的处理（设计 7.6）。
//
// 分工：执行引擎（只有它能解密云凭据）按云账号 × 地域拉取审计日志，把「受管资源上非平台身份的写操作」与
// 「平台身份创建了、却还不在任何栈的状态里的资源」写进 provision_audit_event；core 的本循环逐条给出结论：
//
//	受管资源上的写操作
//	  服务身份 / 登记的自动化身份 → 只请求一次只读核对（自动续费、备份、弹性伸缩不算人为的带外修改）
//	  其余（按人工处理）          → 登记「外部写操作」漂移项，栈锁定为漂移待处理；严格档自动降为标准档；通知负责人
//	平台身份的创建事件（资源入库时不在状态里）
//	  现在已在状态里              → 正常，记为已观察
//	  所属运行已结束、过了宽限期仍不在状态里 → 登记孤儿资源漂移项（见 orphanCertainty）
//
// 本循环不调任何云接口、不改云上的资源，只改平台自己的记录。
//
// 多实例：领取时对事件行加排它锁并跳过被锁的行，结论是条件更新（仅当仍待处理）；处理在栈行锁内。
// 领取条件已经把「现在还给不出结论」的（宽限期内、所属运行尚未落账）排除在外，所以领到的每一条都会落定，
// 积压超过一批时循环立即续跑，排在后面的不会被挡住。
// ---------------------------------------------------------------------------

// AuditEvent 一条入库的云操作审计事件。
type AuditEvent struct {
	ID, AccountID, Region, EventID                   string
	EventTime                                        time.Time
	EventName, Service, ResourceType, ResourceID     string
	ActorKind, ActorID, ActorName, AccessKey, Source string
	// Detail 请求参数的摘要（已打码、有大小上限）。
	Detail                  json.RawMessage
	StackID, RunID, Verdict string
	CreateTime              time.Time
}

// AuditCursor 一个云账号在一个地域的审计日志拉取进度（引擎维护，只读）。
type AuditCursor struct {
	Region       string
	CursorTime   time.Time
	LastPullTime *time.Time
	LastError    string
	FailCount    int32
	Events       int64
}

// AuditEventRepo 云操作审计事件仓储（引擎入库；core 只写结论列）。
type AuditEventRepo interface {
	// ClaimPending 领取一条现在给得出结论的待处理事件并对事件行加排它锁（跳过被锁的）：受管资源上的写操作随时可
	// 处理；平台身份的创建事件要等入库超过 grace、且所属运行（如果对得上）已落账。按事件时间升序。没有返回 nil。
	ClaimPending(ctx context.Context, tx txrun.Tx, grace time.Duration, exclude []string) (*AuditEvent, error)
	// SetVerdict 条件更新结论（仅当仍待处理）；stackID 非空时一并写入。返回是否生效。
	SetVerdict(ctx context.Context, tx txrun.Tx, id, verdict, stackID string) (bool, error)
	// StackOf 云账号下哪个未删除的栈的状态里有这个云上标识的资源；没有返回空串。
	StackOf(ctx context.Context, accountID, externalID string) (string, error)
	// AppliedSince 栈上是否有执行类运行在 since 之后成功结束。
	AppliedSince(ctx context.Context, stackID string, since time.Time) (bool, error)
	// Cursors 云账号各地域的拉取进度（按地域升序）。
	Cursors(ctx context.Context, accountID string) ([]AuditCursor, error)
	// SkippedStacks 审计日志有一段时间窗没读完就被越过（引擎在拉取游标上留了说明）的云账号 × 地域下，说明写下
	// 之后还没有核对过、也没有待处理核对请求的栈，至多 limit 个。只列核对循环会去领的那几种状态的栈。
	SkippedStacks(ctx context.Context, limit int) ([]string, error)
}

// auditSkipBatch 一轮里至多为多少个栈补一次核对请求（请求过的不再列出，积压时下一轮接着来）。
const auditSkipBatch = 200

// AuditUsecase 审计事件的处理循环与拉取进度的查询。
type AuditUsecase struct {
	k *Kernel
}

// NewAuditUsecase new an AuditUsecase.
func NewAuditUsecase(k *Kernel) *AuditUsecase { return &AuditUsecase{k: k} }

// Cursors 云账号各地域的审计日志拉取进度。
func (uc *AuditUsecase) Cursors(ctx context.Context, accountID string) ([]AuditCursor, error) {
	if _, err := uc.k.Accounts.Get(ctx, accountID); err != nil {
		return nil, err
	}
	return uc.k.AuditEvents.Cursors(ctx, accountID)
}

// auditJob 一次处理：事件与同一事务里读到的全局控制。
type auditJob struct {
	event *AuditEvent
	ctl   *Control
}

// requestSkippedChecks 审计日志的某个时间窗没读完就被越过时（事件太多，引擎记在拉取游标的说明里），那段时间里
// 受管资源上的写操作可能没有入库：对这个云账号 × 地域下的栈各请求一次只读核对，由核对把实际差异读出来。
//
// 每条说明对每个栈只触发一次：请求过的栈带着待处理的请求，核对提交之后它的尝试时间晚于说明写下的时间，两种情况
// 都不再列出；引擎写下新的说明（时间更新）才会再触发。请求本身幂等（已有请求时保留较早的），多个实例同时跑结果
// 一样；逐个栈各开一个小事务，只锁那一行。失败只记日志：下一轮还会列出来。
func (uc *AuditUsecase) requestSkippedChecks(ctx context.Context) {
	ids, err := uc.k.AuditEvents.SkippedStacks(ctx, auditSkipBatch)
	if err != nil {
		uc.k.Log.WarnContext(ctx, "provision-audit: list stacks behind a skipped audit window failed", "error", err)
		return
	}
	requested := 0
	for _, id := range ids {
		err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
			return uc.k.Stacks.RequestCheck(ctx, tx, id, checkCauseAudit)
		})
		if err != nil {
			uc.k.Log.WarnContext(ctx, "provision-audit: request check after a skipped audit window failed", "stack", id, "error", err)
			continue
		}
		requested++
	}
	if requested > 0 {
		uc.k.Log.InfoContext(ctx, "provision-audit: part of the cloud audit log was skipped; checks requested for the affected stacks", "stacks", requested)
	}
}

// Run 处理一批待处理的审计事件，返回处理的条数。开头先为「审计窗口被越过」的栈补核对请求（requestSkippedChecks）。
func (uc *AuditUsecase) Run(ctx context.Context) (int, error) {
	uc.requestSkippedChecks(ctx)
	return drain(ctx, uc.k, "provision-audit",
		func(ctx context.Context, tx txrun.Tx, exclude []string) (*auditJob, error) {
			// 加锁顺序：控制行（共享）→ 事件行 → 栈行。别处不会在持有栈行锁时再去锁事件行，不成环。
			ctl, err := uc.k.Controls.Share(ctx, tx)
			if err != nil {
				return nil, err
			}
			ev, err := uc.k.AuditEvents.ClaimPending(ctx, tx, uc.k.Config.OrphanGrace, exclude)
			if err != nil || ev == nil {
				return nil, err
			}
			return &auditJob{event: ev, ctl: ctl}, nil
		},
		func(j *auditJob) string { return j.event.ID },
		uc.auditOne)
}

// auditOne 在一个事务里给一条审计事件下结论。
func (uc *AuditUsecase) auditOne(ctx context.Context, tx txrun.Tx, j *auditJob) error {
	ev := j.event
	verdict, stackID, err := uc.decide(ctx, tx, ev)
	if err != nil {
		return err
	}
	_, err = uc.k.AuditEvents.SetVerdict(ctx, tx, ev.ID, verdict, stackID)
	return err
}

// decide 给出一条事件的结论并完成相应的写入；返回结论与（新认定的）所属栈。
func (uc *AuditUsecase) decide(ctx context.Context, tx txrun.Tx, ev *AuditEvent) (verdict, stackID string, err error) {
	if ev.StackID == "" {
		return uc.decideOrphan(ctx, tx, ev)
	}
	s, err := uc.k.Stacks.Lock(ctx, tx, ev.StackID)
	if kerrIs(err, ErrNotFound) {
		return pc.AuditIgnored, "", nil
	}
	if err != nil {
		return "", "", err
	}
	switch ev.ActorKind {
	case pc.ActorPlatform:
		return pc.AuditIgnored, "", nil
	case pc.ActorService, pc.ActorAutomation:
		if s.Status == pc.StackDestroyed || s.Status == pc.StackEmpty {
			return pc.AuditIgnored, "", nil
		}
		return pc.AuditChecked, "", uc.k.Stacks.RequestCheck(ctx, tx, s.ID, checkCauseAudit)
	}
	if s.Status == pc.StackDestroyed {
		return pc.AuditIgnored, "", nil
	}
	return pc.AuditDrift, "", uc.externalWrite(ctx, tx, s, ev)
}

// auditDetail 漂移项里留下的审计事件摘要（不含凭据：访问密钥只有打码后的形式）。
func auditDetail(ev *AuditEvent) json.RawMessage {
	d := map[string]any{
		"event_id": ev.EventID, "event_name": ev.EventName, "event_time": ev.EventTime.UTC().Format(time.RFC3339),
		"service": ev.Service, "region": ev.Region, "actor_kind": ev.ActorKind, "actor_id": ev.ActorID,
		"actor_name": ev.ActorName, "access_key": ev.AccessKey, "source_ip": ev.Source,
	}
	if len(ev.Detail) > 0 && string(ev.Detail) != "{}" {
		d["request"] = ev.Detail
	}
	if ev.RunID != "" {
		d["run_id"] = ev.RunID
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return raw
}

// actorText 通知与变更记录里指代操作者的文字。
func actorText(ev *AuditEvent) string {
	switch {
	case ev.ActorName != "":
		return ev.ActorName
	case ev.ActorID != "":
		return ev.ActorID
	case ev.AccessKey != "":
		return "访问密钥 " + ev.AccessKey
	}
	return "未知身份"
}

// externalWrite 受管资源上出现了人工身份的写操作：登记漂移项、锁定栈、严格档降为标准档、请求一次核对
// （把被改的属性读出来）、通知负责人。同一个资源上再次出现写操作并进已有的待处理项，不重复通知。
func (uc *AuditUsecase) externalWrite(ctx context.Context, tx txrun.Tx, s *Stack, ev *AuditEvent) error {
	created, err := uc.k.Drifts.Upsert(ctx, tx, s.ID, "", []DriftSeen{{
		Kind: pc.DriftExternalWrite, Source: pc.DriftFromAudit, Certainty: pc.CertaintyConfirmed,
		Fingerprint: fpWrite + ev.ResourceID, ResourceType: ev.ResourceType, ExternalID: ev.ResourceID,
		Detail: auditDetail(ev),
	}})
	if err != nil {
		return err
	}
	if err := uc.k.Stacks.RequestCheck(ctx, tx, s.ID, checkCauseAudit); err != nil {
		return err
	}
	who := actorText(ev)
	reason := "云操作审计日志显示 " + who + " 于 " + ev.EventTime.UTC().Format("2006-01-02 15:04:05 UTC") +
		" 对受管资源 " + ev.ResourceID + " 执行了 " + ev.EventName
	var patch StackPatch
	if s.Tier == pc.TierStrict {
		// 严格档的前提是「人改不了」；出现人工写操作即说明前提不成立。
		patch.Tier = ptr(pc.TierStandard)
		reason += "；栈已从严格档降为标准档"
		if err := uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actTierDowngrade,
			Summary: "严格档自动降为标准档",
			Detail:  map[string]any{"event_id": ev.EventID, "event_name": ev.EventName, "actor": who, "resource_id": ev.ResourceID, "source": "system"},
		}); err != nil {
			return err
		}
		s.Tier = pc.TierStandard
	}
	if s.Status == pc.StackSynced || s.Status == pc.StackPartial {
		patch.Status = ptr(pc.StackDrifted)
	}
	if err := uc.k.patchStack(ctx, tx, s, patch, map[string]any{"cause": "audit_event", "event_id": ev.EventID, "source": "system"}); err != nil {
		return err
	}
	if created == 0 {
		return nil
	}
	if err := uc.k.record(ctx, tx, auditevent.Entry{
		ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actExternalWrite,
		Summary: "发现外部写操作：" + ev.EventName,
		Detail: map[string]any{
			"event_id": ev.EventID, "event_name": ev.EventName, "actor": who, "actor_kind": ev.ActorKind,
			"resource_id": ev.ResourceID, "resource_type": ev.ResourceType, "source": "system",
		},
	}); err != nil {
		return err
	}
	return uc.k.notify(ctx, tx, driftFoundNotice(uc.k.Site, s, "资源栈上发现外部写操作：", reason, fpWrite+ev.ResourceID+":"+ev.EventID))
}

// decideOrphan 平台身份创建的资源，入库时不在任何栈的状态里：现在在了就是正常的；所属运行对不上的无从归属；
// 否则登记为孤儿资源。
func (uc *AuditUsecase) decideOrphan(ctx context.Context, tx txrun.Tx, ev *AuditEvent) (verdict, stackID string, err error) {
	if stackID, err = uc.k.AuditEvents.StackOf(ctx, ev.AccountID, ev.ResourceID); err != nil || stackID != "" {
		return pc.AuditObserved, stackID, err
	}
	if ev.RunID == "" {
		// 对不上是哪次运行创建的（长期密钥、同一时刻有多个执行）：不知道该挂到哪个栈上，不猜。
		return pc.AuditIgnored, "", nil
	}
	run, err := uc.k.Runs.Get(ctx, ev.RunID)
	if kerrIs(err, ErrNotFound) {
		return pc.AuditIgnored, "", nil
	}
	if err != nil {
		return "", "", err
	}
	s, err := uc.k.Stacks.Lock(ctx, tx, run.StackID)
	if kerrIs(err, ErrNotFound) {
		return pc.AuditIgnored, "", nil
	}
	if err != nil {
		return "", "", err
	}
	// 锁住栈之后再看一次：状态可能刚写进来。
	if owner, err := uc.k.AuditEvents.StackOf(ctx, ev.AccountID, ev.ResourceID); err != nil || owner != "" {
		return pc.AuditObserved, owner, err
	}
	later, err := uc.k.AuditEvents.AppliedSince(ctx, s.ID, ev.EventTime)
	if err != nil {
		return "", "", err
	}
	certainty := orphanCertainty(run, later, s.Status)
	if certainty == "" {
		return pc.AuditIgnored, s.ID, nil
	}
	created, err := uc.k.Drifts.Upsert(ctx, tx, s.ID, run.ID, []DriftSeen{{
		Kind: pc.DriftOrphan, Source: pc.DriftFromAudit, Certainty: certainty,
		Fingerprint: fpOrphan + ev.ResourceType + ":" + ev.ResourceID, ResourceType: ev.ResourceType,
		ExternalID: ev.ResourceID, Detail: auditDetail(ev),
	}})
	if err != nil || created == 0 {
		return pc.AuditOrphan, s.ID, err
	}
	if certainty == pc.CertaintyConfirmed && (s.Status == pc.StackSynced || s.Status == pc.StackPartial) {
		if err := uc.k.patchStack(ctx, tx, s, StackPatch{Status: ptr(pc.StackDrifted)},
			map[string]any{"cause": "orphan_resource", "event_id": ev.EventID, "run_id": run.ID, "source": "system"}); err != nil {
			return "", "", err
		}
	}
	if err := uc.k.record(ctx, tx, auditevent.Entry{
		ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actOrphan,
		Summary: "发现孤儿资源：" + ev.ResourceID,
		Detail: map[string]any{
			"event_id": ev.EventID, "event_name": ev.EventName, "resource_id": ev.ResourceID, "resource_type": ev.ResourceType,
			"run_id": run.ID, "certainty": certainty, "source": "system",
		},
	}); err != nil {
		return "", "", err
	}
	reason := "平台的一次执行（" + run.ID + "）在云上创建了资源 " + ev.ResourceID + "（" + ev.EventName + "），但它不在栈的状态里。" +
		"请到云上确认后手工清理，或在平台之外处理后关闭这条记录"
	if certainty == pc.CertaintySuspected {
		reason += "（疑似：之后栈上又有执行成功过，这个资源也可能已被后来的执行删除）"
	}
	return pc.AuditOrphan, s.ID, uc.k.notify(ctx, tx,
		driftFoundNotice(uc.k.Site, s, "资源栈上发现孤儿资源：", reason, fpOrphan+ev.ResourceID+":"+ev.EventID))
}

// orphanCertainty 平台创建、却不在状态里的资源算不算孤儿（纯判定）。空串 = 不登记。
//
//   - 创建它的运行成功了：状态是完整写回的，资源不在状态里说明同一次执行里又删掉了它（先建后删的替换、
//     失败重试），或被之后的执行删除——不是孤儿；
//   - 创建它的运行失败或结果未知，之后栈上没有再成功执行过：云上创建成功而状态没记到，是确认的孤儿；
//   - 创建它的运行失败或结果未知，之后栈上又成功执行过：可能是孤儿，也可能已被后来的执行清掉——疑似，只提示；
//   - 栈已销毁：整栈销毁之后还留在云上的资源同样值得一看，按疑似登记。
func orphanCertainty(run *Run, appliedLater bool, stackStatus string) string {
	switch {
	case run.Kind != pc.RunApply || run.Status == pc.RunSucceeded || run.Status == pc.RunCanceled:
		return ""
	case appliedLater || stackStatus == pc.StackDestroyed:
		return pc.CertaintySuspected
	}
	return pc.CertaintyConfirmed
}

// driftFoundNotice 审计日志里发现带外变更（外部写操作、孤儿资源）的通知：发给栈负责人。沿用「栈状态」事件。
func driftFoundNotice(site SiteURL, s *Stack, titlePrefix, reason, key string) Notice {
	return Notice{
		Severity: 3,
		Title:    titlePrefix + s.Name,
		Payload: notifyevents.ProvisionStackStatus{
			ProvisionStack: stackPayload(site, s), Status: pc.StackDrifted, StatusText: "漂移待处理", Reason: reason,
			URL: site.link("/provision/stack/" + s.ID + "?tab=drift"),
		},
		DedupKey:   "provision:stack:" + s.ID + ":" + key,
		Recipients: recipients(s.OwnerUser),
	}
}

// Inventory 资源管理（CMDB）的对接（组合根以 cmdb 域适配）。
type Inventory interface {
	// SourceExists 采集源是否存在。
	SourceExists(ctx context.Context, sourceID string) (bool, error)
	// RequestSync 请求采集源同步一次；已有在途的同步时是空操作。
	RequestSync(ctx context.Context, sourceID string) error
}
