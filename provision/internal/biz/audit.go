package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// ---------------------------------------------------------------------------
// 云操作审计日志的拉取（设计 7.6）。
//
// 引擎是唯一能解开云凭据的进程，所以拉取在这里：对每个开启了审计的云账号、它名下的栈用到的每个地域，用只读凭据
// 按时间窗查询写操作事件，只把两类事件写进 provision_audit_event，其余丢弃：
//
//	受管资源（云上标识出现在某个栈的资源清单里）上、非平台身份的写操作 —— core 据此登记漂移项或请求核对；
//	平台身份的创建类事件、而资源此刻不在任何栈的状态里            —— core 过了宽限期再比对，仍不在即为孤儿资源。
//
// 本用例只读云、只写平台自己的两张表，不改任何云上资源，也不改栈。
//
// 多实例：循环选主（worker.lockAudit），同一时刻一个实例在拉。即使两个实例同时拉了同一个窗口也只是多花几次
// 查询：事件按 (账号, 事件标识, 资源标识) 唯一去重，游标只进不退（GREATEST）。
// 时钟：时间窗的两端取数据库时钟（Targets 一并返回），不用各实例的本机时间。
// ---------------------------------------------------------------------------

const (
	// DefaultAuditInterval 审计日志拉取循环的缺省周期；DefaultAuditRetention 入库事件的缺省保留期（90 天）。
	DefaultAuditInterval  = time.Minute
	DefaultAuditRetention = 90 * 24 * time.Hour

	// auditFirstLookback 一个账号 × 地域第一次拉取时往回看多久（不追溯更早的历史）。
	auditFirstLookback = 15 * time.Minute
	// auditOverlap 每次从水位线往回多读的一段：云的审计事件有投递延迟，晚到的事件由它补上（重复的由唯一索引去掉）。
	auditOverlap = 10 * time.Minute
	// auditSettle 不读最近这段时间：太新的事件可能还没投递全。
	auditSettle = time.Minute
	// auditMaxWindow / auditMinWindow 单次新段（水位线之后的那一段）长度的上下限：新段里的事件超过 auditMaxPages 页
	// 就把它减半重读，减到下限仍然读不完时，读到多少算多少并越过这一段（记下原因，见 pullOne）。
	auditMaxWindow = time.Hour
	auditMinWindow = time.Minute
	// auditMaxPages 一个时间窗至多读的页数（每页至多 50 条）。
	auditMaxPages = 20
	// auditPace 两次云接口调用之间的间隔：两家云的审计查询都限速在每秒几次。
	auditPace = 400 * time.Millisecond
	// auditTargets 一轮至多处理的账号 × 地域数；auditBudget 一轮的时间预算。没轮到的下一轮接着（按最近拉取时间排队）。
	auditTargets = 20
	auditBudget  = 40 * time.Second
	// auditMaxResources 一条事件至多处理的资源数；auditMaxEvents 一个时间窗至多入库的行数（防单窗口写入失控）。
	auditMaxResources = 20
	auditMaxEvents    = 2000
	// auditPurgeBatch 过期清理单条语句删除的行数。
	auditPurgeBatch = 2000
	// auditErrorMax 写进游标 last_error 的失败原因上限（列宽 512 字节）。
	auditErrorMax = 480
)

// ErrAuditDenied 云拒绝了审计查询（凭据无效、没有权限、参数不被接受）：重试没有意义，等人修正。以 %w 包装原因。
var ErrAuditDenied = errors.New("audit query rejected by the cloud")

// AuditTarget 一个要拉取的云账号 × 地域。
type AuditTarget struct {
	AccountID, Provider, Region string
	// ReadEnv / WriteEnv 云账号的只读、写凭据密文：只读凭据用来查询；两份凭据里的访问密钥 ID 用来认出平台自己的操作。
	ReadEnv, WriteEnv []byte
	// Identities 登记的自动化身份（jsonb 原文）。
	Identities []byte
	// Cursor 水位线；零值 = 还没拉过。Now 数据库的当前时间。
	Cursor, Now time.Time
}

// AuditQuery 一次审计查询。凭据只用于签名，实现不得把它写进错误或日志。
type AuditQuery struct {
	Kind, Region         string
	KeyID, Secret, Token string
	From, To             time.Time
	// NextToken 翻页标记；第一页为空。
	NextToken string
}

// CloudResource 审计事件涉及的一个云上资源。
type CloudResource struct{ Type, ID string }

// CloudEvent 归一后的一条云操作审计事件（只有成功的写操作会从 AuditSource 返回）。
type CloudEvent struct {
	ID, Name, Service, Region string
	Time                      time.Time
	Resources                 []CloudResource
	// ActorType 云给的身份类型原文；ServiceActor 是否云厂商自身的服务身份。
	ActorType                                string
	ServiceActor                             bool
	ActorID, ActorName, AccessKeyID, Session string
	SourceIP, RequestID, UserAgent           string
}

// AuditSource 云厂商的操作审计查询（data 层实现）。实现必须带超时；只返回成功的写操作。
type AuditSource interface {
	// Lookup 查一页事件；next 为空表示这个时间窗读完了。
	Lookup(ctx context.Context, q AuditQuery) (events []CloudEvent, next string, err error)
}

// AuditRow 要入库的一行审计事件（一个事件涉及多个资源时每个资源一行）。
type AuditRow struct {
	Region, EventID, EventName, Service string
	EventTime                           time.Time
	ResourceType, ResourceID            string
	ActorKind, ActorID, ActorName       string
	// AccessKey 已打码的访问密钥 ID。
	AccessKey, SourceIP string
	Detail              json.RawMessage
	// StackID 资源所属的栈（受管资源上的写操作）；RunID 平台身份的事件所属的运行（能唯一确定时）。
	StackID, RunID string
}

// RunSpan 一次执行类运行的时间段（End 零值 = 还没结束）。
type RunSpan struct {
	ID         string
	Start, End time.Time
}

// AuditCursorRepo 拉取游标与事件入库。
type AuditCursorRepo interface {
	// Targets 到期的拉取目标：开启了审计的云账号 × 它名下未删除的栈用到的地域，最久没拉的在前，至多 limit 个；
	// 连续失败的按失败次数退避。
	Targets(ctx context.Context, limit int) ([]AuditTarget, error)
	// Save 一个事务：事件入库（重复的跳过）并把水位线推进到 cursor（只进不退）、清空失败记录。note 非空时记进
	// last_error（这个时间窗有事件因超量被越过）；note 为空时上一条说明保留一段时间再清（不被紧接着的一次
	// 正常拉取立刻抹掉），失败原因则立即清空。返回新入库的行数。
	Save(ctx context.Context, t AuditTarget, rows []AuditRow, cursor time.Time, note string) (int, error)
	// Fail 记一次失败（不推进水位线）。
	Fail(ctx context.Context, t AuditTarget, reason string) error
}

// AuditFactRepo 判定审计事件要用到的平台事实，以及过期清理。
type AuditFactRepo interface {
	// Managed 云账号下这些云上标识各属于哪个未删除的栈（不在任何栈的状态里的不在结果里）。
	Managed(ctx context.Context, accountID string, externalIDs []string) (map[string]string, error)
	// RunSpans 云账号下与 [from, to] 有交集的执行类运行。
	RunSpans(ctx context.Context, accountID string, from, to time.Time) ([]RunSpan, error)
	// PurgeAuditEvents 删除入库超过 retention、已有结论的事件（至多 limit 行），返回行数。
	PurgeAuditEvents(ctx context.Context, retention time.Duration, limit int) (int, error)
}

// AuditOptions 拉取参数。
type AuditOptions struct {
	// Retention 入库事件的保留期；0 = 永久保留。
	Retention time.Duration
	// Pace 两次云接口调用之间的间隔；0 取缺省值（只有测试会改）。
	Pace time.Duration
}

// AuditUsecase 云操作审计日志的拉取与过期清理。
type AuditUsecase struct {
	cursors   AuditCursorRepo
	facts     AuditFactRepo
	source    AuditSource
	cipher    Cipher
	log       *slog.Logger
	retention time.Duration
	pace      time.Duration
}

// NewAuditUsecase new an AuditUsecase（参数取缺省值，WithOptions 覆盖）。
func NewAuditUsecase(cursors AuditCursorRepo, facts AuditFactRepo, source AuditSource, cipher Cipher, logger *slog.Logger) *AuditUsecase {
	return &AuditUsecase{
		cursors: cursors, facts: facts, source: source, cipher: cipher, log: logger,
		retention: DefaultAuditRetention, pace: auditPace,
	}
}

// WithOptions 注入参数（装配阶段调用一次，非并发安全）。
func (uc *AuditUsecase) WithOptions(o AuditOptions) {
	uc.retention = max(o.Retention, 0)
	uc.pace = auditPace
	if o.Pace > 0 {
		uc.pace = o.Pace
	}
}

// Pull 拉取一轮：到期的账号 × 地域逐个处理，一个失败不影响其余。返回值只在「还有时间窗没读到最新」时大于零
// （循环随即续跑追赶积压）；平时返回 0，按周期再来，不会连续打云接口。
func (uc *AuditUsecase) Pull(ctx context.Context) (int, error) {
	targets, err := uc.cursors.Targets(ctx, auditTargets)
	if err != nil {
		return 0, err
	}
	deadline := time.Now().Add(auditBudget) // 只约束本轮自己花的时间，不参与任何到期判定
	behind := 0
	for _, t := range targets {
		if ctx.Err() != nil || time.Now().After(deadline) {
			break
		}
		more, err := uc.pullOne(ctx, t)
		if err != nil {
			if ctx.Err() != nil {
				break // 停机：不记失败
			}
			reason := auditReason(err)
			uc.log.WarnContext(ctx, "cloud audit pull failed", "account_id", t.AccountID, "region", t.Region, "error", reason)
			if ferr := uc.cursors.Fail(ctx, t, reason); ferr != nil {
				return behind, ferr
			}
			continue
		}
		if more {
			behind++
		}
	}
	return behind, nil
}

// Purge 过期清理：删除入库超过保留期、已有结论的事件。保留期为 0 时不删。
func (uc *AuditUsecase) Purge(ctx context.Context) (int, error) {
	if uc.retention <= 0 {
		return 0, nil
	}
	return loop.PurgeBatched(ctx, loop.PurgeOptions{Batch: auditPurgeBatch, MaxStatements: purgeStatements, Budget: purgeBudget},
		func(ctx context.Context) (int, error) {
			return uc.facts.PurgeAuditEvents(ctx, uc.retention, auditPurgeBatch)
		})
}

// auditReason 把失败原因收成一行、限长（实现已保证不含凭据）。
func auditReason(err error) string {
	return clip(strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, err.Error()), auditErrorMax)
}

// auditRegion 地域标识的形状：它会进云接口的域名，只接受小写字母、数字与连字符。
var auditRegion = regexp.MustCompile(`^[a-z][a-z0-9-]{1,31}$`)

// auditCreds 一个目标的查询凭据与平台自己的访问密钥 ID。
type auditCreds struct {
	kind                 string
	keyID, secret, token string
	// platformKeys 只读、写凭据里的访问密钥 ID：用它们发起的操作是平台自己的。
	platformKeys map[string]struct{}
	identities   []provisioncontract.AuditIdentity
}

// platformKey 报告访问密钥是不是云账号上登记的只读 / 写凭据。
func (c *auditCreds) platformKey(id string) bool {
	_, ok := c.platformKeys[id]
	return ok && id != ""
}

// credsOf 解出目标的凭据。任何一步不成立都是配置问题（ErrAuditDenied），不重试。
func (uc *AuditUsecase) credsOf(t AuditTarget) (*auditCreds, error) {
	kind := provisioncontract.AuditKind(t.Provider)
	names, ok := provisioncontract.STSEnvNames(kind)
	if !ok {
		return nil, fmt.Errorf("%w: provider %q is not supported for audit log access", ErrAuditDenied, t.Provider)
	}
	if !auditRegion.MatchString(t.Region) {
		return nil, fmt.Errorf("%w: region is not a valid region id", ErrAuditDenied)
	}
	read, err := uc.openEnv(t.ReadEnv)
	if err != nil {
		return nil, fmt.Errorf("%w: read credential cannot be decrypted", ErrAuditDenied)
	}
	c := &auditCreds{kind: kind, keyID: read[names.KeyID], secret: read[names.Secret], token: read[names.Token], platformKeys: map[string]struct{}{}}
	if c.keyID == "" || c.secret == "" {
		return nil, fmt.Errorf("%w: read credential must contain %s and %s", ErrAuditDenied, names.KeyID, names.Secret)
	}
	c.platformKeys[c.keyID] = struct{}{}
	// 写凭据解不开不妨碍查询：只是认不出用它发起的操作（会被当作人工写操作，偏保守）。
	if write, werr := uc.openEnv(t.WriteEnv); werr == nil && write[names.KeyID] != "" {
		c.platformKeys[write[names.KeyID]] = struct{}{}
	}
	if len(t.Identities) > 0 {
		if decodeJSON(t.Identities, &c.identities) != nil {
			return nil, fmt.Errorf("%w: automation identities are malformed", ErrAuditDenied)
		}
	}
	return c, nil
}

// openEnv 解密一份凭据（环境变量名 → 值）。空密文返回空表。
func (uc *AuditUsecase) openEnv(sealed []byte) (map[string]string, error) {
	env := map[string]string{}
	if len(sealed) == 0 {
		return env, nil
	}
	plain, err := uc.cipher.Open(sealed)
	if err != nil {
		return nil, err
	}
	if err := decodeJSON([]byte(plain), &env); err != nil {
		return nil, err
	}
	return env, nil
}

// auditWindow 这一次要读的时间窗：回看段 [from, cursor) 与新段 [cursor, to)。ok 为假 = 还没有可读的新时段。
// 新段至多 auditMaxWindow；to 恒大于 cursor——落账后水位线一定前进（仓储按 GREATEST 保存，to ≤ cursor 等于没动）。
func auditWindow(cursor, now time.Time) (from, start, to time.Time, ok bool) {
	if cursor.IsZero() {
		cursor = now.Add(-auditFirstLookback)
	}
	from = cursor.Add(-auditOverlap)
	to = now.Add(-auditSettle)
	if !to.After(cursor) {
		return from, cursor, to, false
	}
	if to.Sub(cursor) > auditMaxWindow {
		to = cursor.Add(auditMaxWindow)
	}
	return from, cursor, to, true
}

// pullOne 拉取一个目标的一个时间窗并落账。more = 落账后水位线离现在还远，值得立刻再来一轮。
//
// 时间窗分两段：回看段 [水位线 - auditOverlap, 水位线) 只为补迟到的事件，新段 [水位线, to) 才推进水位线。
// 平时两段一次查完（一趟查询）。读不完时分开处理，两段的规则不同：
//
//   - 回看段读不完：放弃这次回看（读到的部分照常处理），记一条说明，不影响新段——它不得挡住水位线；
//   - 新段读不完：把新段的长度减半重读（下限 auditMinWindow，不依赖云按时间顺序返回——只有整段读完才算读完）；
//     减到下限仍读不完，处理读到的部分并越过这一段，记一条说明，否则水位线永远过不去。
//
// 无论哪种情形，落账的水位线都是新段的末尾，严格大于原水位线：积压再大也在有限轮内追上。
func (uc *AuditUsecase) pullOne(ctx context.Context, t AuditTarget) (more bool, err error) {
	creds, err := uc.credsOf(t)
	if err != nil {
		return false, err
	}
	from, start, to, ok := auditWindow(t.Cursor, t.Now)
	if !ok {
		return false, nil
	}
	q := AuditQuery{Kind: creds.kind, Region: t.Region, KeyID: creds.keyID, Secret: creds.secret, Token: creds.token, From: from, To: to}
	events, complete, err := uc.readWindow(ctx, q)
	if err != nil {
		return false, err
	}
	var notes []string
	if !complete {
		q.From, q.To = from, start
		late, lateDone, err := uc.readWindow(ctx, q)
		if err != nil {
			return false, err
		}
		if !lateDone {
			notes = append(notes, fmt.Sprintf("回看 %s 至 %s 的写操作事件超过 %d 条，迟到的事件可能没有补全",
				auditStamp(from), auditStamp(start), auditMaxPages*auditPageSize))
		}
		q.From = start
		for {
			q.To = to
			if events, complete, err = uc.readWindow(ctx, q); err != nil {
				return false, err
			}
			if complete || to.Sub(start) <= auditMinWindow {
				break
			}
			to = start.Add(max(to.Sub(start)/2, auditMinWindow))
		}
		if !complete {
			notes = append(notes, fmt.Sprintf("%s 至 %s 的写操作事件超过 %d 条，只处理了前面的部分",
				auditStamp(start), auditStamp(to), auditMaxPages*auditPageSize))
			uc.log.WarnContext(ctx, "cloud audit window truncated", "account_id", t.AccountID, "region", t.Region, "from", start, "to", to)
		}
		events = append(late, events...)
	}
	rows, err := uc.classify(ctx, t, creds, events)
	if err != nil {
		return false, err
	}
	if len(rows) > auditMaxEvents {
		rows = rows[:auditMaxEvents]
		notes = append(notes, fmt.Sprintf("%s 至 %s 与受管资源有关的事件超过 %d 条，只入库了前面的部分", auditStamp(from), auditStamp(to), auditMaxEvents))
	}
	n, err := uc.cursors.Save(ctx, t, rows, to, clip(strings.Join(notes, "；"), auditErrorMax))
	if err != nil {
		return false, err
	}
	if n > 0 {
		uc.log.InfoContext(ctx, "cloud audit events stored", "account_id", t.AccountID, "region", t.Region, "events", n)
	}
	return t.Now.Sub(to) > auditSettle+auditOverlap, nil
}

// auditPageSize 云审计查询一页的条数上限（只用于说明文字）。
const auditPageSize = 50

// auditStamp 说明文字里的时刻（UTC，RFC 3339）。
func auditStamp(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// readWindow 把一个时间窗逐页读完。complete 为假 = 读满 auditMaxPages 页仍有下一页。
func (uc *AuditUsecase) readWindow(ctx context.Context, q AuditQuery) (events []CloudEvent, complete bool, err error) {
	q.NextToken = ""
	for page := 0; page < auditMaxPages; page++ {
		if err := pause(ctx, uc.pace); err != nil {
			return nil, false, err
		}
		batch, next, err := uc.source.Lookup(ctx, q)
		if err != nil {
			return nil, false, err
		}
		events = append(events, batch...)
		if next == "" || next == q.NextToken {
			return events, true, nil
		}
		q.NextToken = next
	}
	return events, false, nil
}

// pause 等一小段（两次云接口调用之间）；ctx 取消即返回。
func pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// classify 把读到的事件筛成要入库的行（规则见文件头）。
func (uc *AuditUsecase) classify(ctx context.Context, t AuditTarget, creds *auditCreds, events []CloudEvent) ([]AuditRow, error) {
	if len(events) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(events))
	seen := map[string]struct{}{}
	first, last := events[0].Time, events[0].Time
	for i := range events {
		ev := &events[i]
		if len(ev.Resources) > auditMaxResources {
			ev.Resources = ev.Resources[:auditMaxResources]
		}
		for _, r := range ev.Resources {
			if _, dup := seen[r.ID]; !dup && r.ID != "" {
				seen[r.ID] = struct{}{}
				ids = append(ids, r.ID)
			}
		}
		if ev.Time.Before(first) {
			first = ev.Time
		}
		if ev.Time.After(last) {
			last = ev.Time
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	managed, err := uc.facts.Managed(ctx, t.AccountID, ids)
	if err != nil {
		return nil, err
	}
	spans, err := uc.facts.RunSpans(ctx, t.AccountID, first, last)
	if err != nil {
		return nil, err
	}
	var rows []AuditRow
	for i := range events {
		ev := &events[i]
		if ev.ID == "" || ev.Time.IsZero() {
			continue
		}
		kind, runID := actorOf(ev, creds, spans)
		keyed := creds.platformKey(ev.AccessKeyID)
		for _, r := range ev.Resources {
			if r.ID == "" || len(r.ID) > 255 {
				continue
			}
			stackID, isManaged := managed[r.ID]
			switch {
			case isManaged && kind != provisioncontract.ActorPlatform:
				rows = append(rows, auditRow(t, ev, r, kind, stackID, ""))
			case !isManaged && (kind == provisioncontract.ActorPlatform || keyed) && createsResource(ev.Name):
				// 孤儿资源的线索只看「是不是用平台的密钥建的」：运行失联之后执行器仍可能继续创建，那时已没有
				// 运行覆盖这个时刻，照样要记下来（身份仍记为平台，所属运行未知）。
				rows = append(rows, auditRow(t, ev, r, provisioncontract.ActorPlatform, "", runID))
			}
		}
	}
	return rows, nil
}

// sessionRun 从角色会话名里取出平台的运行 ID（引擎签发临时凭据时会话名是 reborn-<运行 ID>）。
var sessionRun = regexp.MustCompile(regexp.QuoteMeta(provisioncontract.STSSessionPrefix) +
	`([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})`)

// actorOf 给事件的身份归类；是平台身份时一并给出它所属的运行（对不上为空）。
//
//   - 会话名是平台签发的（reborn-<运行 ID>，且该运行确实是这个账号在那个时刻的执行）→ 平台，运行已知；
//   - 访问密钥是云账号上登记的只读 / 写凭据，且那个时刻该账号有执行在跑 → 平台；恰好只有一个执行时运行可知。
//     密钥相符但那个时刻没有任何执行在跑的不算平台：持有平台长期密钥的人在运行之外直接改受管资源，必须留下记录；
//   - 云厂商自身的服务身份 → 服务；与登记的自动化身份相符 → 自动化；其余一律按人工。
//
// 只凭会话名不算数：会话名谁都可以起，必须对得上一次真实的执行，否则任何人起个同名会话就能把自己的改动藏起来。
func actorOf(ev *CloudEvent, creds *auditCreds, spans []RunSpan) (kind, runID string) {
	for _, s := range []string{ev.Session, ev.ActorID, ev.ActorName} {
		if m := sessionRun.FindStringSubmatch(s); m != nil {
			for _, sp := range spans {
				if sp.ID == m[1] && sp.covers(ev.Time) {
					return provisioncontract.ActorPlatform, sp.ID
				}
			}
		}
	}
	if creds.platformKey(ev.AccessKeyID) {
		var only string
		n := 0
		for _, sp := range spans {
			if sp.covers(ev.Time) {
				only = sp.ID
				n++
			}
		}
		if n == 1 {
			return provisioncontract.ActorPlatform, only
		}
		if n > 1 {
			return provisioncontract.ActorPlatform, ""
		}
		// n == 0：密钥是平台的，但那个时刻这个账号没有任何执行在跑——不是平台在操作，是有人拿着平台的密钥
		// 在运行之外动手。不按平台身份放过，继续往下按服务 / 自动化 / 人工归类。
	}
	if ev.ServiceActor {
		return provisioncontract.ActorService, ""
	}
	for _, id := range creds.identities {
		var got string
		switch id.Match {
		case provisioncontract.IdentityPrincipal:
			got = ev.ActorID
		case provisioncontract.IdentityAccessKey:
			got = ev.AccessKeyID
		case provisioncontract.IdentityName:
			got = ev.ActorName
		}
		if got != "" && got == id.Value {
			return provisioncontract.ActorAutomation, ""
		}
	}
	return provisioncontract.ActorHuman, ""
}

// auditClockSkew 云的事件时间与数据库时钟之间容许的偏差。
const auditClockSkew = 2 * time.Minute

// covers 运行的时间段（两端各放宽 auditClockSkew）是否包含 at。
func (s RunSpan) covers(at time.Time) bool {
	if at.Before(s.Start.Add(-auditClockSkew)) {
		return false
	}
	return s.End.IsZero() || !at.After(s.End.Add(auditClockSkew))
}

// createsResource 接口名是否像「创建资源」（孤儿资源只看创建类事件）。
func createsResource(name string) bool {
	for _, p := range []string{"Create", "Run", "Allocate", "Purchase"} {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

// auditRow 组一行入库的事件。云给的文字逐项限长；访问密钥只留打码后的形式；请求参数不入库（可能含口令）。
func auditRow(t AuditTarget, ev *CloudEvent, r CloudResource, kind, stackID, runID string) AuditRow {
	detail, err := json.Marshal(map[string]string{
		"request_id": clip(ev.RequestID, 128), "user_agent": clip(ev.UserAgent, 200), "actor_type": clip(ev.ActorType, 64),
	})
	if err != nil {
		detail = json.RawMessage(`{}`)
	}
	region := ev.Region
	if !auditRegion.MatchString(region) {
		region = t.Region
	}
	return AuditRow{
		Region: region, EventID: clip(ev.ID, 128), EventName: clip(ev.Name, 128), Service: clip(ev.Service, 64),
		EventTime: ev.Time, ResourceType: clip(r.Type, 128), ResourceID: r.ID,
		ActorKind: kind, ActorID: clip(ev.ActorID, 128), ActorName: clip(ev.ActorName, 128),
		AccessKey: provisioncontract.MaskAccessKey(ev.AccessKeyID), SourceIP: clip(ev.SourceIP, 64),
		Detail: detail, StackID: stackID, RunID: runID,
	}
}

// clip 去掉控制字符并按字节数截断（不截断在多字节字符中间）。
func clip(s string, maxBytes int) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, ""))
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && s[cut]&0xC0 == 0x80 {
		cut--
	}
	return s[:cut]
}
