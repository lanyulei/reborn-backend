package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
	"unicode/utf8"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// 字段权限取值（流程节点的 formPermissions）；hidden 的判定在流程引擎一侧（FormAccess.Hidden）。
const (
	permEditable = "editable"
	permRequired = "required"
)

const (
	// EventSLABreached SLA 超时通知的事件类型（通知域按它匹配路由与模板；载荷 events.TicketSLABreached）。
	EventSLABreached = events.TicketSLABreachedEvent
	// slaBatch 单轮巡检处理的超时条数。
	slaBatch = 50
	// slaSeverity SLA 超时通知的事件级别（warning）。
	slaSeverity int32 = 2
	// notifyChunk 单个通知事件的显式收件上限（与 notify 入参约束一致）。
	notifyChunk = 20
	// maxNoticeTitle 通知标题的字节上限（通知域限 255 字节，留出余量）。
	maxNoticeTitle = 240
	// defaultStatsDays / maxStatsDays 统计窗口的缺省与上限（天）。
	defaultStatsDays = 30
	maxStatsDays     = 366
	// statsTTL / statsCacheSize 统计结果的进程内缓存时长与条数上限。
	statsTTL       = 30 * time.Second
	statsCacheSize = 64
	// slaMaxSkips 单轮巡检连续失败这么多张即收手、整轮报错等下一轮（系统性故障，不是个别工单的问题）。
	slaMaxSkips = 5
	// slaRetryBase 处理失败的工单第 n 次失败后暂缓 n × slaRetryBase 再试；slaMaxAttempts 次仍失败即按已通知放弃
	//（原因留在 sla_error）。状态记在表里（sla_attempts / sla_next_time），多实例共享、重启不丢。
	slaRetryBase         = 10 * time.Minute
	slaMaxAttempts int32 = 6
)

// applySLA 按模板里与工单优先级匹配的 SLA 规则算出响应 / 解决时限，并记下升级通知对象。
func (uc *Usecase) applySLA(ctx context.Context, tpl *Template, t *Ticket) error {
	i := slices.IndexFunc(tpl.SLA, func(r SLARule) bool { return r.Priority == t.Priority })
	if i < 0 {
		return nil
	}
	rule := tpl.SLA[i]
	var err error
	if rule.Response != nil {
		if t.ResponseDue, err = uc.ext.Deadlines.Due(ctx, t.CreateTime, *rule.Response); err != nil {
			return err
		}
	}
	if rule.Resolve != nil {
		if t.ResolveDue, err = uc.ext.Deadlines.Due(ctx, t.CreateTime, *rule.Resolve); err != nil {
			return err
		}
	}
	t.SLAEscalate = tpl.SLAEscalate
	return nil
}

// checkResourceLink 按模板的关联资源要求核对提单携带的资源数：不允许关联时不得携带、
// 要求必填时至少一个。
func checkResourceLink(tpl *Template, ids []string) error {
	switch {
	case len(ids) > maxResources || (tpl.CILink == CILinkNone && len(ids) > 0):
		return detail(ErrFormInvalid, "this template does not accept linked resources")
	case tpl.CILink == CILinkRequired && len(ids) == 0:
		return detail(ErrFormInvalid, "at least one resource must be linked")
	}
	return nil
}

// prepareRefs 在提单事务之外校验表单里平台数据字段的取值（见 checkRefs）。模板不存在 / 已停用留给事务内
// 统一报出。
func (uc *Usecase) prepareRefs(ctx context.Context, p CreateParams) (*refCheck, error) {
	// 没有表单数据（告警转工单等）或没有登记任何来源：不可能有平台数据字段的取值，省掉这次模板读取。
	if len(p.Data) == 0 || len(uc.ext.Refs) == 0 {
		return nil, nil
	}
	tpl, err := uc.catalog.GetTemplate(ctx, p.TemplateID)
	if err != nil {
		if errors.Is(err, ErrTemplateNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if tpl.Status != TemplateEnabled || !slices.ContainsFunc(tpl.Form, func(f FormField) bool { return f.Type == formschema.TypeRef }) {
		return nil, nil
	}
	return uc.checkRefs(ctx, p.Creator, tpl.Form, normalizeRefData(tpl.Form, p.Data, true), nil)
}

// refKeep 表单数据里平台数据字段现有的取值（字段码 → 标识）：改表单时它们不重新校验。
func refKeep(form []FormField, data map[string]any) map[string][]string {
	var keep map[string][]string
	for i := range form {
		f := &form[i]
		if f.Type != formschema.TypeRef {
			continue
		}
		if ids, _ := refValues(data[f.Code]); len(ids) > 0 {
			if keep == nil {
				keep = map[string][]string{}
			}
			keep[f.Code] = ids
		}
	}
	return keep
}

// prepareResources 在提单事务之外校验并解析关联的 CMDB 资源：每一个都须是提单人有权查看的
// 资源。必须在事务外调用（见 create 的说明）；模板不存在 / 已停用留给事务内统一报出。
func (uc *Usecase) prepareResources(ctx context.Context, p CreateParams) ([]Resource, error) {
	ids := p.ResourceIDs
	if len(ids) == 0 {
		return nil, nil
	}
	tpl, err := uc.catalog.GetTemplate(ctx, p.TemplateID)
	if err != nil {
		if errors.Is(err, ErrTemplateNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if tpl.Status != TemplateEnabled {
		return nil, nil
	}
	if err := checkResourceLink(tpl, ids); err != nil {
		return nil, err
	}
	resources, err := uc.ext.Resources.Resolve(ctx, p.Creator, ids)
	if err != nil {
		return nil, err
	}
	if len(resources) != len(ids) {
		return nil, detail(ErrFormInvalid, "a linked resource does not exist or is not accessible to you")
	}
	return resources, nil
}

// applyFormAccess 按查看者在流程上的身份处理表单：提单人与管理视图看到全部；只是处理人 /
// 抄送人时，去掉对他隐藏的字段（定义与取值都不返回）。他当前有待处理的任务时带上各字段
// 的权限，供页面决定哪些可改。
func (uc *Usecase) applyFormAccess(ctx context.Context, d *Detail, userID string) error {
	t := d.Ticket
	if t.InstanceID == "" {
		return nil
	}
	fa, err := uc.ext.Flows.FormAccess(ctx, t.InstanceID, userID)
	if err != nil {
		return err
	}
	if fa.Pending {
		d.Permissions = fa.Permissions
		d.CanEditForm = slices.ContainsFunc(t.Form, func(f FormField) bool {
			p := fa.Permissions[f.Code]
			return p == permEditable || p == permRequired
		})
	}
	hidden, all, err := uc.access.concealedFields(ctx, t, userID, fa)
	if err != nil {
		return err
	}
	if all {
		// 流程图已无法解析，判断不了哪些字段该对他隐藏：整张表单都不给（宁可少给）。
		t.Form, t.Data = nil, map[string]any{}
		return nil
	}
	if len(hidden) == 0 {
		return nil
	}
	t.Form = slices.DeleteFunc(slices.Clone(t.Form), func(f FormField) bool { return slices.Contains(hidden, f.Code) })
	t.Data = maps.Clone(t.Data)
	for _, code := range hidden {
		delete(t.Data, code)
	}
	return nil
}

// UpdateForm 当前处理人补充 / 修改表单：只能改流程当前环节标为可编辑 / 必填的字段。改动在
// 锁住流程实例的同一事务里写入工单并同步到流程变量。
func (uc *Usecase) UpdateForm(ctx context.Context, id, userID string, data map[string]any) error {
	t, err := uc.access.visible(ctx, id, userID)
	if err != nil {
		return err
	}
	// 平台数据字段：新选的对象在事务之外校验（原来就有的不重新校验）；事务内按锁住的数据复核。
	data = normalizeRefData(t.Form, data, false)
	refs, err := uc.checkRefs(ctx, userID, t.Form, data, refKeep(t.Form, t.Data))
	if err != nil {
		return err
	}
	err = uc.ext.Flows.Amend(ctx, t.InstanceID, userID, func(ctx context.Context, tx txrun.Tx, perms map[string]string) (map[string]any, error) {
		form, current, err := uc.ext.Ops.LockFormTx(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		// 按改动后的取值判断显示条件：不显示的字段不能改。
		preview := maps.Clone(current)
		if preview == nil {
			preview = map[string]any{}
		}
		maps.Copy(preview, data)
		hidden := hiddenFields(form, preview)
		editable := make([]FormField, 0, len(form))
		for _, f := range form {
			if p := perms[f.Code]; (p == permEditable || p == permRequired) && !hidden[f.Code] {
				editable = append(editable, f)
			}
		}
		if len(editable) == 0 {
			return nil, ErrFormLocked
		}
		// 只按可编辑的字段校验：传了别的字段即「未定义的键」被拒绝。
		if err := checkRaw(editable, data); err != nil {
			return nil, err
		}
		changed, err := formschema.Validate(schemaFields(editable), data, true)
		if err != nil {
			var fe *formschema.Error
			if errors.As(err, &fe) {
				return nil, detail(ErrFormInvalid, fe.Error())
			}
			return nil, err
		}
		// 平台数据字段：新选的对象须都在事务外的预校验里通过（原来就有的值除外，按锁住的数据算）。
		if name, ok := refs.covers(editable, changed, refKeep(form, current)); !ok {
			return nil, detail(ErrFormInvalid, fmt.Sprintf("field %q could not be verified, please try again", name))
		}
		// 模板里必填的字段可以改，但不能清空（提单时就必须有值）。
		for _, f := range editable {
			if _, sent := data[f.Code]; sent && f.Required && empty(changed[f.Code]) {
				return nil, detail(ErrFormInvalid, fmt.Sprintf("field %q is required and cannot be cleared", f.Name))
			}
		}
		merged := maps.Clone(current)
		if merged == nil {
			merged = map[string]any{}
		}
		vars := make(map[string]any, len(data))
		for code := range data {
			if v, ok := changed[code]; ok {
				merged[code], vars[code] = v, v
			} else { // 传 null：清空
				delete(merged, code)
				vars[code] = nil
			}
		}
		// 改动让某些字段不再显示：它们的值一并清掉（流程变量同步），不留下看不见的旧值。
		for code := range hiddenFields(form, merged) {
			if _, has := merged[code]; has {
				delete(merged, code)
				vars[code] = nil
			}
		}
		if _, err := validateSize(merged); err != nil {
			return nil, err
		}
		// 附件字段：新带上的文件绑定到工单（须是他本人刚上传的），拿掉的、以及随字段不再显示
		// 而清掉的文件作废。
		if err := uc.syncFieldFiles(ctx, tx, userID, id, form, current, merged); err != nil {
			return nil, err
		}
		if err := uc.ext.Ops.SetDataTx(ctx, tx, id, merged); err != nil {
			return nil, err
		}
		if err := uc.ext.Ops.AddRefLabelsTx(ctx, tx, id, refs.labels(editable, changed)); err != nil {
			return nil, err
		}
		// 资源字段里新选的资源补登记为关联资源（已关联的不重复写；改掉的不解除——它可能是提单时单独关联的）。
		if added := refs.resources(editable, changed); len(added) > 0 {
			linked, err := uc.ext.Ops.LinkedResourceIDsTx(ctx, tx, id)
			if err != nil {
				return nil, err
			}
			added = slices.DeleteFunc(added, func(r Resource) bool { return slices.Contains(linked, r.ID) })
			if err := uc.ext.Ops.LinkResourcesTx(ctx, tx, id, added); err != nil {
				return nil, err
			}
		}
		return vars, nil
	})
	if errors.Is(err, bizworkflow.ErrTaskNotAssignee) {
		return ErrFormLocked
	}
	return err
}

// validateSize 表单数据的大小与字符约束（与提单时一致）。
func validateSize(data map[string]any) ([]byte, error) {
	raw, err := json.Marshal(data)
	if err != nil || len(raw) > maxDataBytes {
		return nil, detail(ErrFormInvalid, "form data is too large")
	}
	return raw, nil
}

// Rate 提单人评价已结束的工单（每张一次）。
func (uc *Usecase) Rate(ctx context.Context, id, userID string, rating int32, comment string) error {
	ok, err := uc.ext.Insight.Rate(ctx, id, userID, rating, clean(comment))
	if err != nil {
		return err
	}
	if !ok {
		return ErrRatingUnavailable
	}
	return nil
}

// statsKey 统计缓存的键：窗口天数 + 分日时区。
type statsKey struct {
	days int32
	zone string
}

// statsEntry 一份缓存的统计结果（只读，过期后整体替换）。
type statsEntry struct {
	stats *Stats
	at    time.Time
}

// Stats 最近 days 天提交的工单的统计。zone 为趋势分日所用的时区（IANA 名称，如 Asia/Shanghai，
// 由页面传浏览器所在时区，这样「哪一天」与页面按本地日期补齐的日历一致）；窗口从该时区
// days-1 天前的零点开始，即恰好 days 个完整的自然日。zone 为空时沿用旧口径：按数据库会话
// 时区分日，窗口从 days-1 天前的此刻开始。
//
// 结果在进程内缓存 statsTTL：统计看板的每次打开都是对窗口内全部工单的一次聚合，短暂的
// 缓存把反复刷新 / 多人同时查看的开销摊成一次，代价是数字至多滞后 statsTTL。
func (uc *Usecase) Stats(ctx context.Context, days int32, zone string) (*Stats, error) {
	if days <= 0 {
		days = defaultStatsDays
	}
	days = min(days, maxStatsDays)
	now := time.Now()
	since := now.AddDate(0, 0, -int(days)+1)
	if zone != "" {
		loc, err := time.LoadLocation(zone)
		// "Local" 是 Go 进程自己的时区别名，数据库不认识。
		if err != nil || zone == "Local" {
			return nil, ErrTimezoneUnknown
		}
		// 规范成该时区的名称（LoadLocation 接受的名称即 IANA 名称，PostgreSQL 同样认识）。
		zone = loc.String()
		local := now.In(loc)
		since = time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, loc).AddDate(0, 0, -int(days)+1)
	}
	key := statsKey{days: days, zone: zone}
	uc.statsMu.Lock()
	entry, ok := uc.statsCache[key]
	uc.statsMu.Unlock()
	if ok && now.Sub(entry.at) < statsTTL {
		return entry.stats, nil
	}
	st, err := uc.ext.Insight.Stats(ctx, since, zone)
	if err != nil {
		return nil, err
	}
	st.Timezone = zone
	uc.statsMu.Lock()
	if uc.statsCache == nil || len(uc.statsCache) >= statsCacheSize {
		// 键空间有界（天数 × 时区），放满了整体清空即可，不值得做逐项淘汰。
		uc.statsCache = make(map[statsKey]statsEntry)
	}
	uc.statsCache[key] = statsEntry{stats: st, at: now}
	uc.statsMu.Unlock()
	return st, nil
}

// NotifySLA 巡检 SLA：为已超时且尚未通知的工单各发一条通知（当前处理人 + 升级对象；都没有
// 时发给流程管理员）。返回处理的条数（后台循环据此决定是否立即再跑一轮）。逐行事务（kit/workq.Drain）：
// 领取一张、打标记、写通知事件在同一事务里提交——要么都生效，要么都不生效，多实例并发也不会重复通知。
//
// 某一张处理失败（如它的流程数据读不出来）只回滚它自己，并在表里独立记一次失败（ParkBreach：第 n 次失败后
// n × slaRetryBase 再领，到 slaMaxAttempts 次即按已通知放弃、原因留在 sla_error），其余工单照常；暂缓状态在表里，
// 多实例共享、重启不丢。连续失败 slaMaxSkips 张视为系统性故障，本轮收手交给循环退避。
func (uc *Usecase) NotifySLA(ctx context.Context) (int, error) {
	return workq.Drain(ctx, uc.txs.WithinTx, workq.DrainOptions{Name: "ticket-sla", Batch: slaBatch, MaxConsecutiveFailures: slaMaxSkips},
		workq.RowHandler[SLABreach, txrun.Tx]{
			Claim: func(ctx context.Context, tx txrun.Tx, exclude []string) (*SLABreach, error) {
				breaches, err := uc.ext.Insight.ClaimBreachesTx(txrun.NewContext(ctx, tx), tx, 1, exclude)
				if err != nil || len(breaches) == 0 {
					return nil, err
				}
				return breaches[0], nil
			},
			ID: func(b *SLABreach) string { return b.TicketID },
			Process: func(ctx context.Context, tx txrun.Tx, b *SLABreach) error {
				return uc.notifyBreach(txrun.NewContext(ctx, tx), tx, b)
			},
			Fail: func(ctx context.Context, b *SLABreach, cause error) error {
				return workq.RecordFailure(ctx, uc.ext.Log, "ticket SLA notification", []any{"ticket", b.TicketID, "number", b.Number, "kind", b.Kind}, cause,
					func(ctx context.Context, reason string) (bool, error) {
						return uc.ext.Insight.ParkBreach(ctx, b, slaRetryBase, slaMaxAttempts, reason)
					})
			},
		})
}

// notifyBreach 为一条 SLA 超时写入通知事件。
func (uc *Usecase) notifyBreach(ctx context.Context, tx txrun.Tx, b *SLABreach) error {
	recipients := slices.Clone(b.Escalate)
	if b.InstanceID != "" {
		pending, err := uc.ext.Flows.PendingUsers(ctx, b.InstanceID)
		if err != nil {
			return err
		}
		recipients = append(recipients, pending...)
		if len(recipients) == 0 {
			// 没有升级对象、流程上此刻也没有待处理的人（停在定时 / 自动任务 / 等待信号上）：
			// 交给流程管理员，超时不能无声无息地过去。
			if recipients, err = uc.ext.Flows.Admins(ctx, b.InstanceID); err != nil {
				return err
			}
		}
	}
	slices.Sort(recipients)
	recipients = slices.Compact(recipients)
	if len(recipients) == 0 {
		// 确实无人可通知：标记照常保留（否则每一轮都会再领到它），留一条日志供排查。
		uc.ext.Log.WarnContext(ctx, "ticket SLA breached but nobody to notify", "ticket", b.TicketID, "number", b.Number, "kind", b.Kind)
		return nil
	}
	payload := events.TicketSLABreached{TicketID: b.TicketID, Number: b.Number, Title: b.Title, Kind: b.Kind, Creator: b.Creator}
	// 不设 GroupKey：事件带着明确的收件人，被通知域按分组聚合的话，摘要只发给路由自己的对象，
	// 这些收件人就收不到了。
	for chunk := range slices.Chunk(recipients, notifyChunk) {
		if _, err := uc.ext.Notify.NotifyEvent(ctx, tx, biznotify.Notice{
			BizID: biznotify.DefaultBizID, Severity: slaSeverity,
			Title: truncate(fmt.Sprintf("%s %s", b.Number, b.Title), maxNoticeTitle), Payload: payload,
			Recipients: chunk,
		}); err != nil {
			// 通知域以业务错误拒收这一条（内容不合其约束）：记日志后跳过，标记照常保留——
			// 重试也不会成功。其它错误（数据库故障等）交给巡检按「这一条失败」处理。
			var ke *kerrors.Error
			if errors.As(err, &ke) && ke.Code >= 400 && ke.Code < 500 {
				uc.ext.Log.WarnContext(ctx, "ticket SLA notification rejected", "ticket", b.TicketID, "kind", b.Kind, "error", err)
				return nil
			}
			return err
		}
	}
	return nil
}

// truncate 截到至多 n 字节且不切断字符（通知标题按字节限长：按字符数截会让多字节文字超限）。
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
