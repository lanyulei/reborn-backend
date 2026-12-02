package biz

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	bizassistant "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
)

// ---------------------------------------------------------------------------
// 裁决 / 观察 / 改写（设计 §5.2、§5.3：参数校验、捕获模式、指标时间窗、自动通过申请、日志截尾、先前产出打标）
// ---------------------------------------------------------------------------

// decide 每次工具调用前的裁决。
func (s *runState) decide(_ context.Context, tc *bizassistant.ToolCall, raw json.RawMessage) bizassistant.HeadlessDecision {
	s.mu.Lock()
	defer s.mu.Unlock()
	args := map[string]any{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &args); err != nil {
			return bizassistant.HeadlessDecision{Reason: "参数不是合法的 JSON 对象"}
		}
	}
	approve := func(rewrite map[string]any) bizassistant.HeadlessDecision {
		d := bizassistant.HeadlessDecision{Approve: true}
		if rewrite != nil {
			d.Rewrite, _ = json.Marshal(rewrite)
		}
		return d
	}
	write := func(rewrite map[string]any) bizassistant.HeadlessDecision {
		d := approve(rewrite)
		if s.dryRun {
			d.Approve, d.Capture = false, true
		}
		return d
	}
	reject := func(format string, a ...any) bizassistant.HeadlessDecision {
		return bizassistant.HeadlessDecision{Reason: fmt.Sprintf(format, a...)}
	}
	// 故障域的按故障接口：id 一律换成当前故障的 UUID（模型常把故障编号当 id）。
	if incidentScoped(tc.ToolName) {
		args["id"] = s.inc.ID
	}
	// 读工具只能读本次运行里出现过的对象：参数里每一个对象 ID 都须来自故障上下文或此前工具的输出。
	// 无人值守运行时模型读到的文字（告警标签、资源名称、工单内容……）可能被注入「去读某某对象」的指令，
	// 不加这道闸它就能借机器账号的权限读任意对象再把内容带出来。写工具各自校验，不在此列。
	if !tc.Write {
		if key, id := s.unknownObjectRef(args); key != "" {
			return reject("参数 %s 引用了本次运行里没有出现过的对象 %s：只能读取故障上下文或此前工具输出里出现过的对象", key, id)
		}
	}
	switch tc.ToolName {
	case toolQueryRange:
		return approve(s.clampWindow(args, "start", "end", true))
	case toolQueryInstant:
		return approve(s.clampInstant(args))
	case toolK8sMetrics:
		return approve(s.clampWindow(args, "start", "end", false))
	case toolAddFinding:
		if s.findingDone {
			return reject("本次运行已写入发现，不要重复写入；如需补充请用 IncidentService_AddComment")
		}
		f, ok := args["finding"].(map[string]any)
		if !ok {
			return reject("finding 必须是对象")
		}
		title := strings.TrimSpace(str(f["title"]))
		if title == "" {
			return reject("finding.title 不能为空")
		}
		f["title"] = clip(title, maxFindingTitle)
		f["conclusion"] = clip(str(f["conclusion"]), maxFindingText)
		f["nextStep"] = clip(firstStr(f, "nextStep", "next_step"), maxNextStep)
		delete(f, "next_step")
		f["confidence"] = clampInt(f["confidence"], 0, 100)
		f["evidence"] = strList(f["evidence"], maxEvidence)
		f["runId"] = s.run.ID
		delete(f, "run_id")
		args["id"], args["finding"] = s.inc.ID, f
		s.finding = &Finding{Title: f["title"].(string), Conclusion: f["conclusion"].(string), Confidence: i32(f["confidence"].(int)), Evidence: f["evidence"].([]string), NextStep: f["nextStep"].(string)}
		if s.dryRun {
			s.findingDone = true
		}
		return write(args)
	case "IncidentService_AddComment":
		if s.comments >= maxComments {
			return reject("本次运行的评论已达上限（%d）", maxComments)
		}
		if strings.TrimSpace(str(args["text"])) == "" {
			return reject("text 不能为空")
		}
		args["id"], args["text"] = s.inc.ID, clip(strings.TrimSpace(str(args["text"])), maxCommentText)
		delete(args, "fileIds")
		delete(args, "file_ids")
		s.comments++
		return write(args)
	case toolMarkChange:
		ref := strings.TrimSpace(firstStr(args, "refId", "ref_id"))
		if ref == "" || !s.knownIn(seenChange, ref) {
			return reject("ref_id 必须是本次运行里 ListChanges / 故障上下文返回过的变更")
		}
		args["id"], args["refId"] = s.inc.ID, ref
		delete(args, "ref_id")
		args["relation"] = clampInt(args["relation"], 0, 2)
		if note := firstStr(args, "note", "reason"); note != "" {
			args["note"] = clip(note, maxFindingText)
		}
		delete(args, "reason")
		return write(args)
	case toolAttachAlerts:
		ids := strList(firstAny(args, "alertIds", "alert_ids"), maxAttach)
		if len(ids) == 0 {
			return reject("alert_ids 不能为空")
		}
		for _, id := range ids {
			if !s.knownIn(seenAlert, id) {
				return reject("alert_ids 里的 %s 不是本次运行里出现过的告警", id)
			}
		}
		args["id"], args["alertIds"] = s.inc.ID, ids
		delete(args, "alert_ids")
		return write(args)
	case toolCreateProposal:
		if s.proposals >= maxProposals {
			return reject("本次运行的建议已达上限（%d）", maxProposals)
		}
		pb := firstStr(args, "playbookId", "playbook_id")
		if pb == "" || !s.knownIn(seenPlaybook, pb) {
			return reject("只能引用故障上下文里推荐预案的 playbook_id")
		}
		delete(args, "action")
		delete(args, "approve")
		args["id"], args["playbookId"] = s.inc.ID, pb
		delete(args, "playbook_id")
		args["stepIndex"] = clampInt(firstAny(args, "stepIndex", "step_index"), 0, 19)
		delete(args, "step_index")
		args["reason"] = clip(str(args["reason"]), maxFindingText)
		ev := strList(args["evidence"], maxEvidence-1)
		args["evidence"] = append(ev, "agent_run:"+s.run.ID)
		args["autoEligible"] = s.autoEligible()
		args["autoMaxTargets"] = s.profile.Spec.Auto.MaxTargets
		// 允许自动执行的环境一并交给故障侧：它按靶标在资源管理里的真实环境再核一遍（这里的判定只看得到
		// 工具输出里出现过的环境）。
		args["autoEnvs"] = s.profile.Spec.Auto.Envs
		delete(args, "auto_eligible")
		delete(args, "auto_max_targets")
		delete(args, "auto_envs")
		s.proposals++
		return write(args)
	case toolCreateDocument:
		if s.profile.Spec.Kind != KindPostmortem {
			return reject("只有经验沉淀类 Profile 可以新建知识文档")
		}
		if s.documents >= 1 {
			return reject("本次运行已创建过知识草稿，不要重复创建")
		}
		if s.profile.Spec.KnowledgeSpaceID == "" {
			return reject("Profile 未配置知识空间")
		}
		title := strings.TrimSpace(str(args["title"]))
		if title == "" {
			return reject("title 不能为空")
		}
		args["spaceId"] = s.profile.Spec.KnowledgeSpaceID
		delete(args, "space_id")
		args["title"] = clip(title, maxFindingTitle)
		args["content"] = clip(str(args["content"]), maxDocContent)
		args["summary"] = clip(str(args["summary"]), 1000)
		args["tags"] = strList(args["tags"], 10)
		args["source"], args["sourceRef"], args["publish"] = "postmortem", s.inc.ID, false
		delete(args, "source_ref")
		delete(args, "ownerId")
		delete(args, "owner_id")
		delete(args, "slug")
		// 写入计数在成功之后才累加（见 observe / absorb / rebuildState）：裁决时就 +1 的话，首次调用
		// 失败（标签超长、命中敏感信息、回环超时、5xx）后模型重试会被拒，任务以「无结论」收场。
		if s.dryRun {
			// 干跑不真正建文档，但按「已创建」处理：否则结论阶段识别不出产出，经验沉淀类 Profile 的
			// 干跑恒为「无结论」（与诊断类干跑对 AddFinding 的处理一致）。
			s.findingDone = true
			s.finding = &Finding{Title: clip(title, maxFindingTitle), Conclusion: "（干跑）将创建知识草稿「" + clip(title, maxFindingTitle) + "」，供人工审阅发布"}
		}
		return write(args)
	default:
		if tc.Write {
			return reject("写工具 %s 不在本次运行允许的范围内", tc.ToolName)
		}
		if incidentScoped(tc.ToolName) {
			return approve(args)
		}
		return approve(nil)
	}
}

// unknownObjectRef 找出参数里第一个不认识的对象 ID（形如 UUID 的字符串，不在本次运行见过的对象集合里），
// 返回它所在的参数名与取值；都认识返回空。嵌套的对象与数组一并检查（深度封顶）。
func (s *runState) unknownObjectRef(args map[string]any) (key, id string) {
	var walk func(k string, v any, depth int) bool
	walk = func(k string, v any, depth int) bool {
		if depth > 6 {
			return false
		}
		switch t := v.(type) {
		case string:
			if uuidPattern.MatchString(t) && len(t) == 36 && !s.known(t) {
				key, id = k, t
				return true
			}
		case []any:
			for _, item := range t {
				if walk(k, item, depth+1) {
					return true
				}
			}
		case map[string]any:
			for ck, cv := range t {
				if walk(ck, cv, depth+1) {
					return true
				}
			}
		}
		return false
	}
	walk("", args, 0)
	return key, id
}

// known 对象 ID 是否在本次运行里出现过（故障自身与它的业务、上下文与工具输出里的对象）。
func (s *runState) known(id string) bool {
	id = strings.ToLower(strings.TrimSpace(id))
	if id == strings.ToLower(s.inc.ID) || (s.inc.BusinessID != "" && id == strings.ToLower(s.inc.BusinessID)) {
		return true
	}
	_, ok := s.seen[id]
	return ok
}

// incidentScoped 报告工具是否为故障域的「按故障 ID」接口（路径里带故障 id）；列表 / 检索类除外。
func incidentScoped(tool string) bool {
	if !strings.HasPrefix(tool, "Incident") {
		return false
	}
	switch tool {
	case "IncidentService_ListIncidents", "IncidentService_SearchIncidents", "IncidentService_ListCandidates",
		"IncidentService_ListIncidentsByAlert", "IncidentService_ListIncidentOptions", "IncidentService_CreateIncident",
		"IncidentConfigService_ListPlaybooks", "IncidentConfigService_ListBusinesses", "IncidentConfigService_ListRules":
		return false
	}
	return !strings.HasPrefix(tool, "IncidentConfigService_")
}

// window 指标查询允许的时间窗 [故障发生 − 30 分钟, 解决（或现在）+ 30 分钟]。
func (s *runState) window() (time.Time, time.Time) {
	lo := s.inc.OccurTime.Add(-metricWindow)
	hi := time.Now().Add(metricWindow)
	if s.inc.ResolveTime != nil {
		hi = s.inc.ResolveTime.Add(metricWindow)
	}
	return lo, hi
}

// clampWindow 把区间查询的起止夹在允许的时间窗内；withStep 时步长按窗口给定（monitor 的 step_s）。
func (s *runState) clampWindow(args map[string]any, startKey, endKey string, withStep bool) map[string]any {
	lo, hi := s.window()
	start, end := parseTime(args[startKey]), parseTime(args[endKey])
	if start.IsZero() || start.Before(lo) {
		start = lo
	}
	if end.IsZero() || end.After(hi) {
		end = hi
	}
	if !end.After(start) {
		start, end = lo, hi
	}
	args[startKey], args[endKey] = start.UTC().Format(time.RFC3339), end.UTC().Format(time.RFC3339)
	if withStep {
		step := int(end.Sub(start).Seconds() / 200)
		if step < 15 {
			step = 15
		}
		args["stepS"] = step
		delete(args, "step_s")
	}
	return args
}

// clampInstant 即时查询的时间点夹在允许的时间窗内。缺省（以及模型给出未来时刻时）取「窗口内最新的
// 时刻」= min(上界, 现在)：未解决故障的上界是 now+30min（给后续的恢复态留的），直接取上界等于以未来
// 时刻查询，Prometheus 的回看窗口里没有样本，结果恒为空，验证阶段的结论因此失真。
func (s *runState) clampInstant(args map[string]any) map[string]any {
	lo, hi := s.window()
	latest := time.Now()
	if hi.Before(latest) {
		latest = hi
	}
	at := parseTime(args["time"])
	if at.IsZero() || at.After(latest) {
		at = latest
	}
	if at.Before(lo) {
		at = lo
	}
	args["time"] = at.UTC().Format(time.RFC3339)
	return args
}

// transform 成功输出的改写：日志类工具按行截尾；故障上下文 / 时间线里 Agent 先前产出打标。
func (s *runState) transform(tc *bizassistant.ToolCall, output json.RawMessage) json.RawMessage {
	if len(output) > transformMaxBytes {
		return nil
	}
	switch {
	case strings.HasSuffix(tc.ToolName, "Log") || strings.HasSuffix(tc.ToolName, "Logs"):
		return tailLogs(output)
	case tc.ToolName == toolGetContext || tc.ToolName == "IncidentService_ListTimeline":
		if !bytes.Contains(output, []byte(`"actorType":3`)) && !bytes.Contains(output, []byte(`"actorType": 3`)) {
			return nil
		}
		return markAgentEvents(output)
	}
	return nil
}

// tailLogs 把输出里较长的多行字符串字段只保留尾部：至多 logTailLines 行、且不超过 logTailMaxBytes 字节。
// 日志越新越有价值，而通用截断会砍掉尾部；只按行数留的话，行稍长（均长超过 160 字节）时留下的 200 行
// 仍超过通用截断的阈值，最新的日志照样被切掉。
func tailLogs(output json.RawMessage) json.RawMessage {
	if len(output) < logTailMinBytes {
		return nil
	}
	var v any
	if err := json.Unmarshal(output, &v); err != nil {
		return nil
	}
	changed := false
	var walk func(any) any
	walk = func(x any) any {
		switch t := x.(type) {
		case map[string]any:
			for k, val := range t {
				t[k] = walk(val)
			}
			return t
		case []any:
			for i := range t {
				t[i] = walk(t[i])
			}
			return t
		case string:
			if len(t) < logTailMinBytes || !strings.Contains(t, "\n") {
				return t
			}
			lines := strings.Split(t, "\n")
			kept := tailWithin(lines, logTailLines, logTailMaxBytes)
			if len(kept) == len(lines) && len(kept[0]) == len(lines[0]) {
				return t
			}
			changed = true
			return fmt.Sprintf("（日志共 %d 行，只保留最后 %d 行）\n", len(lines), len(kept)) + strings.Join(kept, "\n")
		}
		return x
	}
	v = walk(v)
	if !changed {
		return nil
	}
	out, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return out
}

// tailWithin 从尾部保留至多 maxLines 行、合计不超过 maxBytes 字节（含换行）；最后一行自己就超出预算时
// 保留它的尾部（按 UTF-8 字符边界切）。lines 非空。
func tailWithin(lines []string, maxLines, maxBytes int) []string {
	from, size := len(lines), 0
	for from > 0 && len(lines)-from < maxLines {
		n := len(lines[from-1]) + 1
		if size+n > maxBytes {
			break
		}
		size += n
		from--
	}
	if from < len(lines) {
		return lines[from:]
	}
	last := lines[len(lines)-1]
	cut := len(last) - maxBytes
	for cut < len(last) && !utf8.RuneStart(last[cut]) {
		cut++
	}
	return []string{last[cut:]}
}

// markAgentEvents 给时间线里操作者类型为 Agent（3）的记录加标记：它们是待验证的假设，不是事实。
func markAgentEvents(output json.RawMessage) json.RawMessage {
	var v any
	if err := json.Unmarshal(output, &v); err != nil {
		return nil
	}
	changed := false
	var walk func(any, int)
	walk = func(x any, depth int) {
		if depth > 6 {
			return
		}
		switch t := x.(type) {
		case map[string]any:
			if at, ok := t["actorType"]; ok && clampInt(at, 0, 9) == 3 {
				if _, has := t["note"]; !has {
					t["note"] = agentPriorNote
					changed = true
				}
				if d, ok := t["detail"].(map[string]any); ok {
					if f, ok := d["finding"].(map[string]any); ok {
						if title, ok := f["title"].(string); ok && !strings.HasPrefix(title, agentPriorNote) {
							f["title"] = agentPriorNote + " " + title
							changed = true
						}
					}
					if text, ok := d["text"].(string); ok && text != "" && !strings.HasPrefix(text, agentPriorNote) {
						d["text"] = agentPriorNote + " " + text
						changed = true
					}
				}
			}
			for _, val := range t {
				walk(val, depth+1)
			}
		case []any:
			for _, item := range t {
				walk(item, depth+1)
			}
		}
	}
	walk(v, 0)
	if !changed {
		return nil
	}
	out, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return out
}

// observe 成功的工具调用：收集输出里出现过的对象 ID 与环境编码；记录指标 / 诊断类证据与产出引用。
func (s *runState) observe(tc *bizassistant.ToolCall, output json.RawMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch tc.ToolName {
	case toolAddFinding:
		s.findingDone = true
		var resp struct {
			Item struct {
				ID string `json:"id"`
			} `json:"item"`
		}
		if json.Unmarshal(output, &resp) == nil && resp.Item.ID != "" {
			s.run.FindingEventID = resp.Item.ID
		}
	case toolCreateProposal:
		var resp struct {
			Proposal struct {
				ID    string `json:"id"`
				Title string `json:"title"`
			} `json:"proposal"`
		}
		if json.Unmarshal(output, &resp) == nil && resp.Proposal.ID != "" {
			s.proposalsRefs = append(s.proposalsRefs, Ref{ID: resp.Proposal.ID, Name: resp.Proposal.Title})
		}
	case toolCreateDocument:
		// 经验沉淀：知识草稿 ID 记为「发现」产出（运行状态据此判成功）。走到这里调用已经成功，
		// 计入「一次运行只建一篇」的上限。
		s.documents++
		var resp struct {
			Document struct {
				ID    string `json:"id"`
				Title string `json:"title"`
			} `json:"document"`
		}
		if json.Unmarshal(output, &resp) == nil && resp.Document.ID != "" {
			s.findingDone = true
			s.run.FindingEventID = resp.Document.ID
			s.finding = &Finding{Title: resp.Document.Title, Conclusion: "知识草稿已创建（待人工审阅发布）：" + resp.Document.ID}
		}
	}
	if strings.HasPrefix(tc.ToolName, "MonitorDatasourceService_Query") || strings.HasPrefix(tc.ToolName, "K8sInsightService_Diagnose") || tc.ToolName == toolK8sMetrics {
		s.metricEvid = true
	}
	s.collectSources(tc.ToolName, output)
	if len(s.seen) < maxSeenIDs {
		for _, id := range uuidPattern.FindAllString(string(output), maxSeenIDs-len(s.seen)) {
			s.seen[strings.ToLower(id)] = struct{}{}
		}
	}
	var v any
	if json.Unmarshal(output, &v) == nil {
		collectEnvs(v, s.envs, 0)
	}
}

// recordDenied 记录一次 403：incident 业务层的拒绝（租约被释放 / 被占用）只结束本次任务；授权中间件的拒绝计入权限收回。
func (s *runState) recordDenied(d bizassistant.HeadlessDenied) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deniedCalls = append(s.deniedCalls, DeniedCall{Tool: d.Tool, Reason: d.Reason, Message: d.Message})
	switch {
	case d.Reason == "INCIDENT_FORBIDDEN":
		s.leaseLost = true
	case !strings.HasPrefix(d.Reason, "INCIDENT_"):
		s.authDenied = true
	}
}

// knownIn 对象 ID 是否来自指定来源（变更只认 ListChanges / 上下文的 changes，告警只认故障的关联告警，预案只认上下文推荐）。
func (s *runState) knownIn(category, id string) bool {
	_, ok := s.seenBy[category][strings.ToLower(strings.TrimSpace(id))]
	return ok
}

func (s *runState) addSource(category, id string) {
	id = strings.ToLower(strings.TrimSpace(id))
	if id == "" || len(s.seenBy[category]) >= maxSeenIDs {
		return
	}
	if s.seenBy == nil {
		s.seenBy = map[string]map[string]struct{}{}
	}
	if s.seenBy[category] == nil {
		s.seenBy[category] = map[string]struct{}{}
	}
	s.seenBy[category][id] = struct{}{}
}

// collectSources 从故障上下文 / 关联告警 / 变更列表的输出里按来源收集对象 ID。
func (s *runState) collectSources(tool string, output json.RawMessage) {
	switch tool {
	case toolGetContext:
		var v struct {
			Alerts []struct {
				AlertID string `json:"alertId"`
			} `json:"alerts"`
			Changes []struct {
				RefID string `json:"refId"`
			} `json:"changes"`
			Playbooks []struct {
				ID string `json:"id"`
			} `json:"playbooks"`
		}
		if json.Unmarshal(output, &v) != nil {
			return
		}
		for _, a := range v.Alerts {
			s.addSource(seenAlert, a.AlertID)
		}
		for _, c := range v.Changes {
			s.addSource(seenChange, c.RefID)
		}
		for _, p := range v.Playbooks {
			s.addSource(seenPlaybook, p.ID)
		}
	case "IncidentService_ListIncidentAlerts":
		var v struct {
			Items []struct {
				AlertID string `json:"alertId"`
			} `json:"items"`
		}
		if json.Unmarshal(output, &v) == nil {
			for _, a := range v.Items {
				s.addSource(seenAlert, a.AlertID)
			}
		}
	case "IncidentService_ListChanges":
		var v struct {
			Items []struct {
				RefID string `json:"refId"`
			} `json:"items"`
		}
		if json.Unmarshal(output, &v) == nil {
			for _, c := range v.Items {
				s.addSource(seenChange, c.RefID)
			}
		}
	}
}

// autoEligible Agent 侧的自动通过条件：Profile 开启且未熔断、发现置信度达标、有指标 / 诊断类证据、
// 观察到的全部资源环境都在允许集合内（没观察到环境信息时不申请）。靶标数由故障侧按 auto_max_targets 判定。
func (s *runState) autoEligible() bool {
	a := s.profile.Spec.Auto
	if !a.Enabled || s.profile.BreakerOpen || s.finding == nil || s.finding.Confidence < a.MinConfidence {
		return false
	}
	if a.RequireMetricEvidence && !s.metricEvid {
		return false
	}
	if len(s.envs) == 0 {
		return false
	}
	for env := range s.envs {
		allowed := false
		for _, e := range a.Envs {
			if strings.EqualFold(e, env) {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
	}
	return true
}

// collectEnvs 递归收集 JSON 里键为 env 的字符串值（深度封顶）。
func collectEnvs(v any, out map[string]struct{}, depth int) {
	if depth > 8 {
		return
	}
	switch t := v.(type) {
	case map[string]any:
		for k, val := range t {
			if k == "env" {
				if s, ok := val.(string); ok && s != "" {
					out[s] = struct{}{}
				}
				continue
			}
			collectEnvs(val, out, depth+1)
		}
	case []any:
		for _, item := range t {
			collectEnvs(item, out, depth+1)
		}
	}
}
