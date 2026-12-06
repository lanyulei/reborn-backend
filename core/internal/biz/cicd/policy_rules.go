package biz

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// ---------------------------------------------------------------------------
// 策略规则：七种预置类型的参数结构、校验、合并口径与判定（纯函数；用例层只负责取数、豁免与记命中）。
// params 的 JSON 形状写在 api/cicd/v1/policy.proto 的服务注释里，这里是唯一实现。
// ---------------------------------------------------------------------------

// policyStepPrefix 策略注入的步骤名前缀（界面据此标识「不可去除」）。
const policyStepPrefix = "[policy] "

// defaultPolicyTZ 发布窗口的缺省时区。
const defaultPolicyTZ = "Asia/Shanghai"

// policyStepParams required_step：必含步骤。
type policyStepParams struct {
	Name     string         `json:"name,omitempty"`
	Uses     string         `json:"uses,omitempty"`
	With     map[string]any `json:"with,omitempty"`
	Run      string         `json:"run,omitempty"`
	Image    string         `json:"image,omitempty"`
	Position string         `json:"position,omitempty"`
}

// key 去重键：内置步骤按 scope/name（忽略版本），脚本按内容。
func (p policyStepParams) key() string {
	if p.Uses != "" {
		scope, name, _, _ := cc.ParseUses(p.Uses)
		return scope + "/" + name
	}
	return "run:" + strings.TrimSpace(p.Run)
}

// step 注入用的步骤定义。
func (p policyStepParams) step() cc.StepSpec {
	name := p.Name
	if name == "" {
		if p.Uses != "" {
			_, name, _, _ = cc.ParseUses(p.Uses)
		} else {
			name = "required step"
		}
	}
	st := cc.StepSpec{Name: policyStepPrefix + name, Uses: p.Uses, Run: p.Run, Image: p.Image}
	if len(p.With) > 0 {
		st.With = make(map[string]string, len(p.With))
		for k, v := range p.With {
			st.With[k] = fmt.Sprint(v)
		}
	}
	return st
}

// policyAllowlistParams image_allowlist：镜像前缀白名单。
type policyAllowlistParams struct {
	Prefixes []string `json:"prefixes"`
}

// policyGateParams quality_gate：质量门禁阈值（nil = 不检查）。
type policyGateParams struct {
	MaxFailedTests *int32   `json:"max_failed_tests,omitempty"`
	MinCoverage    *float64 `json:"min_coverage,omitempty"`
	MaxCritical    *int32   `json:"max_critical,omitempty"`
	MaxHigh        *int32   `json:"max_high,omitempty"`
}

// policySourceParams source_restriction：受保护分支。
type policySourceParams struct {
	ProtectedBranches []string `json:"protected_branches"`
	AllowTags         *bool    `json:"allow_tags,omitempty"`
	EnvClasses        []string `json:"env_classes,omitempty"`
}

// policyWindowParams release_window：发布窗口与封网。
type policyWindowParams struct {
	TZ         string         `json:"tz,omitempty"`
	Windows    []policyWindow `json:"windows,omitempty"`
	Freeze     []policyFreeze `json:"freeze,omitempty"`
	EnvClasses []string       `json:"env_classes,omitempty"`
}

// policyWindow 一个允许发布的时间窗：days 为周几（0 = 周日；空 = 每天），start / end 为 HH:MM（end 小于 start 表示跨夜）。
type policyWindow struct {
	Days  []int  `json:"days,omitempty"`
	Start string `json:"start"`
	End   string `json:"end"`
}

// policyFreeze 一个封网区间（RFC3339，含 from、不含 to）。
type policyFreeze struct {
	From   time.Time `json:"from"`
	To     time.Time `json:"to"`
	Reason string    `json:"reason,omitempty"`
}

// policyScopeParams auto_deploy_scope：platform/deploy 允许的环境类别。
type policyScopeParams struct {
	EnvClasses []string `json:"env_classes"`
}

// policyRollbackParams rollback_approval：回滚是否免审批。
type policyRollbackParams struct {
	SkipApproval bool `json:"skip_approval"`
}

var hhmmPattern = regexp.MustCompile(`^([01][0-9]|2[0-3]):[0-5][0-9]$`)

// decodeParams 把 jsonb 参数解到对应结构（拒绝未知字段，便于发现拼写错误）。
func decodeParams(params map[string]any, out any) error {
	raw, err := json.Marshal(params)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(out)
}

// parsePolicyParams 解析并校验某类型的参数；错误是面向用户的说明。
func parsePolicyParams(kind string, params map[string]any) (any, error) {
	if params == nil {
		params = map[string]any{}
	}
	switch kind {
	case cc.PolicyRequiredStep:
		var p policyStepParams
		if err := decodeParams(params, &p); err != nil {
			return nil, fmt.Errorf("params: %s", err.Error())
		}
		switch {
		case p.Uses == "" && strings.TrimSpace(p.Run) == "":
			return nil, fmt.Errorf("params: either uses or run is required")
		case p.Uses != "" && strings.TrimSpace(p.Run) != "":
			return nil, fmt.Errorf("params: uses and run are mutually exclusive")
		case p.Uses != "":
			if scope, _, _, ok := cc.ParseUses(p.Uses); !ok || scope != "builtin" {
				return nil, fmt.Errorf("params: uses must be builtin/<name>@<ver>")
			}
		case p.Image == "":
			return nil, fmt.Errorf("params: image is required for a run step")
		case !cc.ValidImage(p.Image):
			return nil, fmt.Errorf("params: image %q is invalid", p.Image)
		}
		if p.Position == "" {
			p.Position = "first"
		}
		if p.Position != "first" && p.Position != "last" {
			return nil, fmt.Errorf("params: position must be first or last")
		}
		if len(p.Name) > 48 {
			return nil, fmt.Errorf("params: name is too long")
		}
		return &p, nil
	case cc.PolicyImageAllowlist:
		var p policyAllowlistParams
		if err := decodeParams(params, &p); err != nil {
			return nil, fmt.Errorf("params: %s", err.Error())
		}
		if len(p.Prefixes) == 0 || len(p.Prefixes) > 50 {
			return nil, fmt.Errorf("params: prefixes must have 1-50 entries")
		}
		for i, pre := range p.Prefixes {
			p.Prefixes[i] = strings.TrimSpace(pre)
			if p.Prefixes[i] == "" || len(p.Prefixes[i]) > 255 || strings.ContainsAny(p.Prefixes[i], " \t\r\n") {
				return nil, fmt.Errorf("params: prefix %q is invalid", pre)
			}
		}
		return &p, nil
	case cc.PolicyQualityGate:
		var p policyGateParams
		if err := decodeParams(params, &p); err != nil {
			return nil, fmt.Errorf("params: %s", err.Error())
		}
		if p.MaxFailedTests == nil && p.MinCoverage == nil && p.MaxCritical == nil && p.MaxHigh == nil {
			return nil, fmt.Errorf("params: at least one threshold is required")
		}
		if (p.MaxFailedTests != nil && *p.MaxFailedTests < 0) || (p.MaxCritical != nil && *p.MaxCritical < 0) || (p.MaxHigh != nil && *p.MaxHigh < 0) ||
			(p.MinCoverage != nil && (*p.MinCoverage < 0 || *p.MinCoverage > 100)) {
			return nil, fmt.Errorf("params: thresholds must be non-negative (coverage 0-100)")
		}
		return &p, nil
	case cc.PolicySourceRestriction:
		var p policySourceParams
		if err := decodeParams(params, &p); err != nil {
			return nil, fmt.Errorf("params: %s", err.Error())
		}
		if len(p.ProtectedBranches) == 0 || len(p.ProtectedBranches) > 50 {
			return nil, fmt.Errorf("params: protected_branches must have 1-50 entries")
		}
		if err := validEnvClasses(p.EnvClasses); err != nil {
			return nil, err
		}
		return &p, nil
	case cc.PolicyReleaseWindow:
		var p policyWindowParams
		if err := decodeParams(params, &p); err != nil {
			return nil, fmt.Errorf("params: %s", err.Error())
		}
		if p.TZ == "" {
			p.TZ = defaultPolicyTZ
		}
		if _, err := time.LoadLocation(p.TZ); err != nil {
			return nil, fmt.Errorf("params: unknown timezone %q", p.TZ)
		}
		if len(p.Windows) > 20 || len(p.Freeze) > 50 {
			return nil, fmt.Errorf("params: too many windows or freeze periods")
		}
		for _, w := range p.Windows {
			if !hhmmPattern.MatchString(w.Start) || !hhmmPattern.MatchString(w.End) || w.Start == w.End {
				return nil, fmt.Errorf("params: window start / end must be HH:MM and differ")
			}
			for _, d := range w.Days {
				if d < 0 || d > 6 {
					return nil, fmt.Errorf("params: window days must be 0-6 (0 = Sunday)")
				}
			}
		}
		for _, f := range p.Freeze {
			if f.From.IsZero() || f.To.IsZero() || !f.To.After(f.From) {
				return nil, fmt.Errorf("params: freeze period must have from < to (RFC3339)")
			}
		}
		if err := validEnvClasses(p.EnvClasses); err != nil {
			return nil, err
		}
		return &p, nil
	case cc.PolicyAutoDeployScope:
		var p policyScopeParams
		if err := decodeParams(params, &p); err != nil {
			return nil, fmt.Errorf("params: %s", err.Error())
		}
		if len(p.EnvClasses) == 0 {
			return nil, fmt.Errorf("params: env_classes is required")
		}
		if err := validEnvClasses(p.EnvClasses); err != nil {
			return nil, err
		}
		return &p, nil
	case cc.PolicyRollbackApproval:
		var p policyRollbackParams
		if err := decodeParams(params, &p); err != nil {
			return nil, fmt.Errorf("params: %s", err.Error())
		}
		return &p, nil
	case cc.PolicyRequireSignature, cc.PolicyRequireSBOM:
		return parseSupplyChainParams(kind, params)
	}
	return nil, fmt.Errorf("unknown policy kind %q", kind)
}

func validEnvClasses(classes []string) error {
	for _, c := range classes {
		if !cc.ValidEnvClass(c) {
			return fmt.Errorf("params: env class %q is invalid", c)
		}
	}
	return nil
}

// classApplies 规则是否作用于该环境类别（env_classes 为空 = 只对生产类）。
func classApplies(classes []string, class string) bool {
	if len(classes) == 0 {
		return class == cc.EnvProd
	}
	return containsStr(classes, class)
}

// ---------------------------------------------------------------------------
// 合并口径（下级只能收紧）
// ---------------------------------------------------------------------------

// mergeGates 质量门禁取最严：上限取最小、下限取最大。
func mergeGates(list []*policyGateParams) policyGateParams {
	var out policyGateParams
	minI := func(cur, v *int32) *int32 {
		if v == nil {
			return cur
		}
		if cur == nil || *v < *cur {
			c := *v
			return &c
		}
		return cur
	}
	for _, p := range list {
		out.MaxFailedTests = minI(out.MaxFailedTests, p.MaxFailedTests)
		out.MaxCritical = minI(out.MaxCritical, p.MaxCritical)
		out.MaxHigh = minI(out.MaxHigh, p.MaxHigh)
		if p.MinCoverage != nil && (out.MinCoverage == nil || *p.MinCoverage > *out.MinCoverage) {
			c := *p.MinCoverage
			out.MinCoverage = &c
		}
	}
	return out
}

// mergeSteps 必含步骤取并集（按去重键，先出现的为准）。
func mergeSteps(list []*policyStepParams) []*policyStepParams {
	seen := map[string]struct{}{}
	var out []*policyStepParams
	for _, p := range list {
		if _, dup := seen[p.key()]; dup {
			continue
		}
		seen[p.key()] = struct{}{}
		out = append(out, p)
	}
	return out
}

// mergeSkip 回滚免审批：各级都为真才免审批。
func mergeSkip(list []*policyRollbackParams) bool {
	if len(list) == 0 {
		return false
	}
	for _, p := range list {
		if !p.SkipApproval {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// 判定
// ---------------------------------------------------------------------------

// hasStep 规格里是否已有该必含步骤（任一 runner 作业）。
func hasStep(spec *cc.Spec, rs *policyStepParams) bool {
	for _, j := range spec.Jobs {
		if j.Kind != cc.JobKindRunner {
			continue
		}
		for _, st := range j.Steps {
			if (policyStepParams{Uses: st.Uses, Run: st.Run}).key() == rs.key() {
				return true
			}
		}
	}
	return false
}

// injectStep 把必含步骤注入规格：first = 首个 runner 作业、紧随开头的 checkout 之后；last = 最后一个 runner 作业末尾。
// 目标是矩阵作业时注入它的全部组合（它们是同一个作业的展开，只注入一条等于其余组合绕过了策略）。
// 返回注入到的作业名（矩阵作业为原名）；没有 runner 作业返回空。
func injectStep(spec *cc.Spec, rs *policyStepParams) string {
	first, last := -1, -1
	for i := range spec.Jobs {
		if spec.Jobs[i].Kind != cc.JobKindRunner {
			continue
		}
		if first < 0 {
			first = i
		}
		last = i
	}
	if first < 0 {
		return ""
	}
	target := first
	if rs.Position == "last" {
		target = last
	}
	for _, i := range matrixSiblings(spec, target) {
		j := &spec.Jobs[i]
		st := rs.step()
		if rs.Position == "last" {
			j.Steps = append(j.Steps, st)
			continue
		}
		at := 0
		for at < len(j.Steps) {
			scope, name, _, _ := cc.ParseUses(j.Steps[at].Uses)
			if scope != "builtin" || name != "checkout" {
				break
			}
			at++
		}
		j.Steps = append(j.Steps[:at], append([]cc.StepSpec{st}, j.Steps[at:]...)...)
	}
	return firstNonEmpty(spec.Jobs[target].MatrixOf, spec.Jobs[target].Name)
}

// imagesOutside 不在白名单前缀内的镜像（作业 / 步骤 / 服务；变量先展开）。
func imagesOutside(spec *cc.Spec, vars map[string]string, prefixes []string) []string {
	allowed := func(img string) bool {
		for _, p := range prefixes {
			if strings.HasPrefix(img, p) {
				return true
			}
		}
		return false
	}
	var out []string
	seen := map[string]struct{}{}
	check := func(img string) {
		img = strings.TrimSpace(cc.Expand(img, vars))
		if img == "" || allowed(img) {
			return
		}
		if _, dup := seen[img]; !dup {
			seen[img] = struct{}{}
			out = append(out, img)
		}
	}
	for _, j := range spec.Jobs {
		if j.Kind != cc.JobKindRunner {
			continue
		}
		check(j.Image)
		for _, st := range j.Steps {
			check(st.Image)
		}
		for _, svc := range j.Services {
			check(svc.Image)
		}
	}
	return out
}

// deployTargets 规格里 platform/deploy 作业的目标环境名（变量已展开）。
func deployTargets(spec *cc.Spec, vars map[string]string) []string {
	var out []string
	for _, j := range spec.Jobs {
		if j.Kind != cc.JobKindPlatform {
			continue
		}
		if scope, name, _, ok := cc.ParseUses(j.Uses); !ok || scope != "platform" || name != "deploy" {
			continue
		}
		if env := strings.TrimSpace(cc.Expand(j.With["environment"], vars)); env != "" {
			out = append(out, env)
		}
	}
	return out
}

// gateViolation 质量门禁：返回首个不满足的说明；空 = 通过。设定了阈值却没有对应报告也算不通过。
func gateViolation(p *policyGateParams, r *cc.Reports) string {
	if r == nil {
		r = &cc.Reports{}
	}
	if p.MaxFailedTests != nil {
		switch {
		case r.Tests == nil:
			return "缺少测试报告（builtin/junit）"
		case r.Tests.Failed > *p.MaxFailedTests:
			return fmt.Sprintf("失败用例 %d 条，超过上限 %d", r.Tests.Failed, *p.MaxFailedTests)
		}
	}
	if p.MinCoverage != nil {
		switch {
		case r.Coverage == nil:
			return "缺少覆盖率报告（builtin/coverage）"
		case r.Coverage.Percent < *p.MinCoverage:
			return fmt.Sprintf("覆盖率 %.1f%%，低于下限 %.1f%%", r.Coverage.Percent, *p.MinCoverage)
		}
	}
	if p.MaxCritical != nil || p.MaxHigh != nil {
		if r.Vulns == nil {
			return "缺少漏洞扫描报告（builtin/trivy）"
		}
		if p.MaxCritical != nil && r.Vulns.Critical > *p.MaxCritical {
			return fmt.Sprintf("严重漏洞 %d 个，超过上限 %d", r.Vulns.Critical, *p.MaxCritical)
		}
		if p.MaxHigh != nil && r.Vulns.High > *p.MaxHigh {
			return fmt.Sprintf("高危漏洞 %d 个，超过上限 %d", r.Vulns.High, *p.MaxHigh)
		}
	}
	return ""
}

// sourceViolation 来源限制：版本的构建引用须是受保护分支（或标签，allow_tags 缺省为真）。
func sourceViolation(p *policySourceParams, v *Version) string {
	if v == nil || v.Ref == "" {
		return "版本没有构建分支信息，不能发布到受限环境"
	}
	if strings.HasPrefix(v.Ref, "refs/tags/") {
		if p.AllowTags == nil || *p.AllowTags {
			return ""
		}
		return fmt.Sprintf("版本 %s 由标签构建，该环境只允许受保护分支（%s）构建的版本", v.Name, strings.Join(p.ProtectedBranches, ", "))
	}
	branch := strings.TrimPrefix(v.Ref, "refs/heads/")
	if cc.MatchGlob(p.ProtectedBranches, branch) {
		return ""
	}
	return fmt.Sprintf("版本 %s 构建于分支 %s，不在受保护分支（%s）内", v.Name, branch, strings.Join(p.ProtectedBranches, ", "))
}

// windowViolation 发布窗口：封网区间内一律拒绝；有窗口时须落在某个窗口内。
func windowViolation(p *policyWindowParams, now time.Time) string {
	for _, f := range p.Freeze {
		if !now.Before(f.From) && now.Before(f.To) {
			reason := f.Reason
			if reason == "" {
				reason = "封网"
			}
			return fmt.Sprintf("%s（%s 至 %s）", reason, f.From.In(now.Location()).Format("01-02 15:04"), f.To.In(now.Location()).Format("01-02 15:04"))
		}
	}
	if len(p.Windows) == 0 {
		return ""
	}
	tz := p.TZ
	if tz == "" {
		tz = defaultPolicyTZ
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		loc = time.UTC
	}
	local := now.In(loc)
	hm := local.Format("15:04")
	for _, w := range p.Windows {
		if w.Start < w.End {
			if dayIn(w.Days, local.Weekday()) && hm >= w.Start && hm < w.End {
				return ""
			}
			continue
		}
		// 跨夜：当天 start 之后，或次日 end 之前（按窗口起始日判定周几）。
		if hm >= w.Start && dayIn(w.Days, local.Weekday()) {
			return ""
		}
		if hm < w.End && dayIn(w.Days, (local.Weekday()+6)%7) {
			return ""
		}
	}
	var desc []string
	for _, w := range p.Windows {
		desc = append(desc, fmt.Sprintf("%s %s-%s", dayNames(w.Days), w.Start, w.End))
	}
	return fmt.Sprintf("当前时间 %s（%s）不在发布窗口内：%s", local.Format("01-02 15:04"), tz, strings.Join(desc, "；"))
}

func dayIn(days []int, d time.Weekday) bool {
	if len(days) == 0 {
		return true
	}
	for _, x := range days {
		if time.Weekday(x) == d {
			return true
		}
	}
	return false
}

var weekdayZh = []string{"日", "一", "二", "三", "四", "五", "六"}

func dayNames(days []int) string {
	if len(days) == 0 {
		return "每天"
	}
	sorted := append([]int(nil), days...)
	sort.Ints(sorted)
	var out []string
	for _, d := range sorted {
		if d >= 0 && d < 7 {
			out = append(out, "周"+weekdayZh[d])
		}
	}
	return strings.Join(out, "、")
}
