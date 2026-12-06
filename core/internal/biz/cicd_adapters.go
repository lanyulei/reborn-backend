package biz

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	cicdv1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/wire"
	"gopkg.in/yaml.v3"
)

// 本文件是持续交付域（cicd）对 system / k8s / ticket / workflow / notify / incident 域的适配器：都是经端口或
// 「调用对方已有用例」，单向依赖 cicd → 其他域；incident 只经只读端口读发布记录。登记点有两个：流程引擎的监听器
// （NewWorkflowListeners：发布审批就是一张普通工单）与故障域的变更来源（NewIncidentChangeSources）。

// CicdProviderSet 持续交付域的跨域适配器。
var CicdProviderSet = wire.NewSet(
	NewCicdPermissions, NewCicdAccounts, NewCicdSelfRoles, NewCicdDeployer, NewCicdApprovals, NewCicdNotifier, NewCicdSiteURL, NewCicdClock,
	NewCicdHostJobs,
	NewCicdAdvisor, NewMonitorChangeMarks, NewCicdAlertProbe,
)

// ---------------------------------------------------------------------------
// system：接口权限 / 账号 / 专属角色
// ---------------------------------------------------------------------------

// cicdGates 持续交付：运行流水线、发起发布、跳过晋级顺序（管理交付数据范围的人）、查看全部运行（管理端）。
type cicdGates struct{ run, release, skip, viewAll, gitopsExternal bizsystem.PermissionGate }

// NewCicdPermissions 构造持续交付域的接口权限判定器（每个都是 AuthzUsecase.Gate 的一行转发）。
func NewCicdPermissions(authz *bizsystem.AuthzUsecase) bizcicd.Permissions {
	return cicdGates{
		run:     authz.Gate(cicdv1.OperationCicdPipelineServiceRunCicdPipeline),
		release: authz.Gate(cicdv1.OperationCicdReleaseServiceCreateCicdRelease),
		skip:    authz.Gate(cicdv1.OperationCicdProjectServiceReplaceCicdRoleScope),
		viewAll: authz.Gate(cicdv1.OperationCicdRunServiceListCicdWebhookDeliveries),
		// 绑定外部配置仓库（权限目录元素 cicd.app.gitops_external）。
		gitopsExternal: authz.Gate(cicdv1.OperationCicdApplicationServiceCheckCicdExternalGitopsRepo),
	}
}

func (g cicdGates) CanRun(ctx context.Context, userID string) (bool, error) {
	return g.run(ctx, userID)
}

func (g cicdGates) CanRelease(ctx context.Context, userID string) (bool, error) {
	return g.release(ctx, userID)
}

func (g cicdGates) CanSkipPromotion(ctx context.Context, userID string) (bool, error) {
	return g.skip(ctx, userID)
}

func (g cicdGates) CanViewAllRuns(ctx context.Context, userID string) (bool, error) {
	return g.viewAll(ctx, userID)
}

func (g cicdGates) CanBindExternalGitOps(ctx context.Context, userID string) (bool, error) {
	return g.gitopsExternal(ctx, userID)
}

// cicdAccounts 账号状态与「按邮箱 / 用户名找人」（代码平台账号映射的自动匹配）。
type cicdAccounts struct {
	authz *bizsystem.AuthzUsecase
	users *bizsystem.UserUsecase
}

// NewCicdAccounts 构造账号适配器。
func NewCicdAccounts(authz *bizsystem.AuthzUsecase, users *bizsystem.UserUsecase) bizcicd.Accounts {
	return cicdAccounts{authz: authz, users: users}
}

// Active implements bizcicd.Accounts.
func (a cicdAccounts) Active(ctx context.Context, userID string) (bool, error) {
	return a.authz.Active(ctx, userID)
}

// FindByEmailOrName implements bizcicd.Accounts：先按邮箱精确匹配，再按用户名精确匹配（都不区分大小写）。
func (a cicdAccounts) FindByEmailOrName(ctx context.Context, email, name string) (string, error) {
	for _, kw := range []string{strings.TrimSpace(email), strings.TrimSpace(name)} {
		if kw == "" {
			continue
		}
		// 精确匹配（模糊搜索取前 20 条再比对，短用户名会被别人的子串命中挤掉）。
		users, _, err := a.users.List(ctx, bizsystem.UserFilter{Keyword: kw, Exact: true}, 1, 20)
		if err != nil {
			return "", err
		}
		for _, u := range users {
			if strings.EqualFold(u.Email, kw) || strings.EqualFold(u.Username, kw) {
				return u.ID, nil
			}
		}
	}
	return "", nil
}

// cicdSelfRoles 用户专属角色：新建项目的人自动获得该项目的管理档位（数据范围记在这个角色上）。角色本身不带
// 任何菜单 / 接口权限——与容器平台的自助授权角色同一做法，但各域一个（互不影响对方的数据范围）。
type cicdSelfRoles struct {
	roles *bizsystem.RoleUsecase
	users *bizsystem.UserUsecase
	dir   *bizsystem.DirectoryUsecase
}

// NewCicdSelfRoles 构造专属角色适配器。
func NewCicdSelfRoles(roles *bizsystem.RoleUsecase, users *bizsystem.UserUsecase, dir *bizsystem.DirectoryUsecase) bizcicd.SelfRoles {
	return cicdSelfRoles{roles: roles, users: users, dir: dir}
}

// CicdSelfRoleCode 用户专属角色的标识：cicd_self_<用户 ID 去掉连字符>。
func CicdSelfRoleCode(userID string) string {
	return "cicd_self_" + strings.ReplaceAll(strings.ToLower(userID), "-", "")
}

// Ensure implements bizcicd.SelfRoles。幂等：角色已存在即复用，已绑定即不动。
func (s cicdSelfRoles) Ensure(ctx context.Context, userID string) (string, error) {
	code := CicdSelfRoleCode(userID)
	role, err := s.roles.GetByCode(ctx, code)
	if errors.Is(err, bizsystem.ErrRoleNotFound) {
		role, err = nil, nil
	}
	if err != nil {
		return "", err
	}
	if role == nil {
		names, _ := s.dir.UserNames(ctx, []string{userID})
		name := "交付项目: " + names[userID]
		if r := []rune(name); len(r) > 64 {
			name = string(r[:64])
		}
		role, err = s.roles.Create(ctx, &bizsystem.Role{Name: name, Code: code, Status: bizsystem.RoleStatusEnabled})
		if errors.Is(err, bizsystem.ErrRoleCodeExists) {
			role, err = s.roles.GetByCode(ctx, code)
		}
		if err != nil {
			return "", err
		}
	}
	if role.Status != bizsystem.RoleStatusEnabled {
		return "", errors.New("the self-service role of this user is disabled; ask an administrator to enable or remove role " + code)
	}
	if err := s.users.AddRole(ctx, userID, role.ID); err != nil {
		return "", err
	}
	return role.ID, nil
}

// ---------------------------------------------------------------------------
// k8s：部署
// ---------------------------------------------------------------------------

// cicdDeployer 以容器平台的用例实现部署：全部以真人（actor）身份经 PlaneUsecase.Call，数据范围、审计与变更审批
// 照常生效；集群要求审批时数据面返回 428 K8S_CHANGE_SUBMITTED，这里换算成变更单 ID 交给发布去等。
type cicdDeployer struct {
	plane    *bizk8s.PlaneUsecase
	clusters *bizk8s.ClusterUsecase
	changes  bizk8s.ChangeReader
}

// NewCicdDeployer 构造部署适配器。
func NewCicdDeployer(plane *bizk8s.PlaneUsecase, clusters *bizk8s.ClusterUsecase, changes bizk8s.ChangeReader) bizcicd.Deployer {
	return cicdDeployer{plane: plane, clusters: clusters, changes: changes}
}

// workloadGVR 工作负载类型 → 资源。
func workloadGVR(kind string) (kc.GVR, bool) {
	switch kind {
	case "Deployment":
		return kc.GVRDeployment, true
	case "StatefulSet":
		return kc.GVRStatefulSet, true
	case "DaemonSet":
		return kc.GVRDaemonSet, true
	case "CronJob":
		return kc.GVRCronJob, true
	case kc.RolloutKind:
		return kc.GVRRollout, true
	}
	return kc.GVR{}, false
}

func workloadRef(namespace string, ref bizcicd.WorkloadRef) (kc.Ref, error) {
	gvr, ok := workloadGVR(ref.Kind)
	if !ok {
		return kc.Ref{}, fmt.Errorf("%w: unsupported workload kind %q", bizcicd.ErrAppEnvInvalid, ref.Kind)
	}
	return kc.Ref{Group: gvr.Group, Version: gvr.Version, Resource: gvr.Resource, Namespace: namespace, Name: ref.Name}, nil
}

func (d cicdDeployer) call(ctx context.Context, actor, clusterID, op string, req, out any) error {
	raw, err := d.plane.Call(ctx, bizk8s.Caller{UserID: actor}, clusterID, op, req)
	if err != nil {
		return err
	}
	if out == nil || len(raw) == 0 {
		return nil
	}
	// 必须按 JSON 解码：契约类型只有 json 标签，用 yaml 解码时多词字段（resourceVersion / beforeYaml /
	// currentStepIndex …）对不上键名会被悄悄丢掉。UseNumber 保住整数，对象里的数字再由 plainNumbers 还原。
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("decode k8s plane response: %w", err)
	}
	if obj, ok := out.(*kc.ObjectResponse); ok {
		obj.Object, _ = plainNumbers(obj.Object).(map[string]any)
	}
	return nil
}

// plainNumbers 把 UseNumber 解出的 json.Number 还原成 int64 / float64（整数保持整数：对象随后会再序列化成 YAML
// 提交回集群，replicas: 2 不能变成 2.0 或科学计数法）。
func plainNumbers(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			x[k] = plainNumbers(e)
		}
	case []any:
		for i, e := range x {
			x[i] = plainNumbers(e)
		}
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	}
	return v
}

// ClusterOptions implements bizcicd.Deployer.
func (d cicdDeployer) ClusterOptions(ctx context.Context, userID string) ([]bizcicd.ClusterOption, error) {
	items, err := d.clusters.Options(ctx, userID)
	if err != nil {
		return nil, err
	}
	out := make([]bizcicd.ClusterOption, 0, len(items))
	for _, c := range items {
		out = append(out, bizcicd.ClusterOption{ID: c.ID, Name: c.Name, DisplayName: c.DisplayName, Env: c.Env})
	}
	return out, nil
}

// ClusterNames implements bizcicd.Deployer.
func (d cicdDeployer) ClusterNames(ctx context.Context, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	for _, id := range ids {
		c, err := d.clusters.Get(ctx, id)
		if errors.Is(err, bizk8s.ErrClusterNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		name := c.DisplayName
		if name == "" {
			name = c.Name
		}
		out[id] = name
	}
	return out, nil
}

// ClusterApprovalRequired implements bizcicd.Deployer.
func (d cicdDeployer) ClusterApprovalRequired(ctx context.Context, clusterID string) (bool, error) {
	c, err := d.clusters.Get(ctx, clusterID)
	if err != nil {
		return false, err
	}
	return c.ApprovalTemplateID != "", nil
}

// containersOf 从对象里取容器名 → 镜像（Deployment / StatefulSet / DaemonSet 走 spec.template，CronJob 走 spec.jobTemplate）。
func containersOf(obj map[string]any, kind string) map[string]string {
	path := []string{"spec", "template", "spec", "containers"}
	if kind == "CronJob" {
		path = []string{"spec", "jobTemplate", "spec", "template", "spec", "containers"}
	}
	var cur any = obj
	for _, key := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = m[key]
	}
	list, _ := cur.([]any)
	out := make(map[string]string, len(list))
	for _, c := range list {
		m, _ := c.(map[string]any)
		name, _ := m["name"].(string)
		image, _ := m["image"].(string)
		if name != "" {
			out[name] = image
		}
	}
	return out
}

func (d cicdDeployer) getObject(ctx context.Context, actor, clusterID, namespace string, ref bizcicd.WorkloadRef) (*kc.ObjectResponse, error) {
	r, err := workloadRef(namespace, ref)
	if err != nil {
		return nil, err
	}
	var obj kc.ObjectResponse
	if err := d.call(ctx, actor, clusterID, kc.OpGet, kc.ObjectRequest{Ref: r}, &obj); err != nil {
		if e := kerrors.FromError(err); e != nil && e.Code == 404 {
			return nil, bizcicd.ErrWorkloadNotFound
		}
		return nil, rolloutError(err)
	}
	return &obj, nil
}

// Workload implements bizcicd.Deployer.
func (d cicdDeployer) Workload(ctx context.Context, actor, clusterID, namespace string, ref bizcicd.WorkloadRef) (*bizcicd.WorkloadInfo, error) {
	ref, err := d.rolloutTemplateRef(ctx, actor, clusterID, namespace, ref)
	if err != nil {
		return nil, err
	}
	obj, err := d.getObject(ctx, actor, clusterID, namespace, ref)
	if err != nil {
		return nil, err
	}
	return &bizcicd.WorkloadInfo{Containers: containersOf(obj.Object, ref.Kind), YAML: obj.YAML}, nil
}

// PreviewImage implements bizcicd.Deployer：把镜像改进对象后 dry-run apply，拿到变更前后的 YAML。
func (d cicdDeployer) PreviewImage(ctx context.Context, actor, clusterID, namespace string, ref bizcicd.WorkloadRef, image string) (string, string, error) {
	ref, err := d.rolloutTemplateRef(ctx, actor, clusterID, namespace, ref)
	if err != nil {
		return "", "", err
	}
	obj, err := d.getObject(ctx, actor, clusterID, namespace, ref)
	if err != nil {
		return "", "", err
	}
	path := []string{"spec", "template", "spec", "containers"}
	if ref.Kind == "CronJob" {
		path = []string{"spec", "jobTemplate", "spec", "template", "spec", "containers"}
	}
	var cur any = obj.Object
	for _, key := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			return "", "", bizcicd.ErrWorkloadNotFound
		}
		cur = m[key]
	}
	list, _ := cur.([]any)
	for i, c := range list {
		m, _ := c.(map[string]any)
		name, _ := m["name"].(string)
		if (ref.Container == "" && i == 0) || name == ref.Container {
			m["image"] = image
		}
	}
	raw, err := yaml.Marshal(obj.Object)
	if err != nil {
		return "", "", err
	}
	r, _ := workloadRef(namespace, ref)
	var preview kc.PreviewResponse
	if err := d.call(ctx, actor, clusterID, kc.OpPreview, kc.ApplyRequest{Ref: r, YAML: string(raw), ResourceVersion: obj.ResourceVersion}, &preview); err != nil {
		return "", "", err
	}
	return preview.BeforeYAML, preview.AfterYAML, nil
}

// submitted 把数据面「已转为变更单」的 428 换算成部署结果。
func submitted(err error) (*bizcicd.DeployResult, error) {
	if changeID, _, number, ok := bizk8s.Submitted(err); ok {
		return &bizcicd.DeployResult{ChangeID: changeID, TicketNumber: number}, nil
	}
	return nil, err
}

// SetImage implements bizcicd.Deployer.
func (d cicdDeployer) SetImage(ctx context.Context, actor, clusterID, namespace string, ref bizcicd.WorkloadRef, image string) (*bizcicd.DeployResult, error) {
	r, err := workloadRef(namespace, ref)
	if err != nil {
		return nil, err
	}
	if err := d.call(ctx, actor, clusterID, kc.OpSetImage, kc.SetImageRequest{Ref: r, Container: ref.Container, Image: image}, nil); err != nil {
		return submitted(rolloutError(err))
	}
	return &bizcicd.DeployResult{Changed: true}, nil
}

// ApplyManifest implements bizcicd.Deployer.
func (d cicdDeployer) ApplyManifest(ctx context.Context, actor, clusterID, namespace, manifest string) (*bizcicd.DeployResult, error) {
	var resp kc.ManifestResponse
	if err := d.call(ctx, actor, clusterID, kc.OpManifestApply, kc.ManifestRequest{YAML: manifest, Namespace: namespace}, &resp); err != nil {
		return submitted(err)
	}
	if !resp.OK {
		var problems []string
		for _, it := range resp.Items {
			if it.Error != "" {
				problems = append(problems, it.Kind+"/"+it.Ref.Name+": "+it.Error)
			}
		}
		return nil, fmt.Errorf("manifest apply failed: %s", strings.Join(problems, "; "))
	}
	return &bizcicd.DeployResult{Changed: true}, nil
}

// HelmPreview implements bizcicd.Deployer：helm-preview（只读，不走审批）。
func (d cicdDeployer) HelmPreview(ctx context.Context, actor, clusterID, namespace string, req bizcicd.HelmRequest) (*bizcicd.HelmPreviewResult, error) {
	var resp kc.HelmPreviewResponse
	in := kc.HelmApplyRequest{Namespace: namespace, Name: req.ReleaseName, RepoID: req.RepoID, Chart: req.Chart, Version: req.Version, ChartArchive: req.Archive, ChartSource: req.Source, Values: req.Values, Upgrade: true}
	if err := d.call(ctx, actor, clusterID, kc.OpHelmPreview, in, &resp); err != nil {
		// 按升级预检时 Release 不存在返回 404：改按安装预检（首次发布）。
		if e := kerrors.FromError(err); e == nil || e.Code != http.StatusNotFound {
			return nil, err
		}
		in.Upgrade = false
		if err := d.call(ctx, actor, clusterID, kc.OpHelmPreview, in, &resp); err != nil {
			return nil, err
		}
		return &bizcicd.HelmPreviewResult{Installed: false, Manifest: resp.Manifest}, nil
	}
	installed := resp.Upgrade || resp.CurrentManifest != "" || resp.CurrentChart != ""
	return &bizcicd.HelmPreviewResult{Installed: installed, Manifest: resp.Manifest, CurrentManifest: resp.CurrentManifest, CurrentChart: resp.CurrentChart}, nil
}

// HelmApply implements bizcicd.Deployer：Release 不存在走 helm-install，否则 helm-upgrade；两者都是写操作，集群要求
// 审批时由 k8s 域转成变更单（428 → ChangeID）。
func (d cicdDeployer) HelmApply(ctx context.Context, actor, clusterID, namespace string, req bizcicd.HelmRequest, installed bool) (*bizcicd.DeployResult, error) {
	op := kc.OpHelmInstall
	if installed {
		op = kc.OpHelmUpgrade
	}
	var resp kc.HelmApplyResponse
	in := kc.HelmApplyRequest{Namespace: namespace, Name: req.ReleaseName, RepoID: req.RepoID, Chart: req.Chart, Version: req.Version, ChartArchive: req.Archive, ChartSource: req.Source, Values: req.Values}
	if err := d.call(ctx, actor, clusterID, op, in, &resp); err != nil {
		return submitted(err)
	}
	if resp.Pending {
		return &bizcicd.DeployResult{Pending: true}, nil
	}
	if resp.Status != "" && resp.Status != "deployed" {
		return nil, fmt.Errorf("helm %s finished with status %s: %s", strings.TrimPrefix(op, "helm-"), resp.Status, resp.Notes)
	}
	return &bizcicd.DeployResult{Changed: true}, nil
}

// HelmStatus implements bizcicd.Deployer：helm-get；不存在按 Found=false 返回。
func (d cicdDeployer) HelmStatus(ctx context.Context, actor, clusterID, namespace, release string) (*bizcicd.HelmState, error) {
	var resp kc.HelmReleaseDetail
	if err := d.call(ctx, actor, clusterID, kc.OpHelmGet, kc.HelmReleaseRequest{Namespace: namespace, Name: release}, &resp); err != nil {
		if e := kerrors.FromError(err); e != nil && e.Code == http.StatusNotFound {
			return &bizcicd.HelmState{}, nil
		}
		return nil, err
	}
	return &bizcicd.HelmState{Found: true, Status: resp.Release.Status, Revision: resp.Release.Revision, Message: resp.Release.Description}, nil
}

// Change implements bizcicd.Deployer.
func (d cicdDeployer) Change(ctx context.Context, changeID string) (*bizcicd.ChangeState, error) {
	c, err := d.changes.Get(ctx, changeID)
	if err != nil {
		return nil, err
	}
	st := &bizcicd.ChangeState{Message: c.Message}
	switch c.Status {
	case kc.ChangeSucceeded:
		st.Finished, st.Succeeded = true, true
	case kc.ChangeFailed, kc.ChangeRejected, kc.ChangeCancelled, kc.ChangeExpired:
		st.Finished = true
		if st.Message == "" {
			st.Message = map[int32]string{kc.ChangeFailed: "变更执行失败", kc.ChangeRejected: "变更审批未通过", kc.ChangeCancelled: "变更已撤回", kc.ChangeExpired: "变更批准后超期未执行"}[c.Status]
		}
	}
	return st, nil
}

// Health implements bizcicd.Deployer.
func (d cicdDeployer) Health(ctx context.Context, actor, clusterID, namespace string, ref bizcicd.WorkloadRef) (*bizcicd.WorkloadHealth, error) {
	r, err := workloadRef(namespace, ref)
	if err != nil {
		return nil, err
	}
	var diag kc.WorkloadDiagnosis
	if err := d.call(ctx, actor, clusterID, kc.OpDiagnoseWorkload, kc.ObjectRequest{Ref: r}, &diag); err != nil {
		if e := kerrors.FromError(err); e != nil && e.Code == 404 {
			return nil, bizcicd.ErrWorkloadNotFound
		}
		return nil, err
	}
	h := &bizcicd.WorkloadHealth{Desired: diag.Desired, Ready: diag.Ready, Updated: diag.Updated, Available: diag.Available}
	var msgs []string
	for _, c := range diag.Conditions {
		if c.Status == "False" && c.Message != "" {
			msgs = append(msgs, c.Type+": "+c.Message)
		}
	}
	for _, p := range diag.AbnormalPods {
		if p.Reason != "" {
			msgs = append(msgs, p.Name+": "+p.Reason)
		}
	}
	if len(msgs) > 3 {
		msgs = msgs[:3]
	}
	h.Message = strings.Join(msgs, "；")
	return h, nil
}

// ---------------------------------------------------------------------------
// ticket / workflow：发布审批
// ---------------------------------------------------------------------------

// cicdApprovals 以工单端口实现发布审批（文本怎么填进表单、模板能否由系统代填的规则在工单域）。
type cicdApprovals struct {
	port *TicketPort
	txs  txrun.Manager
}

// NewCicdApprovals 构造发布审批的工单适配器。
func NewCicdApprovals(port *TicketPort, txs txrun.Manager) bizcicd.Approvals {
	return cicdApprovals{port: port, txs: txs}
}

func approvalUnavailable(msg string) error {
	return kerrors.New(int(bizcicd.ErrApprovalUnavailable.Code), bizcicd.ErrApprovalUnavailable.Reason, msg)
}

// CheckTemplate implements bizcicd.Approvals.
func (a cicdApprovals) CheckTemplate(ctx context.Context, templateID string) (string, error) {
	tpl, err := a.port.Reader.GetTemplate(ctx, templateID)
	if err != nil {
		if errors.Is(err, bizticket.ErrTemplateNotFound) {
			return "", approvalUnavailable("the ticket template does not exist")
		}
		return "", err
	}
	if problem := bizticket.CheckTextFillable(tpl, bizcicd.TicketFieldCodes); problem != "" {
		return "", approvalUnavailable(problem)
	}
	return tpl.Name, nil
}

// Create implements bizcicd.Approvals：只填模板里有的、本系统认识的文本字段。发起即结束时（审批节点被自动跳过）
// 放行与否按严格口径补查流程结论——以「通过」结束却没有人真的审批过就不算通过。
func (a cicdApprovals) Create(ctx context.Context, t bizcicd.ApprovalTicket) (id, number string, finished, granted bool, err error) {
	fields := make(map[string]string, len(t.Fields))
	for _, code := range bizcicd.TicketFieldCodes {
		fields[code] = t.Fields[code]
	}
	ticket, err := a.port.Tickets.CreateWithText(ctx, bizticket.CreateParams{
		TemplateID: t.TemplateID, Title: t.Title, Priority: 2, Creator: t.Creator, RequestID: t.RequestID,
	}, fields, "")
	if err != nil {
		if errors.Is(err, bizticket.ErrTemplateNotFound) {
			return "", "", false, false, approvalUnavailable("the ticket template used for approval no longer exists")
		}
		if e := kerrors.FromError(err); e != nil && e.Code >= 400 && e.Code < 500 {
			return "", "", false, false, approvalUnavailable("the approval ticket could not be created: " + e.Message)
		}
		return "", "", false, false, err
	}
	finished = ticket.Status != bizticket.StatusProcessing
	if finished {
		err = a.txs.WithinTx(ctx, func(tx txrun.Tx) error {
			outcome, _, err := a.port.Outcome(ctx, tx, ticket.ID)
			granted = err == nil && outcome.Granted(true)
			return err
		})
		if err != nil {
			return "", "", false, false, err
		}
	}
	return ticket.ID, ticket.Number, finished, granted, nil
}

// Cancel implements bizcicd.Approvals：撤销工单的流程实例（发布与工单由监听器同事务同步）。
func (a cicdApprovals) Cancel(ctx context.Context, ticketID, userID string) error {
	err := a.port.CancelFlow(ctx, ticketID, userID, "发布已取消")
	if errors.Is(err, bizworkflow.ErrInstanceNotFound) {
		return nil
	}
	if e := kerrors.FromError(err); err != nil && e != nil && e.Code >= 400 && e.Code < 500 {
		return kerrors.New(int(bizcicd.ErrReleaseFinished.Code), bizcicd.ErrReleaseFinished.Reason, "the approval can no longer be withdrawn: "+e.Message)
	}
	return err
}

// Comment implements bizcicd.Approvals.
func (a cicdApprovals) Comment(ctx context.Context, ticketID, userID, content string) error {
	return a.port.Comment(ctx, ticketID, userID, content)
}

// Outcome implements bizcicd.Approvals：在短事务里加锁补查流程结论（platform/approval 轮询用）；放行按严格口径。
func (a cicdApprovals) Outcome(ctx context.Context, ticketID string) (finished, granted bool, err error) {
	err = a.txs.WithinTx(ctx, func(tx txrun.Tx) error {
		outcome, done, err := a.port.Outcome(ctx, tx, ticketID)
		if err != nil {
			return err
		}
		finished, granted = done, done && outcome.Granted(true)
		return nil
	})
	if errors.Is(err, bizticket.ErrTicketNotFound) {
		return false, false, approvalUnavailable("the approval ticket no longer exists")
	}
	return finished, granted, err
}

// 编译期核对：持续交付的工单终态与流程实例的终态逐个同值，监听器才能把实例状态原样传入。
var (
	_ = [1]struct{}{}[bizcicd.TicketApproved-bizworkflow.InstanceCompleted]
	_ = [1]struct{}{}[bizcicd.TicketRejected-bizworkflow.InstanceRejected]
	_ = [1]struct{}{}[bizcicd.TicketCancelled-bizworkflow.InstanceCancelled]
	_ = [1]struct{}{}[bizcicd.TicketTerminated-bizworkflow.InstanceTerminated]
)

// ---------------------------------------------------------------------------
// notify：通知 / 站点地址 / 时钟
// ---------------------------------------------------------------------------

type cicdNotifier struct {
	events biznotify.NotificationWriter
}

// NewCicdNotifier 构造运行 / 发布通知的写入适配器。
func NewCicdNotifier(events biznotify.NotificationWriter) bizcicd.Notifier {
	return cicdNotifier{events: events}
}

// NotifyTx implements bizcicd.Notifier。通知内容被通知域拒绝（4xx）只影响这一条通知，不让它回滚「已通知」的标记。
func (n cicdNotifier) NotifyTx(ctx context.Context, tx bizcicd.Tx, notice bizcicd.Notice) error {
	_, err := n.events.NotifyEvent(ctx, tx, biznotify.Notice{
		BizID: biznotify.DefaultBizID, Severity: notice.Severity,
		Title: notice.Title, Payload: notice.Payload, DedupKey: notice.DedupKey, Recipients: notice.Recipients,
	})
	if e := kerrors.FromError(err); err != nil && e != nil && e.Code >= 400 && e.Code < 500 {
		return nil
	}
	return err
}

// NewCicdSiteURL 通知与工单里链接的站点地址：与监控告警共用 monitor.site_url。
func NewCicdSiteURL(c *conf.Monitor) bizcicd.SiteURL {
	return bizcicd.SiteURL(strings.TrimRight(strings.TrimSpace(c.GetSiteUrl()), "/"))
}

// NewCicdClock 真实时钟。
func NewCicdClock() bizcicd.Clock { return time.Now }

// ---------------------------------------------------------------------------
// incident：发布记录作为变更来源
// ---------------------------------------------------------------------------

type incidentCicdChanges struct {
	apps     bizcicd.ApplicationRepo
	releases *bizcicd.ReleaseUsecase
}

func (s incidentCicdChanges) Domain() string { return "cicd" }

// Changes implements bizincident.ChangeSource：关联了故障资源的应用在时间窗内的发布。
func (s incidentCicdChanges) Changes(ctx context.Context, q bizincident.ChangeQuery) ([]*bizincident.ChangeItem, string, error) {
	if len(q.CIIDs) == 0 {
		return nil, "", nil
	}
	byApp, err := s.apps.ByCI(ctx, q.CIIDs[:min(len(q.CIIDs), 100)])
	if err != nil || len(byApp) == 0 {
		return nil, "", err
	}
	appIDs := make([]string, 0, len(byApp))
	for id := range byApp {
		appIDs = append(appIDs, id)
	}
	items, err := s.releases.ListWindow(ctx, appIDs, q.From, q.To, min(q.Limit, 100))
	if err != nil {
		return nil, "", err
	}
	out := make([]*bizincident.ChangeItem, 0, len(items))
	for _, r := range items {
		summary := "发布：" + r.AppName + " → " + r.EnvName + " " + r.VersionName
		if r.Kind == cc.ReleaseRollback {
			summary = "回滚：" + r.AppName + " → " + r.EnvName + " " + r.VersionName
		}
		out = append(out, &bizincident.ChangeItem{Domain: "cicd", Kind: "release", RefID: r.ID, Summary: summary, Time: r.CreateTime, OperatorID: r.Actor, CIID: byApp[r.AppID], URL: "/cicd/release/" + r.ID})
	}
	return out, "", nil
}
