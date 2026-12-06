package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// ---------------------------------------------------------------------------
// 漂移检测（§6.5）：应用在某环境的当前发布镜像 vs 集群实际运行的镜像。后台每 10 分钟扫一轮（每轮 ≤ driftBatch 条，
// 最久没检测的优先），结果记在 cicd_app_env.drift；从「未漂移」变成「漂移」时通知应用负责人。读取集群一律以应用
// 负责人身份（自动动作 = 负责人；手动检测也沿用，避免检测人没有集群权限时结果不一致）。
// ---------------------------------------------------------------------------

// Drift 一次检测的结果（cicd_app_env.drift 的 JSON）。
type Drift struct {
	CheckedTime   time.Time `json:"checked_time"`
	Drifted       bool      `json:"drifted"`
	ExpectedImage string    `json:"expected_image,omitempty"`
	ActualImage   string    `json:"actual_image,omitempty"`
	Message       string    `json:"message,omitempty"`
}

// DriftBinding 待检测的应用环境绑定（有当前发布的）。
type DriftBinding struct {
	AppID            string
	EnvID            string
	Method           int32
	CurrentReleaseID string
	Drift            *Drift
}

// AppEnvDrift 手动检测的一项结果。
type AppEnvDrift struct {
	EnvID   string
	EnvName string
	Drift   *Drift
}

// DriftRepo 漂移检测的仓储（cicd_app_env 的 drift 列）。
type DriftRepo interface {
	// ListBindings 有当前发布的绑定；appID 为空 = 全部，最久未检测的在前。
	ListBindings(ctx context.Context, appID string, limit int) ([]*DriftBinding, error)
	// ByApp 应用各环境的最近结果（环境 ID → 结果）。
	ByApp(ctx context.Context, appID string) (map[string]*Drift, error)
	SetDrift(ctx context.Context, appID, envID string, d *Drift) error
}

// driftBatch 一轮处理的绑定数。
const driftBatch = 200

// DriftDeps 漂移用例的依赖。
type DriftDeps struct {
	Repo     DriftRepo
	Apps     ApplicationRepo
	Envs     EnvironmentRepo
	Releases ReleaseRepo
	Deployer Deployer
	Notifier Notifier
	Txs      TxManager
	Scopes   *ScopeUsecase
	Site     SiteURL
	Clock    Clock
	Log      *slog.Logger
}

// DriftUsecase 漂移检测。
type DriftUsecase struct {
	d DriftDeps
}

// NewDriftUsecase new a DriftUsecase.
func NewDriftUsecase(d DriftDeps) *DriftUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &DriftUsecase{d: d}
}

// driftTickDeadline 一轮检测的总时限：集群读取慢时不把下一轮无限拖后（没检到的绑定 checked_time 最旧，下一轮先轮到）。
const driftTickDeadline = 2 * time.Minute

// Tick 后台循环：检测一批绑定，返回处理条数。
func (uc *DriftUsecase) Tick(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, driftTickDeadline)
	defer cancel()
	bindings, err := uc.d.Repo.ListBindings(ctx, "", driftBatch)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, b := range bindings {
		if ctx.Err() != nil {
			return n, ctx.Err()
		}
		if _, err := uc.check(ctx, b); err != nil {
			uc.d.Log.WarnContext(ctx, "cicd: drift check failed", "app_id", b.AppID, "env_id", b.EnvID, "error", err)
			continue
		}
		n++
	}
	return n, nil
}

// CheckApp 立即检测一个应用的全部已发布环境（须项目查看档）。
func (uc *DriftUsecase) CheckApp(ctx context.Context, userID, appID string) ([]*AppEnvDrift, error) {
	if !idgen.IsUUID(appID) {
		return nil, ErrAppNotFound
	}
	app, err := uc.d.Apps.Get(ctx, appID)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, app.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrAppNotFound
		}
		return nil, err
	}
	bindings, err := uc.d.Repo.ListBindings(ctx, appID, 50)
	if err != nil {
		return nil, err
	}
	var envIDs []string
	for _, b := range bindings {
		envIDs = append(envIDs, b.EnvID)
	}
	names, _ := uc.d.Envs.Names(ctx, envIDs)
	out := make([]*AppEnvDrift, 0, len(bindings))
	for _, b := range bindings {
		d, err := uc.check(ctx, b)
		if err != nil {
			return nil, err
		}
		out = append(out, &AppEnvDrift{EnvID: b.EnvID, EnvName: names[b.EnvID], Drift: d})
	}
	return out, nil
}

// check 检测一条绑定并落库；从未漂移变为漂移时通知负责人。发布 / 应用读不到也记一次 checked_time（说明 = 错误），
// 否则这条绑定永远排在队首，后面的绑定被饿死。checked_time 以 UTC 存（JSON 字符串按字典序排队）。
func (uc *DriftUsecase) check(ctx context.Context, b *DriftBinding) (*Drift, error) {
	rel, err := uc.d.Releases.Get(ctx, b.CurrentReleaseID)
	var app *Application
	if err == nil {
		app, err = uc.d.Apps.Get(ctx, rel.AppID)
	}
	if err != nil {
		d := &Drift{CheckedTime: uc.d.Clock().UTC(), Message: "读取失败：" + Message(err)}
		if b.Drift != nil {
			d.Drifted, d.ExpectedImage, d.ActualImage = b.Drift.Drifted, b.Drift.ExpectedImage, b.Drift.ActualImage
		}
		if serr := uc.d.Repo.SetDrift(ctx, b.AppID, b.EnvID, d); serr != nil {
			return nil, serr
		}
		return nil, err
	}
	d := uc.compare(ctx, app, rel, b.Drift)
	d.CheckedTime = uc.d.Clock().UTC()
	if err := uc.d.Repo.SetDrift(ctx, b.AppID, b.EnvID, d); err != nil {
		return nil, err
	}
	was := b.Drift != nil && b.Drift.Drifted
	if d.Drifted && !was {
		if err := uc.notify(ctx, app, rel, d); err != nil {
			uc.d.Log.WarnContext(ctx, "cicd: drift notification failed", "app_id", app.ID, "env_id", rel.EnvID, "error", err)
		}
	}
	return d, nil
}

// compare 按发布时的部署方式与目标取集群实际镜像并比较。读取失败不改变上一次的漂移判定，只记说明。
func (uc *DriftUsecase) compare(ctx context.Context, app *Application, rel *Release, prev *Drift) *Drift {
	d := &Drift{ExpectedImage: firstNonEmpty(rel.Config.Image, rel.Image)}
	var actuals, msgs []string
	failed := false
	for i, t := range rel.Config.Targets {
		where := fmt.Sprintf("目标 %d（%s）", i+1, t.Namespace)
		switch rel.Config.Method {
		case cc.DeploySetImage, cc.DeployManifest, cc.DeployForm:
			ref := WorkloadRef{Kind: "Deployment"}
			if rel.Config.Method == cc.DeploySetImage && rel.Config.Deploy.Workload != nil {
				ref = *rel.Config.Deploy.Workload
			}
			if ref.Name == "" {
				ref.Name = app.Name
			}
			if rollout, ok := rolloutWorkload(rel.Config, app.Name); ok {
				ref = rollout // 表单清单配了发布策略时生成的是 Rollout
			}
			info, err := uc.d.Deployer.Workload(ctx, app.Owner, t.ClusterID, t.Namespace, ref)
			switch {
			case errors.Is(err, ErrWorkloadNotFound):
				d.Drifted = true
				actuals = append(actuals, "missing")
				msgs = append(msgs, where+"：工作负载 "+ref.Kind+"/"+ref.Name+" 不存在")
			case err != nil:
				failed = true
				actuals = append(actuals, "unknown")
				msgs = append(msgs, where+"：读取失败："+Message(err))
			default:
				image := containerImage(info.Containers, ref.Container)
				actuals = append(actuals, image)
				if !SameImage(d.ExpectedImage, image) {
					d.Drifted = true
					msgs = append(msgs, where+"：镜像不一致")
				}
			}
		case cc.DeployHelm:
			name := app.Name
			if h := rel.Config.Deploy.Helm; h != nil && strings.TrimSpace(h.ReleaseName) != "" {
				name = strings.TrimSpace(h.ReleaseName)
			}
			st, err := uc.d.Deployer.HelmStatus(ctx, app.Owner, t.ClusterID, t.Namespace, name)
			switch {
			case err != nil:
				failed = true
				actuals = append(actuals, "unknown")
				msgs = append(msgs, where+"：读取失败："+Message(err))
			case !st.Found:
				d.Drifted = true
				actuals = append(actuals, "missing")
				msgs = append(msgs, where+"：Helm Release "+name+" 不存在")
			default:
				actuals = append(actuals, "unknown")
				msgs = append(msgs, where+"：Helm 状态 "+st.Status+"（镜像未比较）")
			}
		default:
			actuals = append(actuals, "unknown")
			msgs = append(msgs, where+"：该部署方式不检测")
		}
	}
	if failed && !d.Drifted && prev != nil {
		d.Drifted = prev.Drifted
	}
	d.ActualImage = truncateRunes(strings.Join(actuals, ";"), 1024)
	d.Message = truncateRunes(strings.Join(msgs, "；"), 1024)
	return d
}

// containerImage 取目标容器的镜像（未指定容器取名字最小的那个，与 set-image 的「第一个容器」口径一致）。
func containerImage(containers map[string]string, name string) string {
	if name != "" {
		return containers[name]
	}
	first, image := "", ""
	for n, img := range containers {
		if first == "" || n < first {
			first, image = n, img
		}
	}
	return image
}

// SameImage 比较镜像引用：两边都带摘要按摘要比；否则按完整引用比（去掉 docker.io/ 与 library/ 前缀）。
func SameImage(expected, actual string) bool {
	expected, actual = strings.TrimSpace(expected), strings.TrimSpace(actual)
	if expected == "" || actual == "" {
		return expected == actual
	}
	ed, aok := imageDigest(expected), imageDigest(actual)
	if ed != "" && aok != "" {
		return ed == aok
	}
	return normalizeImage(expected) == normalizeImage(actual)
}

func imageDigest(ref string) string {
	if i := strings.Index(ref, "@sha256:"); i >= 0 {
		return ref[i+1:]
	}
	return ""
}

func normalizeImage(ref string) string {
	ref = strings.TrimPrefix(ref, "docker.io/")
	ref = strings.TrimPrefix(ref, "index.docker.io/")
	ref = strings.TrimPrefix(ref, "library/")
	if !strings.Contains(ref, "@") && !strings.Contains(ref[strings.LastIndex(ref, "/")+1:], ":") {
		ref += ":latest"
	}
	return ref
}

// notify 通知应用负责人（短事务）。
func (uc *DriftUsecase) notify(ctx context.Context, app *Application, rel *Release, d *Drift) error {
	if app.Owner == "" {
		return nil
	}
	envName := rel.EnvName
	if envName == "" {
		if names, err := uc.d.Envs.Names(ctx, []string{rel.EnvID}); err == nil {
			envName = names[rel.EnvID]
		}
	}
	title := fmt.Sprintf("应用漂移：%s → %s", app.Name, envName)
	return uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		return uc.d.Notifier.NotifyTx(ctx, tx, Notice{
			Severity: 2,
			Title:    truncateBytes(truncateRunes(title, 80), noticeTitleMaxBytes),
			Payload: notifyevents.CicdDriftDetected{
				AppName: app.Name, EnvName: envName, ExpectedImage: d.ExpectedImage, ActualImage: d.ActualImage, Message: d.Message,
				URL: strings.TrimRight(string(uc.d.Site), "/") + "/cicd/app/" + app.ID,
			},
			DedupKey:   "cicd:drift:" + strings.ReplaceAll(app.ID, "-", "") + ":" + strings.ReplaceAll(rel.EnvID, "-", ""),
			Recipients: []string{app.Owner},
		})
	})
}
