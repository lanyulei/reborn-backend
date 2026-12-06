package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// ---------------------------------------------------------------------------
// 运行
// ---------------------------------------------------------------------------

// RunService 实现 CicdRunServiceHTTPServer。
type RunService struct {
	uc       *biz.RunUsecase
	triggers *biz.TriggerUsecase
	commands *biz.MRCommandUsecase
}

// NewRunService new a RunService.
func NewRunService(uc *biz.RunUsecase, triggers *biz.TriggerUsecase, commands *biz.MRCommandUsecase) *RunService {
	return &RunService{uc: uc, triggers: triggers, commands: commands}
}

func toProtoEvent(e *cc.Event, authorUserName string) *v1.CicdRunEvent {
	out := &v1.CicdRunEvent{
		Ref: e.Ref, Branch: e.Branch, Tag: e.Tag, Sha: e.SHA, Message: e.Message, Author: e.Author, AuthorUserId: e.AuthorUserID, AuthorUserName: authorUserName, Url: e.URL,
	}
	if e.MR != nil {
		out.MrIid, out.MrTitle, out.MrSource, out.MrTarget = e.MR.IID, e.MR.Title, e.MR.SourceBranch, e.MR.TargetBranch
	}
	return out
}

func toProtoRun(r *biz.Run) *v1.CicdRun {
	return &v1.CicdRun{
		Id: r.ID, ProjectId: r.ProjectID, ProjectName: r.ProjectName, PipelineId: r.PipelineID, PipelineName: r.PipelineName, AppId: r.AppID, AppName: r.AppName,
		Number: r.Number, Trigger: r.Trigger, TriggerRef: r.TriggerRef, ActorId: r.Actor, ActorName: r.ActorName, Event: toProtoEvent(&r.Event, r.EventAuthorName),
		Inputs: jsonStruct(r.Inputs), Status: r.Status, FailureClass: r.FailureClass, Error: r.Error, CancelRequested: r.CancelRequested,
		ReleaseId: r.ReleaseID, VersionId: r.VersionID, VersionName: r.VersionName, JobTotal: r.JobTotal, JobDone: r.JobDone,
		CreateTime: timestamppb.New(r.CreateTime), StartTime: protoTime(r.StartTime), FinishTime: protoTime(r.FinishTime),
	}
}

func toProtoJob(j *biz.Job) *v1.CicdJob {
	out := &v1.CicdJob{
		Id: j.ID, Name: j.Name, Stage: j.Stage, Position: j.Position, Kind: j.Kind, Needs: j.Needs, Status: j.Status, FailureClass: j.FailureClass,
		Error: j.Error, Attempt: j.Attempt, RunnerId: j.RunnerID, RunnerName: j.RunnerName, Outputs: j.Outputs, ExternalRef: j.ExternalRef, Uses: j.Spec.Uses,
		LogSeq: j.LogSeq, LogTruncated: j.LogTruncated, CreateTime: timestamppb.New(j.CreateTime), StartTime: protoTime(j.StartTime), FinishTime: protoTime(j.FinishTime),
		DebugUntil: protoTime(j.DebugUntil), MatrixOf: j.Spec.MatrixOf, Matrix: j.Spec.Matrix,
	}
	for _, st := range j.Steps {
		out.Steps = append(out.Steps, &v1.CicdStepState{
			No: st.No, Name: st.Name, Status: st.Status, ExitCode: st.ExitCode, StartTime: protoTime(st.StartTime), FinishTime: protoTime(st.FinishTime),
		})
	}
	return out
}

// ListCicdRuns implements proto CicdRunService/ListCicdRuns.
func (s *RunService) ListCicdRuns(ctx context.Context, req *v1.ListCicdRunsRequest) (*v1.ListCicdRunsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	filter := biz.RunFilter{
		ProjectID: req.GetProjectId(), PipelineID: req.GetPipelineId(), AppID: req.GetAppId(), Statuses: req.GetStatuses(), Triggers: req.GetTriggers(),
		Branch: req.GetBranch(), Actor: req.GetActorId(), StartTime: optTime(req.GetStartTime()), EndTime: optTime(req.GetEndTime()),
	}
	items, total, err := s.uc.List(ctx, userID, filter, req.GetMine(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdRunsResponse{Items: make([]*v1.CicdRun, 0, len(items)), Total: total}
	for _, r := range items {
		resp.Items = append(resp.Items, toProtoRun(r))
	}
	return resp, nil
}

// GetCicdRun implements proto CicdRunService/GetCicdRun.
func (s *RunService) GetCicdRun(ctx context.Context, req *v1.GetCicdRunRequest) (*v1.GetCicdRunResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	run, jobs, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.GetCicdRunResponse{Run: toProtoRun(run), Jobs: make([]*v1.CicdJob, 0, len(jobs)), SpecJson: jsonStruct(run.Spec)}
	for _, j := range jobs {
		resp.Jobs = append(resp.Jobs, toProtoJob(j))
	}
	return resp, nil
}

// GetCicdJobLog implements proto CicdRunService/GetCicdJobLog.
func (s *RunService) GetCicdJobLog(ctx context.Context, req *v1.GetCicdJobLogRequest) (*v1.GetCicdJobLogResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	page, err := s.uc.Log(ctx, userID, req.GetId(), req.GetJobId(), req.GetAfterSeq(), req.GetDownload())
	if err != nil {
		return nil, err
	}
	resp := &v1.GetCicdJobLogResponse{Chunks: make([]*v1.CicdLogChunk, 0, len(page.Chunks)), LastSeq: page.LastSeq, More: page.More, Status: page.Status, Truncated: page.Truncated, Archived: page.Archived}
	for _, c := range page.Chunks {
		resp.Chunks = append(resp.Chunks, &v1.CicdLogChunk{Seq: c.Seq, Step: c.Step, Content: c.Content})
	}
	return resp, nil
}

// CancelCicdRun implements proto CicdRunService/CancelCicdRun.
func (s *RunService) CancelCicdRun(ctx context.Context, req *v1.CancelCicdRunRequest) (*v1.CancelCicdRunResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Cancel(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.CancelCicdRunResponse{}, nil
}

// RerunCicdRun implements proto CicdRunService/RerunCicdRun.
func (s *RunService) RerunCicdRun(ctx context.Context, req *v1.RerunCicdRunRequest) (*v1.RerunCicdRunResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	run, err := s.uc.Rerun(ctx, userID, req.GetId(), req.GetFailedOnly())
	if err != nil {
		return nil, err
	}
	return &v1.RerunCicdRunResponse{RunId: run.ID, Number: run.Number}, nil
}

func toProtoDelivery(d *biz.WebhookDelivery) *v1.CicdWebhookDelivery {
	return &v1.CicdWebhookDelivery{
		Id: d.ID, SourceId: d.SourceID, SourceName: d.SourceName, DeliveryId: d.DeliveryID, Event: d.Event, Repo: d.Repo, Ref: d.Ref,
		Result: d.Result, Reason: d.Reason, RunIds: d.RunIDs, CreateTime: timestamppb.New(d.CreateTime),
	}
}

// ListCicdWebhookDeliveries implements proto CicdRunService/ListCicdWebhookDeliveries.
func (s *RunService) ListCicdWebhookDeliveries(ctx context.Context, req *v1.ListCicdWebhookDeliveriesRequest) (*v1.ListCicdWebhookDeliveriesResponse, error) {
	filter := biz.DeliveryFilter{SourceID: req.GetSourceId(), Repo: req.GetRepo(), Result: req.Result}
	items, total, err := s.triggers.ListDeliveries(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdWebhookDeliveriesResponse{Items: make([]*v1.CicdWebhookDelivery, 0, len(items)), Total: total}
	for _, d := range items {
		resp.Items = append(resp.Items, toProtoDelivery(d))
	}
	return resp, nil
}

// ReplayCicdWebhookDelivery implements proto CicdRunService/ReplayCicdWebhookDelivery.
func (s *RunService) ReplayCicdWebhookDelivery(ctx context.Context, req *v1.ReplayCicdWebhookDeliveryRequest) (*v1.ReplayCicdWebhookDeliveryResponse, error) {
	d, err := s.triggers.Replay(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.ReplayCicdWebhookDeliveryResponse{Delivery: toProtoDelivery(d)}, nil
}

// ---------------------------------------------------------------------------
// 日志跟随（SSE；server/cicd.go 负责线路格式）
// ---------------------------------------------------------------------------

// StreamService 承载 CicdStreamService.StreamCicdJobLog 的内容循环（SSE 的线路格式在 server 层）。
type StreamService struct {
	uc       *biz.RunUsecase
	accounts biz.Accounts
}

// NewStreamService new a StreamService.
func NewStreamService(uc *biz.RunUsecase, accounts biz.Accounts) *StreamService {
	return &StreamService{uc: uc, accounts: accounts}
}

// LogEvent 一条 SSE 事件。
type LogEvent struct {
	// Event log / state / end；ID 为可续接的序号（log 事件）。
	Event string
	ID    string
	Data  any
}

const (
	logPollInterval = 700 * time.Millisecond
	// logStreamMaxDuration 单个日志流的硬上限。
	logStreamMaxDuration = 2 * time.Hour
)

// Follow 校验权限后持续读取作业日志并经 emit 推送事件，直到作业结束且日志读完、ctx 结束或 emit 出错。
// 日志已归档的作业不走流式（调用方应改用 GetCicdJobLog）：直接发 end。
func (s *StreamService) Follow(ctx context.Context, req *v1.StreamCicdJobLogRequest, emit func(LogEvent) error) error {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return err
	}
	job, err := s.uc.JobForStream(ctx, userID, req.GetId(), req.GetJobId())
	if err != nil {
		return err
	}
	seq := req.GetAfterSeq()
	lastStatus, lastAttempt := int32(-1), int32(-1)
	deadline := time.Now().Add(logStreamMaxDuration)
	emitState := func(j *biz.Job) error {
		if j.Status == lastStatus && j.Attempt == lastAttempt {
			return nil
		}
		lastStatus, lastAttempt = j.Status, j.Attempt
		return emit(LogEvent{Event: "state", Data: map[string]any{"status": j.Status, "steps": j.Steps, "error": j.Error, "truncated": j.LogTruncated, "attempt": j.Attempt}})
	}
	if job.LogArchived {
		if err := emitState(job); err != nil {
			return err
		}
		return emit(LogEvent{Event: "end", Data: map[string]any{"seq": seq, "archived": true}})
	}
	if err := emitState(job); err != nil {
		return err
	}
	ticker := time.NewTicker(logPollInterval)
	defer ticker.Stop()
	for {
		// 每轮先读一行作业状态（log_seq 是引擎写入的进度）：没有新块就不碰日志表——很多人同时看一个作业时，
		// 每个连接每轮只剩一条主键查询。
		cur, err := s.uc.JobState(ctx, req.GetId(), job.ID)
		if err != nil {
			return err
		}
		if cur.LogSeq < seq {
			seq = 0 // 作业被换节点重跑，日志从头开始
		}
		pending := cur.LogSeq > seq
		if pending {
			chunks, err := s.uc.ReadChunks(ctx, job.ID, seq)
			if err != nil {
				return err
			}
			for _, c := range chunks {
				seq = c.Seq
				if err := emit(LogEvent{Event: "log", ID: itoa(c.Seq), Data: map[string]any{"seq": c.Seq, "step": c.Step, "content": c.Content, "attempt": cur.Attempt}}); err != nil {
					return err
				}
			}
			pending = seq < cur.LogSeq
		}
		if err := emitState(cur); err != nil {
			return err
		}
		// 终态且进度已读完才结束（状态读在日志之前，不会漏掉终态前最后写入的块）。
		if cc.JobTerminal(cur.Status) && !pending {
			return emit(LogEvent{Event: "end", Data: map[string]any{"seq": seq, "status": cur.Status, "attempt": cur.Attempt}})
		}
		if time.Now().After(deadline) {
			return emit(LogEvent{Event: "end", Data: map[string]any{"seq": seq, "reason": "timeout"}})
		}
		if pending {
			continue // 还有积压，立刻接着读
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// Revalidate 长连接期间复核调用者仍可用。
func (s *StreamService) Revalidate(ctx context.Context) error {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return err
	}
	active, err := s.accounts.Active(ctx, userID)
	if err != nil {
		return err
	}
	if !active {
		return biz.ErrForbidden
	}
	return nil
}

func itoa(n int64) string {
	raw, _ := json.Marshal(n)
	return string(raw)
}

// ---------------------------------------------------------------------------
// 开放入口（原生路由：webhook 与 API 触发）
// ---------------------------------------------------------------------------

// OpenService 承载两个不走登录的入口：代码平台 webhook（按来源签名验签）与流水线 API 触发（Bearer 令牌）。
type OpenService struct {
	uc *biz.TriggerUsecase
	// limit 按来源 IP 的认证失败窗口：只挡暴力猜令牌 / 签名，不限请求数。
	limit *throttle.Window
}

// NewOpenService new an OpenService.
func NewOpenService(uc *biz.TriggerUsecase) *OpenService {
	return &OpenService{uc: uc, limit: throttle.NewWindow(throttle.WindowOptions{MaxFailures: openMaxFailuresPerMinute})}
}

// openMaxFailuresPerMinute 一个来源一分钟内允许的认证失败次数。
const openMaxFailuresPerMinute = 20

// ErrOpenThrottled 来源认证失败过多（429）；reason 与全局限流中间件同口径。
var ErrOpenThrottled = kerrors.New(429, "RATELIMIT", "too many failed requests from this source, please try again later")

// WebhookResult webhook 入口的应答。
type WebhookResult struct {
	DeliveryID string   `json:"deliveryId"`
	Result     int32    `json:"result"`
	Reason     string   `json:"reason,omitempty"`
	RunIDs     []string `json:"runIds"`
}

// Webhook 处理一次代码平台投递。body 为原始请求体（签名对它计算）。
func (s *OpenService) Webhook(ctx context.Context, sourceID string, h biz.WebhookHeaders, body []byte) (*WebhookResult, error) {
	ip := systemservice.ClientIP(ctx)
	if !s.limit.Allow(ip) {
		return nil, ErrOpenThrottled
	}
	d, err := s.uc.Webhook(ctx, sourceID, h, body)
	if err != nil {
		if errors.Is(err, biz.ErrWebhookUnauthorized) {
			s.limit.Fail(ip)
		}
		return nil, err
	}
	out := &WebhookResult{DeliveryID: d.DeliveryID, Result: d.Result, Reason: d.Reason, RunIDs: d.RunIDs}
	if out.RunIDs == nil {
		out.RunIDs = []string{}
	}
	return out, nil
}

// FireResult API 触发的应答。
type FireResult struct {
	RunID  string `json:"runId"`
	Number int64  `json:"number"`
}

// Fire 以 Bearer 令牌触发流水线。
func (s *OpenService) Fire(ctx context.Context, pipelineID, authorization string, body []byte) (*FireResult, error) {
	ip := systemservice.ClientIP(ctx)
	if !s.limit.Allow(ip) {
		return nil, ErrOpenThrottled
	}
	var req biz.FireRequest
	if len(strings.TrimSpace(string(body))) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			return nil, biz.ErrInputsInvalid
		}
	}
	var bearer string
	if scheme, token, ok := strings.Cut(authorization, " "); ok && strings.EqualFold(scheme, "Bearer") {
		bearer = strings.TrimSpace(token)
	}
	run, err := s.uc.Fire(ctx, pipelineID, bearer, req)
	if err != nil {
		if errors.Is(err, biz.ErrPipelineUnauthorized) {
			s.limit.Fail(ip)
		}
		return nil, err
	}
	return &FireResult{RunID: run.ID, Number: run.Number}, nil
}
