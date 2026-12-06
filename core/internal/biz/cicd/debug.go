package biz

import (
	"context"
	"log/slog"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// ---------------------------------------------------------------------------
// 调试终端（§P2）：失败运行的触发者在作业结束后 cc.DebugRetention 内进入该作业的工作区容器排查。
// core 只做三件事：签发一次性票据（校验身份与状态）、核销票据后把浏览器的 WebSocket 中继到引擎、查审计。
// 会话本身由执行节点在作业镜像里起交互 shell、引擎桥接两条腿并落账（cicd_debug_session），见 kit/cicdcontract/debug.go。
// ---------------------------------------------------------------------------

// DebugSession 调试会话（cicd_debug_session；引擎推进状态，core 签发与查询）。
type DebugSession struct {
	ID        string
	ProjectID string
	RunID     string
	JobID     string
	JobName   string
	RunnerID  string
	UserID    string
	Username  string
	ClientIP  string
	// Status cc.Debug*（1 待接入 / 2 节点已接入 / 3 进行中 / 4 已结束）。
	Status int32
	// EngineAddr 执行节点接入的引擎实例地址（core 据此直连同一实例）。
	EngineAddr string
	CreateTime time.Time
	StartTime  *time.Time
	EndTime    *time.Time
	EndReason  string
	BytesIn    int64
	BytesOut   int64
	// Recorded 输出已录制；RecordTruncated 录制超过上限被截断。
	Recorded        bool
	RecordTruncated bool
}

// NewDebugSession 签发一条会话。
type NewDebugSession struct {
	ID         string
	ProjectID  string
	RunID      string
	JobID      string
	RunnerID   string
	UserID     string
	Username   string
	ClientIP   string
	TicketHash []byte
	TicketTTL  time.Duration
}

// DebugRepo 调试会话仓储。
type DebugRepo interface {
	Create(ctx context.Context, in *NewDebugSession) error
	// Redeem 单语句核销票据（UPDATE … RETURNING）：不存在、已用过、已过期或会话已结束返回 ErrDebugTicketInvalid。
	Redeem(ctx context.Context, ticketHash []byte) (*DebugSession, error)
	// Get 不存在返回 ErrDebugUnavailable。
	Get(ctx context.Context, id string) (*DebugSession, error)
	// ListByRun 一次运行的全部会话，新的在前。
	ListByRun(ctx context.Context, runID string) ([]*DebugSession, error)
	// Close 把未结束的会话置为已结束（已结束的不动）。
	Close(ctx context.Context, id, reason string) error
}

// DebugConn 到引擎的一条终端连接（二进制帧）。
type DebugConn interface {
	// Read 读一帧；连接结束返回 error。
	Read(ctx context.Context) ([]byte, error)
	Write(ctx context.Context, frame []byte) error
	// Close 关闭连接（幂等）。
	Close() error
}

// DebugIdentity 发起终端的用户（签进身份头，引擎只记日志）。
type DebugIdentity struct {
	UserID   string
	Username string
	ClientIP string
}

// DebugPlane 引擎的内部接口（internal/pkg/cicdplane 实现）。
type DebugPlane interface {
	// Configured 引擎地址与内部密钥是否齐备。
	Configured() bool
	// Dial 连到引擎实例上的会话；engineAddr 为空时用配置的兜底地址。
	Dial(ctx context.Context, engineAddr, sessionID string, id DebugIdentity) (DebugConn, error)
}

// DebugDeps 调试终端用例的依赖。
type DebugDeps struct {
	Repo     DebugRepo
	Runs     RunRepo
	Settings SettingRepo
	Scopes   *ScopeUsecase
	Accounts Accounts
	Plane    DebugPlane
	Clock    Clock
	Log      *slog.Logger
}

// DebugUsecase 调试终端。
type DebugUsecase struct {
	d DebugDeps
	// attachPoll 等待节点接入时的轮询间隔（测试可缩短）。
	attachPoll time.Duration
}

// NewDebugUsecase new a DebugUsecase.
func NewDebugUsecase(d DebugDeps) *DebugUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &DebugUsecase{d: d, attachPoll: 500 * time.Millisecond}
}

// visibleRun 运行及其项目可见性（LevelView）；项目不可见按运行不存在处理。
func (uc *DebugUsecase) visibleRun(ctx context.Context, userID, runID string) (*Run, error) {
	run, err := uc.d.Runs.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, run.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrRunNotFound
		}
		return nil, err
	}
	return run, nil
}

// Open 为失败运行的某个失败作业签发一条会话与一次性票据。门槛：功能开关 debug_terminal、运行可见、调用者是运行的触发者、
// 运行与作业都是失败态、作业的工作区仍在保留期内（debug_until）、引擎已配置。返回会话 ID 与票据明文（只回给调用者一次）。
func (uc *DebugUsecase) Open(ctx context.Context, actor DebugIdentity, runID, jobName string) (sessionID, ticket string, err error) {
	run, err := uc.visibleRun(ctx, actor.UserID, runID)
	if err != nil {
		return "", "", err
	}
	if run.Actor == "" || run.Actor != actor.UserID {
		return "", "", detail(ErrForbidden, "only the user who triggered this run can open a debug terminal")
	}
	s, err := uc.d.Settings.Get(ctx)
	if err != nil {
		return "", "", err
	}
	if !s.FeatureEnabled(cc.FeatureDebugTerminal) {
		return "", "", ErrFeatureDisabled
	}
	if !uc.d.Plane.Configured() {
		return "", "", detail(ErrDebugUnavailable, "cicd.engine_addr / cicd.internal_key is not configured")
	}
	if run.Status != cc.RunFailed {
		return "", "", detail(ErrDebugUnavailable, "only failed runs can be debugged")
	}
	jobs, err := uc.d.Runs.Jobs(ctx, runID)
	if err != nil {
		return "", "", err
	}
	var job *Job
	for _, j := range jobs {
		if j.Name == jobName {
			job = j
			break
		}
	}
	if job == nil {
		return "", "", ErrJobNotFound
	}
	if job.Status != cc.JobFailed {
		return "", "", detail(ErrDebugUnavailable, "only failed jobs can be debugged")
	}
	now := uc.d.Clock()
	if job.DebugUntil == nil || !now.Before(*job.DebugUntil) || job.RunnerID == "" {
		return "", "", detail(ErrDebugUnavailable, "the job workspace is no longer retained on the runner")
	}
	id, err := idgen.NewID()
	if err != nil {
		return "", "", err
	}
	ticket, hash, err := cc.NewDebugTicket()
	if err != nil {
		return "", "", err
	}
	if err := uc.d.Repo.Create(ctx, &NewDebugSession{
		ID: id, ProjectID: run.ProjectID, RunID: runID, JobID: job.ID, RunnerID: job.RunnerID,
		UserID: actor.UserID, Username: actor.Username, ClientIP: actor.ClientIP, TicketHash: hash, TicketTTL: cc.DebugTicketTTL,
	}); err != nil {
		return "", "", err
	}
	uc.d.Log.InfoContext(ctx, "cicd debug session opened", "session_id", id, "run_id", runID, "job_id", job.ID, "user_id", actor.UserID)
	return id, ticket, nil
}

// Connect 核销票据并连到引擎上的会话：等执行节点接入（登记 engine_addr，上限 cc.DebugAttachWait）后直连同一引擎实例。
// 票据无效返回 ErrDebugTicketInvalid（调用方据此计失败次数限流）；节点未在时限内接入返回 ErrDebugUnavailable 并把会话置为结束。
func (uc *DebugUsecase) Connect(ctx context.Context, ticket, clientIP string) (DebugConn, error) {
	if len(ticket) < 32 || len(ticket) > 128 {
		return nil, ErrDebugTicketInvalid
	}
	s, err := uc.d.Repo.Redeem(ctx, cc.HashDebugTicket(ticket))
	if err != nil {
		return nil, err
	}
	if uc.d.Accounts != nil {
		active, err := uc.d.Accounts.Active(ctx, s.UserID)
		if err != nil || !active {
			return nil, ErrDebugTicketInvalid
		}
	}
	deadline := uc.d.Clock().Add(cc.DebugAttachWait)
	for s.Status < cc.DebugAttached {
		if s.Status == cc.DebugClosed {
			return nil, detail(ErrDebugUnavailable, "the debug session has ended (%s)", s.EndReason)
		}
		if !uc.d.Clock().Before(deadline) {
			_ = uc.d.Repo.Close(context.WithoutCancel(ctx), s.ID, cc.DebugEndDetachTimeout)
			return nil, detail(ErrDebugUnavailable, "the runner did not attach within %s", cc.DebugAttachWait)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(uc.attachPoll):
		}
		if s, err = uc.d.Repo.Get(ctx, s.ID); err != nil {
			return nil, err
		}
	}
	if s.Status == cc.DebugClosed {
		return nil, detail(ErrDebugUnavailable, "the debug session has ended (%s)", s.EndReason)
	}
	conn, err := uc.d.Plane.Dial(ctx, s.EngineAddr, s.ID, DebugIdentity{UserID: s.UserID, Username: s.Username, ClientIP: clientIP})
	if err != nil {
		_ = uc.d.Repo.Close(context.WithoutCancel(ctx), s.ID, cc.DebugEndError)
		return nil, err
	}
	return conn, nil
}

// List 一次运行的调试会话审计（项目 LevelView）。
func (uc *DebugUsecase) List(ctx context.Context, userID, runID string) ([]*DebugSession, error) {
	if _, err := uc.visibleRun(ctx, userID, runID); err != nil {
		return nil, err
	}
	return uc.d.Repo.ListByRun(ctx, runID)
}
