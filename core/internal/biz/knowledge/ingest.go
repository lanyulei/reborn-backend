package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/workq"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/docparse"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// 导入任务参数。
const (
	// ingestLease 领取租约。
	ingestLease = 5 * time.Minute
	// ingestBatch 每轮领取条数。
	ingestBatch = 4
	// parseTimeout 单个文件解析上限。
	parseTimeout = 60 * time.Second
	// ingestMaxAttempts 自动重试上限（超过后留在失败态，可手工重试）。
	ingestMaxAttempts = 3
)

// IngestUsecase 文件导入用例：创建任务、后台解析、重试。
type IngestUsecase struct {
	spaces *SpaceUsecase
	docs   *DocumentUsecase
	jobs   IngestRepo
	files  Files
	logger *slog.Logger
	now    func() time.Time
}

// NewIngestUsecase new an IngestUsecase.
func NewIngestUsecase(spaces *SpaceUsecase, docs *DocumentUsecase, jobs IngestRepo, files Files, logger *slog.Logger) *IngestUsecase {
	return &IngestUsecase{spaces: spaces, docs: docs, jobs: jobs, files: files, logger: logger, now: time.Now}
}

// CreateIngestInput 创建导入任务入参。
type CreateIngestInput struct {
	SpaceID    string
	FileID     string
	DocumentID string
	Title      string
	Tags       []string
	Publish    bool
}

// Create 创建导入任务（需空间写权限）：校验文件归属与类型后排队。
func (uc *IngestUsecase) Create(ctx context.Context, userID string, in CreateIngestInput) (*IngestJob, error) {
	space, _, err := uc.spaces.Require(ctx, userID, in.SpaceID, LevelWrite)
	if err != nil {
		return nil, err
	}
	f, err := uc.files.Get(ctx, userID, in.FileID)
	if err != nil {
		return nil, err
	}
	if docparse.Kind(f.Filename, f.Mime) == "" {
		return nil, ErrIngestUnsupported
	}
	tags, err := normalizeTags(in.Tags)
	if err != nil {
		return nil, err
	}
	var docID *string
	if in.DocumentID != "" {
		doc, err := uc.docs.docs.Get(ctx, in.DocumentID)
		if err != nil {
			return nil, err
		}
		if doc.SpaceID != space.ID || doc.Status == DocStatusArchived {
			return nil, ErrInvalidState
		}
		docID = &doc.ID
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	title := strings.TrimSpace(in.Title)
	if title == "" {
		title = strings.TrimSuffix(f.Filename, extOf(f.Filename))
	}
	now := uc.now()
	job := &IngestJob{
		ID: id, SpaceID: space.ID, DocumentID: docID, FileID: f.ID, Filename: f.Filename, Title: title, Tags: tags, Publish: in.Publish,
		Status: JobQueued, CreateUser: userID, CreateTime: now, UpdateTime: now, SpaceName: space.Name,
	}
	if err := uc.jobs.Create(ctx, job); err != nil {
		return nil, err
	}
	return job, nil
}

// List 导入任务列表（只看可见空间）。
func (uc *IngestUsecase) List(ctx context.Context, userID string, f IngestFilter, page, pageSize int64) ([]*IngestJob, int64, error) {
	acc, err := uc.spaces.Resolve(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	f.Unrestricted = acc.Unrestricted()
	if !f.Unrestricted {
		f.SpaceIDs = acc.IDs(LevelRead)
		if len(f.SpaceIDs) == 0 {
			return []*IngestJob{}, 0, nil
		}
	}
	items, total, err := uc.jobs.List(ctx, f, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if err := uc.fillSpaceNames(ctx, items); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Retry 重试失败任务（需空间写权限）。
func (uc *IngestUsecase) Retry(ctx context.Context, userID, id string) (*IngestJob, error) {
	job, err := uc.jobs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, _, err := uc.spaces.Require(ctx, userID, job.SpaceID, LevelWrite); err != nil {
		return nil, err
	}
	ok, err := uc.jobs.Requeue(ctx, id)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrInvalidState
	}
	job, err = uc.jobs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.fillSpaceNames(ctx, []*IngestJob{job}); err != nil {
		return nil, err
	}
	return job, nil
}

// Run 领取并处理一批导入任务（kit/loop 约定）。领取、失败分类、放弃由 kit/workq.Runner 统一处理：
// 确定性失败（ingestFatal）直接置失败；其余保留租约、到期后重试（租约即退避）到次数上限；领取次数已超过
// 上限却还在处理中的（前几次都处理到一半进程就没了，最可能是解析把内存吃光被杀）不再碰、直接置失败。
func (uc *IngestUsecase) Run(ctx context.Context) (int, error) { return uc.runner().Run(ctx) }

func (uc *IngestUsecase) runner() *workq.Runner[*IngestJob] {
	return workq.MustNew[*IngestJob](ingestQueue{repo: uc.jobs}, uc.process, workq.Policy[*IngestJob]{
		Name: "knowledge-ingest", Batch: ingestBatch, Lease: ingestLease,
		Attempts:          func(j *IngestJob) int32 { return j.Attempts },
		MaxAttempts:       func(*IngestJob) int32 { return ingestMaxAttempts },
		Permanent:         ingestFatal,
		Reason:            func(_ *IngestJob, err error) string { return truncateRunes(err.Error(), 1000) },
		OverClaimedReason: fmt.Sprintf("gave up after %d attempts that never finished (the file may be too expensive to parse)", ingestMaxAttempts),
		Logger:            uc.logger,
		Attrs:             func(j *IngestJob) []any { return []any{"job", j.ID} },
	})
}

// process 处理一条任务：下载 → 解析 → 建文档 / 覆盖；成功的落账随返回的函数交给 Runner。
func (uc *IngestUsecase) process(ctx context.Context, job *IngestJob) (workq.Finisher, error) {
	doc, n, err := uc.run(ctx, job)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) error {
		return uc.jobs.Finish(ctx, job.ID, job.Attempts, JobSucceeded, &doc.ID, clampInt32(n), "")
	}, nil
}

// ingestQueue 把导入任务仓储接成 workq.Store。暂时性失败保持处理中、租约改为退避之后到期（到期才会被再次领取）；
// 放回（停机）即退避为 0，立刻可被重领。
type ingestQueue struct{ repo IngestRepo }

func (q ingestQueue) Claim(ctx context.Context, limit int, lease time.Duration) ([]*IngestJob, error) {
	return q.repo.Claim(ctx, lease, limit)
}

func (q ingestQueue) Done(ctx context.Context, j *IngestJob) error {
	return q.repo.Finish(ctx, j.ID, j.Attempts, JobSucceeded, j.DocumentID, 0, "")
}

func (q ingestQueue) Drop(ctx context.Context, j *IngestJob, reason string) error {
	return q.repo.Finish(ctx, j.ID, j.Attempts, JobFailed, j.DocumentID, 0, reason)
}

func (q ingestQueue) Retry(ctx context.Context, j *IngestJob, backoff time.Duration, reason string) error {
	return q.repo.Retry(ctx, j.ID, j.Attempts, backoff, reason)
}

// ingestFatal 报告导入失败是否为确定性失败：同一个文件、同一个目标再试结果不变，直接置失败，不必每次空等
// 一个租约期、重试满 ingestMaxAttempts 才报错。除文件本身的问题（类型 / 编码不支持、命中密钥、超长、解析超时）
// 外，目标空间或文档在建队之后被删除、目标文档已归档，重试同样不会成功。
func ingestFatal(err error) bool {
	for _, sentinel := range []error{
		ErrIngestUnsupported, ErrSecretDetected, ErrContentTooLarge, errParseTimeout, docparse.ErrEncoding,
		ErrDocumentNotFound, ErrSpaceNotFound, ErrInvalidState,
	} {
		if errors.Is(err, sentinel) {
			return true
		}
	}
	return false
}

// run 发布方式按创建者当前在空间的级别判定（与手动建档 / 发布同一口径：要求审核的空间里非管理级别转提交审核）。
// 任务指向的文档若是本任务上一次建好的（来源 import 且源文件就是本任务的文件），说明上次建档已提交、只是没来得及
// 写任务终态：续作发布 / 提交审核，不再解析建档。
func (uc *IngestUsecase) run(ctx context.Context, job *IngestJob) (*Document, int, error) {
	space, err := uc.spaces.repo.Get(ctx, job.SpaceID)
	if err != nil {
		return nil, 0, err
	}
	acc, err := uc.spaces.Resolve(ctx, job.CreateUser)
	if err != nil {
		return nil, 0, err
	}
	level := acc.Level(space.ID)
	if job.DocumentID != nil {
		doc, err := uc.docs.docs.Get(ctx, *job.DocumentID)
		if err != nil {
			return nil, 0, err
		}
		if doc.Source == SourceImport && doc.SourceRef == job.FileID {
			return uc.docs.ingestResume(ctx, job.CreateUser, space, doc, job.Publish, level)
		}
	}
	f, data, err := uc.files.Download(ctx, job.CreateUser, job.FileID)
	if err != nil {
		return nil, 0, fmt.Errorf("read source file: %w", err)
	}
	kind := docparse.Kind(f.Filename, f.Mime)
	if kind == "" {
		return nil, 0, ErrIngestUnsupported
	}
	md, err := parseWithTimeout(ctx, kind, data)
	if err != nil {
		return nil, 0, err
	}
	if job.DocumentID != nil {
		return uc.docs.ingestReplace(ctx, job.CreateUser, space, *job.DocumentID, job.Title, md, job.Publish, job.FileID, level)
	}
	return uc.docs.ingestCreate(ctx, job.CreateUser, space, CreateDocumentInput{
		SpaceID: space.ID, Title: job.Title, Content: md, Tags: job.Tags, Publish: job.Publish,
	}, job.FileID, level, func(ctx context.Context, tx txrun.Tx, docID string) error {
		return uc.jobs.SetDocumentTx(ctx, tx, job.ID, docID)
	})
}

// errParseTimeout 解析超时（终态失败，不自动重试）。
var errParseTimeout = errors.New("parse timeout")

// parseSlots 同时在跑的解析数上限。解析库不接受 ctx：超时后那次解析的协程仍在后台跑完，占着的内存也
// 还在。槽位由解析协程自己在结束时归还——被放弃的解析照样占着槽位，后台堆积的解析数因此有界。
var parseSlots = make(chan struct{}, 2)

// parseWithTimeout 解析在独立 goroutine 执行并受 parseTimeout 约束：解析库本身不接受 ctx，超时后结果被丢弃。
// 等槽位的时间不算进解析超时（等不到返回 ctx 的错误，任务按可重试处理）。
func parseWithTimeout(ctx context.Context, kind string, data []byte) (string, error) {
	type result struct {
		md  string
		err error
	}
	select {
	case parseSlots <- struct{}{}:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	ch := make(chan result, 1)
	go func() {
		defer func() { <-parseSlots }()
		// 解析第三方格式的代码跑在自己的协程里：这里不兜住的话，一份畸形文件引发的 panic 会带着整个进程退出。
		defer func() {
			if r := recover(); r != nil {
				ch <- result{err: fmt.Errorf("parse %s document panicked: %v", kind, r)}
			}
		}()
		md, err := docparse.Parse(kind, data)
		ch <- result{md, err}
	}()
	timer := time.NewTimer(parseTimeout)
	defer timer.Stop()
	select {
	case r := <-ch:
		if errors.Is(r.err, docparse.ErrUnsupported) {
			return "", ErrIngestUnsupported
		}
		return r.md, r.err
	case <-timer.C:
		return "", errParseTimeout
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (uc *IngestUsecase) fillSpaceNames(ctx context.Context, jobs []*IngestJob) error {
	if len(jobs) == 0 {
		return nil
	}
	spaces, err := uc.spaces.repo.List(ctx, "", "")
	if err != nil {
		return err
	}
	names := make(map[string]string, len(spaces))
	for _, s := range spaces {
		names[s.ID] = s.Name
	}
	for _, j := range jobs {
		j.SpaceName = names[j.SpaceID]
	}
	return nil
}

func extOf(name string) string {
	if i := strings.LastIndexByte(name, '.'); i > 0 {
		return name[i:]
	}
	return ""
}
