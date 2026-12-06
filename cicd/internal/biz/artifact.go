package biz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/storage"
)

// artifactSweepBatch 单轮保留期清理的制品数上限；artifactSweepRetry 对象删不掉时把到期时间推后多久再试。
const (
	artifactSweepBatch = 200
	artifactSweepRetry = time.Hour
)

// 制品错误（service 层据此映射状态码）。
var (
	// ErrArtifactQuota 制品归档超过单个上限，或本次运行的制品数已达上限。
	ErrArtifactQuota = errors.New("artifact exceeds limits")
	// ErrArtifactUnavailable 引擎未配置对象存储（engine.cache.driver 为空），制品无处可存。
	ErrArtifactUnavailable = errors.New("artifact storage is not configured")
)

// Artifact 运行制品（cicd_artifact）。
type Artifact struct {
	RunID     string
	ProjectID string
	Name      string
	// JobID / JobName 上传它的作业。
	JobID   string
	JobName string
	Bytes   int64
	Sha256  string
	Entries int32
	// CreateTime 登记时间；ExpireTime 到期由引擎清理。
	CreateTime time.Time
	ExpireTime time.Time
}

// ArtifactRepo 制品元数据（cicd_artifact）。
type ArtifactRepo interface {
	// Scope 令牌围栏（作业执行中、属于该节点、领取令牌一致）并返回作业所属项目、运行与作业名；围栏不过返回 ErrLeaseLost。
	Scope(ctx context.Context, jobID, runnerID, leaseToken string) (projectID, runID, jobName string, err error)
	// Lookup 读一条制品；不存在返回 ErrNotFound。
	Lookup(ctx context.Context, runID, name string) (*Artifact, error)
	// Others 本运行里名字不是 name 的制品数（上传前的廉价额度预检；权威检查在 Reserve 的锁内）。
	Others(ctx context.Context, runID, name string) (int, error)
	// Reserve 登记（或覆盖同名）一条制品：同一事务内取运行级咨询锁，本运行其它制品已达 MaxArtifactsPerRun 时返回
	// ErrArtifactQuota；expire_time = now() + retention。
	Reserve(ctx context.Context, a *Artifact, retention time.Duration) error
	// Expired 已过保留期的制品，至多 limit 条。
	Expired(ctx context.Context, limit int) ([]Artifact, error)
	// Postpone 把一条制品的 expire_time 往后推 d（对象删不掉时让出位置，下轮再试）。
	Postpone(ctx context.Context, runID, name string, d time.Duration) error
	// Delete 删除制品行；不存在视为成功。
	Delete(ctx context.Context, runID, name string) error
}

// ArtifactUsecase 运行制品：作业之间传文件（builtin/upload-artifact / download-artifact）。按作业租约把制品限定在作业所属
// 运行内，归档本体进对象存储（与依赖缓存同一存储）、元数据进 cicd_artifact，运行级保留期（ArtifactRetentionDays）到期清理。
// 对象键按内容版本化：cicd-artifact/<project_id>/<run_id>/<name>.<sha256>.tgz，行里的 sha256 指向当前对象；同名覆盖先写新
// 对象、再改行、最后删旧对象，上传失败不会碰掉旧的好对象。blobs 为 nil 时制品关闭：取恒不存在、存返回 ErrArtifactUnavailable。
type ArtifactUsecase struct {
	repo  ArtifactRepo
	blobs CacheBlobs
	obs   Observer
	log   *slog.Logger
}

// NewArtifactUsecase new an ArtifactUsecase.
func NewArtifactUsecase(repo ArtifactRepo, blobs CacheBlobs, obs Observer, logger *slog.Logger) *ArtifactUsecase {
	return &ArtifactUsecase{repo: repo, blobs: blobs, obs: obs, log: logger}
}

// Enabled 引擎是否配置了制品存储。
func (uc *ArtifactUsecase) Enabled() bool { return uc.blobs != nil }

// Get 取同一运行里的制品：不存在返回 (nil, 0, "", nil)。存在时返回打开的流（调用方负责 Close）、长度与 sha256。
// 行存在但对象已不在视为不存在并删掉行。
func (uc *ArtifactUsecase) Get(ctx context.Context, r *Runner, jobID, lease, name string) (rc io.ReadCloser, size int64, sha string, err error) {
	defer func() {
		result := resultOf(err)
		if err == nil && rc == nil {
			result = ResultEmpty
		}
		uc.obs.ObserveCall(ctx, OpArtifactGet, result)
	}()
	if err := validateArtifactRequest(jobID, lease, name); err != nil {
		return nil, 0, "", err
	}
	projectID, runID, _, err := uc.repo.Scope(ctx, jobID, r.ID, lease)
	if err != nil {
		return nil, 0, "", err
	}
	if uc.blobs == nil {
		return nil, 0, "", nil
	}
	a, err := uc.repo.Lookup(ctx, runID, name)
	if errors.Is(err, ErrNotFound) {
		return nil, 0, "", nil
	}
	if err != nil {
		return nil, 0, "", fmt.Errorf("lookup artifact: %w", err)
	}
	obj := artifactObjectKey(projectID, runID, name, a.Sha256)
	rc, size, err = uc.blobs.GetStream(ctx, obj)
	if errors.Is(err, storage.ErrObjectNotFound) || (err == nil && size != a.Bytes) {
		if err == nil {
			_ = rc.Close()
			uc.log.WarnContext(ctx, "artifact object size differs from row, dropping row", "object", obj, "row_bytes", a.Bytes, "object_bytes", size)
		}
		if derr := uc.repo.Delete(ctx, runID, name); derr != nil {
			uc.log.WarnContext(ctx, "delete orphan artifact row failed", "object", obj, "error", derr)
		}
		return nil, 0, "", nil
	}
	if err != nil {
		return nil, 0, "", fmt.Errorf("open artifact object: %w", err)
	}
	uc.obs.AddJobs(ctx, EventArtifactFetch, 1)
	return rc, size, a.Sha256, nil
}

// Put 存制品：先廉价预检数量额度（413，不收 body），再边流入对象存储边算 sha256（与节点声明的不一致 → 删对象、400），
// 最后登记行（同名覆盖；锁内复查数量上限 → 删对象、413）并删掉被覆盖的旧版本对象。单个归档至多 MaxArtifactBytes。
func (uc *ArtifactUsecase) Put(ctx context.Context, r *Runner, jobID, lease, name string, size int64, sha string, entries int32, body io.Reader) (err error) {
	defer func() { uc.obs.ObserveCall(ctx, OpArtifactPut, resultOf(err)) }()
	if err := validateArtifactRequest(jobID, lease, name); err != nil {
		return err
	}
	if size <= 0 {
		return fmt.Errorf("%w: content length must be positive", ErrInvalidRequest)
	}
	if size > cc.MaxArtifactBytes {
		return fmt.Errorf("%w: artifact exceeds %d bytes", ErrArtifactQuota, cc.MaxArtifactBytes)
	}
	sha = strings.ToLower(sha)
	if !validSha256Hex(sha) {
		return fmt.Errorf("%w: %s must be a hex sha256", ErrInvalidRequest, cc.CacheHeaderSha256)
	}
	projectID, runID, jobName, err := uc.repo.Scope(ctx, jobID, r.ID, lease)
	if err != nil {
		return err
	}
	if uc.blobs == nil {
		return ErrArtifactUnavailable
	}
	if others, err := uc.repo.Others(ctx, runID, name); err != nil {
		return fmt.Errorf("count artifacts: %w", err)
	} else if others >= cc.MaxArtifactsPerRun {
		return fmt.Errorf("%w: a run may have at most %d artifacts", ErrArtifactQuota, cc.MaxArtifactsPerRun)
	}
	prev, err := uc.repo.Lookup(ctx, runID, name)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("lookup artifact: %w", err)
	}
	obj := artifactObjectKey(projectID, runID, name, sha)
	hasher := sha256.New()
	// 同名且声明的 sha 与现行版本相同（作业重试重传）：对象已在就只校验内容、不重写也不删它——否则内容不符时会把行
	// 指向的好对象一起毁掉；对象不在（存储丢了）才照常上传。
	reuse := prev != nil && prev.Sha256 == sha && uc.objectExists(ctx, obj)
	if reuse {
		if _, err := io.Copy(hasher, body); err != nil {
			return fmt.Errorf("read artifact body: %w", err)
		}
	} else if err := uc.blobs.PutStream(ctx, obj, size, io.TeeReader(body, hasher)); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("%w: body shorter than content length", ErrInvalidRequest)
		}
		return fmt.Errorf("store artifact object: %w", err)
	}
	if got := hex.EncodeToString(hasher.Sum(nil)); got != sha {
		if !reuse {
			uc.deleteObject(ctx, obj, "sha256 mismatch")
		}
		return fmt.Errorf("%w: body sha256 does not match %s", ErrInvalidRequest, cc.CacheHeaderSha256)
	}
	a := &Artifact{RunID: runID, ProjectID: projectID, Name: name, JobID: jobID, JobName: jobName, Bytes: size, Sha256: sha, Entries: max(entries, 0)}
	if err := uc.repo.Reserve(ctx, a, cc.ArtifactRetentionDays*24*time.Hour); err != nil {
		if !reuse {
			uc.deleteObject(ctx, obj, "reserve failed")
		}
		if errors.Is(err, ErrArtifactQuota) {
			return err
		}
		return fmt.Errorf("reserve artifact: %w", err)
	}
	if prev != nil && prev.Sha256 != sha {
		uc.deleteObject(ctx, artifactObjectKey(projectID, runID, name, prev.Sha256), "superseded")
	}
	uc.obs.AddJobs(ctx, EventArtifactStore, 1)
	return nil
}

// objectExists 对象是否存在（打开即关，不读内容；出错当作不存在）。
func (uc *ArtifactUsecase) objectExists(ctx context.Context, obj string) bool {
	rc, _, err := uc.blobs.GetStream(ctx, obj)
	if err != nil {
		return false
	}
	_ = rc.Close()
	return true
}

// deleteObject 尽力删除对象；失败只记日志。
func (uc *ArtifactUsecase) deleteObject(ctx context.Context, obj, why string) {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheCleanupTimeout)
	defer cancel()
	if err := uc.blobs.Delete(dctx, obj); err != nil {
		uc.log.WarnContext(ctx, "delete artifact object failed", "object", obj, "reason", why, "error", err)
	}
}

// Sweep 清理已过保留期的制品：先删对象再删行（行在则对象终会被删）。对象删不掉的把 expire_time 推后
// artifactSweepRetry，一批里一直删不掉的旧行不会永远占住 Expired 的前 artifactSweepBatch 个位置。返回清理条数。
func (uc *ArtifactUsecase) Sweep(ctx context.Context) (int, error) {
	if uc.blobs == nil {
		return 0, nil
	}
	items, err := uc.repo.Expired(ctx, artifactSweepBatch)
	if err != nil {
		return 0, err
	}
	n := 0
	var firstErr error
	for _, a := range items {
		obj := artifactObjectKey(a.ProjectID, a.RunID, a.Name, a.Sha256)
		if err := uc.blobs.Delete(ctx, obj); err != nil {
			uc.log.WarnContext(ctx, "sweep artifact object failed", "object", obj, "error", err)
			firstErr = errors.Join(firstErr, err)
			if perr := uc.repo.Postpone(ctx, a.RunID, a.Name, artifactSweepRetry); perr != nil {
				firstErr = errors.Join(firstErr, perr)
			}
			continue
		}
		if err := uc.repo.Delete(ctx, a.RunID, a.Name); err != nil {
			firstErr = errors.Join(firstErr, err)
			continue
		}
		n++
	}
	if n > 0 {
		uc.obs.AddJobs(ctx, EventArtifactExpire, n)
	}
	return n, firstErr
}

// artifactObjectKey 对象键：cicd-artifact/<project_id>/<run_id>/<name>.<sha256>.tgz（名字已按 ValidArtifactName 校验，
// 不含路径字符；sha 已按 validSha256Hex 校验）。
func artifactObjectKey(projectID, runID, name, sha string) string {
	return "cicd-artifact/" + projectID + "/" + runID + "/" + name + "." + sha + ".tgz"
}

// validateArtifactRequest 校验作业 ID、租约与制品名。
func validateArtifactRequest(jobID, lease, name string) error {
	if !idgen.IsUUID(jobID) || lease == "" {
		return fmt.Errorf("%w: job id and lease token are required", ErrInvalidRequest)
	}
	if !cc.ValidArtifactName(name) {
		return fmt.Errorf("%w: artifact name must be 1-%d characters of letters, digits, '.', '_' or '-' and start with a letter or digit", ErrInvalidRequest, cc.MaxArtifactNameLen)
	}
	return nil
}
