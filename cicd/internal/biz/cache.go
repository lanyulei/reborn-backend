package biz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/storage"
)

const (
	// cacheSweepBatch 单轮保留期清理的条目数上限。
	cacheSweepBatch = 200
	// cacheCleanupTimeout 善后删除对象（校验失败、登记失败、淘汰）用的独立超时：请求 ctx 可能已被取消。
	cacheCleanupTimeout = 10 * time.Second
	mib                 = int64(1) << 20
)

// CacheOptions 依赖缓存用例的参数。
type CacheOptions struct {
	// MaxEntryMiB 单条归档上限（MiB）；≤0 或超过契约 MaxCacheEntryBytes 时取契约值。
	MaxEntryMiB int64
}

// CacheUsecase 依赖缓存：按作业租约把键限定在项目内，归档本体进对象存储、元数据进条目表，配额按 LRU 淘汰，
// 保留期到期清理。对象键 cicd-cache/<project_id>/<key_hash>.tgz。blobs 为 nil 时缓存关闭：取恒未命中、存返回 ErrCacheDisabled。
//
// 信任隔离：条目按运行的引用分作用域（见 cacheScopes），落库的键是「作用域 + cacheScopeSep + 节点给的键」。
// 受保护引用的运行只读写受保护作用域；其余运行只写自己引用的作用域，读时先看自己的、再只读受保护的。
// 节点侧的键契约不变（作用域由引擎按租约推出，节点无从指定）。没有作用域前缀的历史条目不再命中，随保留期清理。
type CacheUsecase struct {
	repo     CacheRepo
	blobs    CacheBlobs
	obs      Observer
	log      *slog.Logger
	maxEntry int64
}

// NewCacheUsecase new a CacheUsecase（单条上限取契约值，WithOptions 覆盖）。
func NewCacheUsecase(repo CacheRepo, blobs CacheBlobs, obs Observer, logger *slog.Logger) *CacheUsecase {
	return &CacheUsecase{repo: repo, blobs: blobs, obs: obs, log: logger, maxEntry: cc.MaxCacheEntryBytes}
}

// WithOptions 注入参数（装配阶段调用一次）。
func (uc *CacheUsecase) WithOptions(o CacheOptions) {
	uc.maxEntry = cc.MaxCacheEntryBytes
	if n := o.MaxEntryMiB * mib; o.MaxEntryMiB > 0 && n < cc.MaxCacheEntryBytes {
		uc.maxEntry = n
	}
}

// Enabled 引擎是否配置了缓存存储。
func (uc *CacheUsecase) Enabled() bool { return uc.blobs != nil }

// Get 按键取归档：先精确匹配 key，未命中再按 restoreKeys 的顺序取每个前缀下最近使用的条目（备选前缀都限定在本项目内）。
// 未命中返回 (nil, 0, "", "", nil)。命中时返回打开的流（调用方负责 Close）、长度、sha256 与实际命中的键。
// 条目存在但对象已不在（存储被清理过）视为未命中并删掉条目，继续尝试下一个候选。
func (uc *CacheUsecase) Get(ctx context.Context, r *Runner, jobID, lease, key string, restoreKeys []string) (rc io.ReadCloser, size int64, sha, matched string, err error) {
	defer func() {
		result := resultOf(err)
		if err == nil && rc == nil {
			result = ResultEmpty
		}
		uc.obs.ObserveCall(ctx, OpCacheGet, result)
	}()
	if err := validateCacheRequest(jobID, lease, key); err != nil {
		return nil, 0, "", "", err
	}
	if len(restoreKeys) > cc.MaxCacheRestoreKeys {
		return nil, 0, "", "", fmt.Errorf("%w: at most %d restore keys", ErrInvalidRequest, cc.MaxCacheRestoreKeys)
	}
	for _, rk := range restoreKeys {
		if err := validateCacheKey(rk); err != nil {
			return nil, 0, "", "", fmt.Errorf("%w: restore key: %v", ErrInvalidRequest, err)
		}
	}
	acc, err := uc.repo.Project(ctx, jobID, r.ID, lease)
	if err != nil {
		return nil, 0, "", "", err
	}
	projectID, quota := acc.ProjectID, acc.QuotaMiB
	if uc.blobs == nil || quota <= 0 {
		return nil, 0, "", "", nil
	}
	// 候选顺序：精确键（自己的作用域 → 受保护作用域），再按备选前缀的顺序各查一遍这两个作用域。
	_, readScopes := cacheScopes(acc)
	var candidates []func() (*CacheEntry, error)
	for _, sc := range readScopes {
		h := cacheKeyHash(sc + cacheScopeSep + key)
		candidates = append(candidates, func() (*CacheEntry, error) {
			e, err := uc.repo.Lookup(ctx, projectID, h)
			if e != nil {
				e.KeyHash, e.Key = h, key
			}
			return e, err
		})
	}
	for _, rk := range restoreKeys {
		for _, sc := range readScopes {
			candidates = append(candidates, func() (*CacheEntry, error) {
				e, err := uc.repo.LookupPrefix(ctx, projectID, sc+cacheScopeSep+rk)
				if e != nil {
					e.Key = strings.TrimPrefix(e.Key, sc+cacheScopeSep)
				}
				return e, err
			})
		}
	}
	for _, lookup := range candidates {
		// 条目的对象已不在时 open 会删掉条目：同一候选再查一次（前缀匹配会落到下一条），最多两次，不无限重试。
		for attempt := 0; attempt < 2; attempt++ {
			e, err := lookup()
			if errors.Is(err, ErrNotFound) {
				break
			}
			if err != nil {
				return nil, 0, "", "", fmt.Errorf("lookup cache entry: %w", err)
			}
			rc, size, err := uc.open(ctx, projectID, e)
			if err != nil {
				return nil, 0, "", "", err
			}
			if rc == nil {
				continue
			}
			uc.obs.AddJobs(ctx, EventCacheHit, 1)
			return rc, size, e.Sha256, e.Key, nil
		}
	}
	uc.obs.AddJobs(ctx, EventCacheMiss, 1)
	return nil, 0, "", "", nil
}

// open 打开条目对应的对象；对象不在或大小与条目不符时删掉条目并返回 (nil, 0, nil)。
func (uc *CacheUsecase) open(ctx context.Context, projectID string, e *CacheEntry) (io.ReadCloser, int64, error) {
	h := e.KeyHash
	rc, size, err := uc.blobs.GetStream(ctx, cacheObjectKey(projectID, h))
	if errors.Is(err, storage.ErrObjectNotFound) || (err == nil && size != e.Bytes) {
		if err == nil {
			_ = rc.Close()
			uc.log.WarnContext(ctx, "cache object size differs from entry, dropping entry", "project_id", projectID, "key_hash", h, "entry_bytes", e.Bytes, "object_bytes", size)
		}
		if derr := uc.repo.Delete(ctx, projectID, h); derr != nil {
			uc.log.WarnContext(ctx, "delete orphan cache entry failed", "project_id", projectID, "key_hash", h, "error", derr)
		}
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, fmt.Errorf("open cache object: %w", err)
	}
	if err := uc.repo.Touch(ctx, projectID, h); err != nil {
		uc.log.WarnContext(ctx, "touch cache entry failed", "project_id", projectID, "key_hash", h, "error", err)
	}
	return rc, size, nil
}

// Put 按键存归档：边流入对象存储边算 sha256（与节点声明的不一致 → 删对象、400），再在配额内登记条目，
// 被淘汰的条目随后删对象（失败只记日志，保留期清理会再试）。登记失败删掉刚写的对象。
func (uc *CacheUsecase) Put(ctx context.Context, r *Runner, jobID, lease, key string, size int64, sha string, body io.Reader) (err error) {
	defer func() { uc.obs.ObserveCall(ctx, OpCachePut, resultOf(err)) }()
	if err := validateCacheRequest(jobID, lease, key); err != nil {
		return err
	}
	if size <= 0 {
		return fmt.Errorf("%w: content length must be positive", ErrInvalidRequest)
	}
	if size > uc.maxEntry {
		return fmt.Errorf("%w: entry exceeds %d bytes", ErrCacheQuota, uc.maxEntry)
	}
	sha = strings.ToLower(sha)
	if !validSha256Hex(sha) {
		return fmt.Errorf("%w: %s must be a hex sha256", ErrInvalidRequest, cc.CacheHeaderSha256)
	}
	acc, err := uc.repo.Project(ctx, jobID, r.ID, lease)
	if err != nil {
		return err
	}
	projectID, quota := acc.ProjectID, acc.QuotaMiB
	if uc.blobs == nil || quota <= 0 {
		return ErrCacheDisabled
	}
	if size > int64(quota)*mib {
		return fmt.Errorf("%w: entry exceeds project quota", ErrCacheQuota)
	}
	writeScope, _ := cacheScopes(acc)
	key = writeScope + cacheScopeSep + key
	// 条目表的 key 列与契约的键上限同宽（MaxCacheKeyLen）：加了作用域前缀后超宽的键存不进去，按请求不合法拒绝
	//（作业给的键超过 MaxCacheKeyLen − 13 字符时才会碰到；节点把存缓存失败当警告，不影响作业）。
	if utf8.RuneCountInString(key) > cc.MaxCacheKeyLen {
		return fmt.Errorf("%w: cache key is too long once scoped (at most %d characters)", ErrInvalidRequest, cc.MaxCacheKeyLen-len(writeScope)-len(cacheScopeSep))
	}
	h := cacheKeyHash(key)
	obj := cacheObjectKey(projectID, h)
	hasher := sha256.New()
	if err := uc.blobs.PutStream(ctx, obj, size, io.TeeReader(body, hasher)); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("%w: body shorter than content length", ErrInvalidRequest)
		}
		return fmt.Errorf("store cache object: %w", err)
	}
	if got := hex.EncodeToString(hasher.Sum(nil)); got != sha {
		uc.deleteObject(ctx, obj, "sha256 mismatch")
		return fmt.Errorf("%w: body sha256 does not match %s", ErrInvalidRequest, cc.CacheHeaderSha256)
	}
	evicted, err := uc.repo.Reserve(ctx, projectID, h, key, size, sha)
	if err != nil {
		uc.deleteObject(ctx, obj, "reserve failed")
		if errors.Is(err, ErrCacheQuota) || errors.Is(err, ErrCacheDisabled) {
			return err
		}
		return fmt.Errorf("reserve cache entry: %w", err)
	}
	for _, kh := range evicted {
		uc.deleteObject(ctx, cacheObjectKey(projectID, kh), "evicted")
	}
	if len(evicted) > 0 {
		uc.obs.AddJobs(ctx, EventCacheEvict, len(evicted))
	}
	uc.obs.AddJobs(ctx, EventCacheStore, 1)
	return nil
}

// deleteObject 尽力删除对象；失败只记日志（条目已不在或将被清理，对象最终由保留期清理兜底）。
func (uc *CacheUsecase) deleteObject(ctx context.Context, obj, why string) {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheCleanupTimeout)
	defer cancel()
	if err := uc.blobs.Delete(dctx, obj); err != nil {
		uc.log.WarnContext(ctx, "delete cache object failed", "object", obj, "reason", why, "error", err)
	}
}

// Sweep 清理超过保留期（CacheRetentionDays）未使用的条目：先删对象再删条目，对象删不掉的条目留到下轮。返回清理条数。
func (uc *CacheUsecase) Sweep(ctx context.Context) (int, error) {
	if uc.blobs == nil {
		return 0, nil
	}
	entries, err := uc.repo.Stale(ctx, cc.CacheRetentionDays*24*time.Hour, cacheSweepBatch)
	if err != nil {
		return 0, err
	}
	n := 0
	var firstErr error
	for _, e := range entries {
		obj := cacheObjectKey(e.ProjectID, e.KeyHash)
		if err := uc.blobs.Delete(ctx, obj); err != nil {
			uc.log.WarnContext(ctx, "sweep cache object failed", "object", obj, "error", err)
			firstErr = errors.Join(firstErr, err)
			continue
		}
		if err := uc.repo.Delete(ctx, e.ProjectID, e.KeyHash); err != nil {
			firstErr = errors.Join(firstErr, err)
			continue
		}
		n++
	}
	return n, firstErr
}

const (
	// cacheScopeSep 作用域与键之间的分隔符：控制字符，节点给的键里不可能出现（validateCacheKey 拒绝），
	// 所以历史的无作用域条目与任何作用域都不会相撞。
	cacheScopeSep = "\x1f"
	// cacheScopeProtected 受保护引用（缺省分支、标签、发布运行等，口径同凭据的 protectedRun）共用的作用域。
	cacheScopeProtected = "p"
)

// cacheScopes 由运行的来源推出缓存作用域：write 是存入的作用域，read 是取时依次查找的作用域。
// 受保护运行只读写受保护作用域（绝不恢复其它作用域的条目）；其余运行写自己引用的作用域（应用 + 合并请求编号 /
// 分支名，取 sha256 前 12 位，长度固定），读时先自己的、再受保护的。事件解析不了按不受保护处理。
// 非受保护作用域带应用 ID：同一项目下两个应用（仓库）的合并请求编号、分支名会重复，不能共用。
// 受保护作用域仍按项目共享：能写它的只有各应用受保护引用上的运行，与受保护凭据的信任边界（项目）一致，
// 同仓库多应用（子目录）也靠它共用依赖缓存，应用之间用键名区分。
func cacheScopes(a *CacheAccess) (write string, read []string) {
	var ev cc.Event
	if len(a.Event) > 0 {
		if err := json.Unmarshal(a.Event, &ev); err != nil {
			ev = cc.Event{MR: &cc.MergeRequest{}}
		}
	}
	var app *Application
	if a.HasApp {
		app = &Application{DefaultBranch: a.DefaultBranch, ProtectedTags: a.ProtectedTags}
	}
	if !a.AppMissing && protectedRun(&ev, a.Trigger, app) {
		return cacheScopeProtected, []string{cacheScopeProtected}
	}
	ref := "ref:" + ev.Ref
	switch {
	case ev.MR != nil:
		ref = fmt.Sprintf("mr:%d", ev.MR.IID)
	case ev.Branch != "":
		ref = "branch:" + ev.Branch
	}
	sum := sha256.Sum256([]byte("app:" + a.AppID + "\n" + ref))
	write = hex.EncodeToString(sum[:6])
	return write, []string{write, cacheScopeProtected}
}

// cacheKeyHash 缓存键的 sha256（十六进制）：条目主键与对象键都用它，键本身的字符不进入路径。
func cacheKeyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// cacheObjectKey 对象键：cicd-cache/<project_id>/<key_hash>.tgz。
func cacheObjectKey(projectID, keyHash string) string {
	return "cicd-cache/" + projectID + "/" + keyHash + ".tgz"
}

// validateCacheRequest 校验作业 ID、租约与缓存键：键非空、至多 MaxCacheKeyLen 字符、合法 UTF-8 且不含控制字符。
func validateCacheRequest(jobID, lease, key string) error {
	if !idgen.IsUUID(jobID) || lease == "" {
		return fmt.Errorf("%w: job id and lease token are required", ErrInvalidRequest)
	}
	if err := validateCacheKey(key); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	return nil
}

// validateCacheKey 键（或备选前缀）非空、至多 MaxCacheKeyLen 字符、合法 UTF-8 且不含控制字符。
func validateCacheKey(key string) error {
	if key == "" || !utf8.ValidString(key) || utf8.RuneCountInString(key) > cc.MaxCacheKeyLen {
		return fmt.Errorf("cache key must be 1-%d characters", cc.MaxCacheKeyLen)
	}
	if strings.ContainsFunc(key, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return errors.New("cache key contains non-printable characters")
	}
	return nil
}

func validSha256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
