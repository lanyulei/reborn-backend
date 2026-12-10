package data

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	"github.com/lanyulei/reborn/backend/cicd/internal/conf"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/storage/blobstore"

	"github.com/jackc/pgx/v5"
)

var _ biz.CacheRepo = (*cacheRepo)(nil)

// 依赖缓存存储驱动名（engine.cache.driver）。
const (
	cacheDriverLocal = "local"
	cacheDriverS3    = "s3"
)

// NewCacheBlobStore 按配置构造缓存归档的对象存储：driver 为空或未启用 engine 角色时返回 nil（缓存关闭）。
// S3 端点的出站策略取 netguard.Policy 零值（只拒绝链路本地 / 云元数据这类任何策略下都不允许的地址）：
// 本模块没有 outbound 配置，对象存储通常就在内网。
func NewCacheBlobStore(c *conf.Engine, roles conf.Roles) (biz.CacheBlobs, func(), error) {
	cfg := c.GetCache()
	driver := strings.ToLower(strings.TrimSpace(cfg.GetDriver()))
	if !roles.Has(conf.RoleEngine) || driver == "" {
		return nil, func() {}, nil
	}
	switch driver {
	case cacheDriverLocal:
		dir := cfg.GetLocalDir()
		if dir == "" {
			return nil, nil, errors.New("engine.cache.local_dir is required when engine.cache.driver is local")
		}
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, nil, fmt.Errorf("create cache dir: %w", err)
		}
		return blobstore.NewLocal(dir), func() {}, nil
	case cacheDriverS3:
		s3 := cfg.GetS3()
		region := s3.GetRegion()
		if region == "" {
			region = "us-east-1"
		}
		store, err := blobstore.NewS3(blobstore.S3Config{
			Endpoint: s3.GetEndpoint(), Region: region, Bucket: s3.GetBucket(),
			AccessKey: s3.GetAccessKey(), SecretKey: s3.GetSecretKey(),
			PathStyle: s3.GetPathStyle(), Prefix: s3.GetPrefix(), Policy: netguard.Policy{},
		})
		if err != nil {
			return nil, nil, fmt.Errorf("engine.cache.s3: %w", err)
		}
		return store, func() {}, nil
	default:
		return nil, nil, fmt.Errorf("engine.cache.driver: unknown driver %q (local | s3)", driver)
	}
}

// cacheRepo 依赖缓存的条目表与项目配额。
type cacheRepo struct {
	data *Data
}

// NewCacheRepo new a cacheRepo.
func NewCacheRepo(data *Data) *cacheRepo { return &cacheRepo{data: data} }

// Project implements biz.CacheRepo：一条语句完成令牌围栏（与 Report 同一口径：执行中、属于该节点、令牌一致）并取项目配额
// 与运行的来源（触发方式、事件、应用缺省分支）。
func (r *cacheRepo) Project(ctx context.Context, jobID, runnerID, leaseToken string) (*biz.CacheAccess, error) {
	var a biz.CacheAccess
	var appID, branch *string
	var tags []byte
	err := r.data.Pool.QueryRow(ctx,
		`SELECT j.project_id::text, p.cache_quota_mib, r.trigger, r.event, r.app_id::text, a.default_branch, to_jsonb(a) -> 'protected_tags'
		 FROM cicd_run_job j JOIN cicd_project p ON p.id = j.project_id JOIN cicd_run r ON r.id = j.run_id
		 LEFT JOIN cicd_application a ON a.id = r.app_id AND a.delete_time IS NULL
		 WHERE j.id = $1 AND j.runner_id = $2 AND j.lease_token = $3 AND j.lease_token <> '' AND j.status = `+sqlRunning,
		jobID, runnerID, leaseToken).Scan(&a.ProjectID, &a.QuotaMiB, &a.Trigger, &a.Event, &appID, &branch, &tags)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrLeaseLost
	}
	if err != nil {
		return nil, fmt.Errorf("resolve cache project: %w", err)
	}
	if appID != nil && *appID != "" {
		a.AppID = *appID
		if a.HasApp = branch != nil; a.HasApp {
			a.DefaultBranch = *branch
			if a.ProtectedTags, err = cc.DecodeProtectedTags(tags); err != nil {
				return nil, fmt.Errorf("decode protected tags: %w", err)
			}
		} else {
			a.AppMissing = true
		}
	}
	return &a, nil
}

// Lookup implements biz.CacheRepo.
func (r *cacheRepo) Lookup(ctx context.Context, projectID, keyHash string) (*biz.CacheEntry, error) {
	e := biz.CacheEntry{ProjectID: projectID, KeyHash: keyHash}
	err := r.data.Pool.QueryRow(ctx,
		"SELECT key, bytes, sha256, create_time, last_used FROM cicd_cache_entry WHERE project_id = $1 AND key_hash = $2",
		projectID, keyHash).Scan(&e.Key, &e.Bytes, &e.Sha256, &e.CreateTime, &e.LastUsed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lookup cache entry: %w", err)
	}
	return &e, nil
}

// LookupPrefix implements biz.CacheRepo：前缀按 LIKE 匹配（通配符转义），取最近使用的一条；走 (project_id, key text_pattern_ops) 索引。
func (r *cacheRepo) LookupPrefix(ctx context.Context, projectID, prefix string) (*biz.CacheEntry, error) {
	e := biz.CacheEntry{ProjectID: projectID}
	err := r.data.Pool.QueryRow(ctx,
		`SELECT key_hash, key, bytes, sha256, create_time, last_used FROM cicd_cache_entry
		 WHERE project_id = $1 AND key LIKE $2 ESCAPE '\' ORDER BY last_used DESC, key_hash LIMIT 1`,
		projectID, likePrefix(prefix)).Scan(&e.KeyHash, &e.Key, &e.Bytes, &e.Sha256, &e.CreateTime, &e.LastUsed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lookup cache entry by prefix: %w", err)
	}
	return &e, nil
}

// likePrefix 把前缀转成 LIKE 模式：转义 \ % _ 后加 %。
func likePrefix(prefix string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(prefix) + "%"
}

// Touch implements biz.CacheRepo.
func (r *cacheRepo) Touch(ctx context.Context, projectID, keyHash string) error {
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_cache_entry SET last_used = now() WHERE project_id = $1 AND key_hash = $2", projectID, keyHash); err != nil {
		return fmt.Errorf("touch cache entry: %w", err)
	}
	return nil
}

// Reserve implements biz.CacheRepo：项目级咨询锁（pg_advisory_xact_lock(hashtext(project_id))）串行化同一项目的登记，
// 配额在锁内重读；淘汰按 last_used 从旧到新，不动本键的旧条目（它被覆盖）。
func (r *cacheRepo) Reserve(ctx context.Context, projectID, keyHash, key string, bytes int64, sha256 string) ([]string, error) {
	var evicted []string
	err := pgx.BeginFunc(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext($1::text))", projectID); err != nil {
			return fmt.Errorf("lock cache project: %w", err)
		}
		var quotaMiB int32
		err := tx.QueryRow(ctx, "SELECT cache_quota_mib FROM cicd_project WHERE id = $1", projectID).Scan(&quotaMiB)
		if errors.Is(err, pgx.ErrNoRows) {
			return biz.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("read cache quota: %w", err)
		}
		if quotaMiB <= 0 {
			return biz.ErrCacheDisabled
		}
		quota := int64(quotaMiB) << 20
		if bytes > quota {
			return biz.ErrCacheQuota
		}
		var used int64
		if err := tx.QueryRow(ctx, "SELECT COALESCE(sum(bytes), 0) FROM cicd_cache_entry WHERE project_id = $1 AND key_hash <> $2", projectID, keyHash).Scan(&used); err != nil {
			return fmt.Errorf("sum cache usage: %w", err)
		}
		if used+bytes > quota {
			rows, err := tx.Query(ctx, "SELECT key_hash, bytes FROM cicd_cache_entry WHERE project_id = $1 AND key_hash <> $2 ORDER BY last_used, key_hash", projectID, keyHash)
			if err != nil {
				return fmt.Errorf("list cache entries for eviction: %w", err)
			}
			for rows.Next() {
				var kh string
				var b int64
				if err := rows.Scan(&kh, &b); err != nil {
					rows.Close()
					return err
				}
				evicted = append(evicted, kh)
				if used -= b; used+bytes <= quota {
					break
				}
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return fmt.Errorf("list cache entries for eviction: %w", err)
			}
			if used+bytes > quota {
				return biz.ErrCacheQuota
			}
			if _, err := tx.Exec(ctx, "DELETE FROM cicd_cache_entry WHERE project_id = $1 AND key_hash = ANY($2::text[])", projectID, evicted); err != nil {
				return fmt.Errorf("evict cache entries: %w", err)
			}
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO cicd_cache_entry (project_id, key_hash, key, bytes, sha256) VALUES ($1, $2, $3, $4, $5)
			 ON CONFLICT (project_id, key_hash) DO UPDATE SET bytes = EXCLUDED.bytes, sha256 = EXCLUDED.sha256, key = EXCLUDED.key, create_time = now(), last_used = now()`,
			projectID, keyHash, key, bytes, sha256); err != nil {
			return fmt.Errorf("upsert cache entry: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return evicted, nil
}

// Stale implements biz.CacheRepo.
func (r *cacheRepo) Stale(ctx context.Context, olderThan time.Duration, limit int) ([]biz.CacheEntry, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT project_id::text, key_hash, key, bytes, sha256, create_time, last_used FROM cicd_cache_entry
		 WHERE last_used < now() - make_interval(secs => $1::float8) ORDER BY last_used LIMIT $2`, olderThan.Seconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("list stale cache entries: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.CacheEntry, error) {
		var e biz.CacheEntry
		err := row.Scan(&e.ProjectID, &e.KeyHash, &e.Key, &e.Bytes, &e.Sha256, &e.CreateTime, &e.LastUsed)
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("list stale cache entries: %w", err)
	}
	return out, nil
}

// Delete implements biz.CacheRepo.
func (r *cacheRepo) Delete(ctx context.Context, projectID, keyHash string) error {
	if _, err := r.data.Pool.Exec(ctx, "DELETE FROM cicd_cache_entry WHERE project_id = $1 AND key_hash = $2", projectID, keyHash); err != nil {
		return fmt.Errorf("delete cache entry: %w", err)
	}
	return nil
}
