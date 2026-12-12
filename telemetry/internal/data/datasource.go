package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/secretbox"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"

	"github.com/jackc/pgx/v5"
)

// datasourceTTL 解密后的数据源在进程内缓存多久。
const datasourceTTL = 30 * time.Second

// datasourceRepo 读数据源并解密凭据。
//
// 缓存口径：缓存的是「解密好的 Target」，省的是每次查询的 jsonb 解码与几次 AES 解密，不省那一次主键查询——
// 每次 Get 都用一条只取 version / enabled 的主键查询核对：行不在了（删除）立即 404，version 或 enabled 变了
// 立即重读。这样停用、删除、改凭据对下一个请求就生效，不会有「停用了还能查 30 秒」的窗口。
// 另有 30 秒的 TTL 兜底：万一有不 bump version 的改动，最迟 30 秒也会重读。
type datasourceRepo struct {
	data *Data
	box  secretbox.Opener
	log  *slog.Logger
	now  func() time.Time

	mu    sync.Mutex
	cache map[string]datasourceEntry
}

type datasourceEntry struct {
	target *biz.Target
	loaded time.Time
}

var _ biz.DatasourceRepo = (*datasourceRepo)(nil)

// NewDatasourceRepo new a datasourceRepo.
func NewDatasourceRepo(d *Data, box secretbox.Opener, logger *slog.Logger) *datasourceRepo {
	return &datasourceRepo{data: d, box: box, log: logger, now: time.Now, cache: map[string]datasourceEntry{}}
}

// Get implements biz.DatasourceRepo。返回的 Target 在缓存里共享，调用方（含适配器）只读、不得修改。
func (r *datasourceRepo) Get(ctx context.Context, id string) (*biz.Target, error) {
	r.mu.Lock()
	entry, cached := r.cache[id]
	r.mu.Unlock()
	if cached && r.now().Sub(entry.loaded) < datasourceTTL {
		var version int32
		var enabled bool
		err := r.data.Pool.QueryRow(ctx,
			`SELECT version, enabled FROM telemetry_datasource WHERE id = $1 AND delete_time IS NULL`, id).Scan(&version, &enabled)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			r.forget(id)
			return nil, biz.ErrDatasourceNotFound
		case err != nil:
			return nil, fmt.Errorf("check telemetry datasource version: %w", err)
		case version == entry.target.Version && enabled == entry.target.Enabled:
			return entry.target, nil
		}
	}
	t, err := r.load(ctx, id)
	if err != nil {
		if errors.Is(err, biz.ErrDatasourceNotFound) {
			r.forget(id)
		}
		return nil, err
	}
	r.mu.Lock()
	r.cache[id] = datasourceEntry{target: t, loaded: r.now()}
	r.mu.Unlock()
	return t, nil
}

func (r *datasourceRepo) forget(id string) {
	r.mu.Lock()
	delete(r.cache, id)
	r.mu.Unlock()
}

// load 读一行并解密。凭据解不开（主密钥未配置或不一致）时返回 502 的契约错误：对用户来说就是「这个数据源连不上」，
// 细节（不含密文）进日志。
func (r *datasourceRepo) load(ctx context.Context, id string) (*biz.Target, error) {
	t := &biz.Target{}
	var spec, secret, headers []byte
	err := r.data.Pool.QueryRow(ctx, `
SELECT id::text, name, kind, signal, spec, secret, headers_secret, enabled, version
FROM telemetry_datasource
WHERE id = $1 AND delete_time IS NULL`, id).Scan(&t.ID, &t.Name, &t.Kind, &t.Signal, &spec, &secret, &headers, &t.Enabled, &t.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrDatasourceNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load telemetry datasource: %w", err)
	}
	if err := json.Unmarshal(spec, &t.Spec); err != nil {
		return nil, fmt.Errorf("decode telemetry datasource %s spec: %w", id, err)
	}
	if len(secret) > 0 {
		if t.Secret, err = r.box.Open(secret); err != nil {
			return nil, r.secretError(ctx, id, err)
		}
	}
	// 请求头的值按键分别加密（tc.SealedHeaders）：逐个解开。
	sealed, err := tc.DecodeSealedHeaders(headers)
	if err != nil {
		r.log.ErrorContext(ctx, "telemetry datasource header secrets are malformed", "datasource", id)
		return nil, tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource credentials cannot be read; save the datasource again")
	}
	if len(sealed) > 0 {
		t.Headers = make(map[string]string, len(sealed))
	}
	for name, ciphertext := range sealed {
		if t.Headers[name], err = r.box.Open(ciphertext); err != nil {
			return nil, r.secretError(ctx, id, err)
		}
	}
	return t, nil
}

func (r *datasourceRepo) secretError(ctx context.Context, id string, err error) error {
	if errors.Is(err, secretbox.ErrUnavailable) {
		r.log.ErrorContext(ctx, "master key is not configured: datasource credentials cannot be decrypted", "datasource", id)
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "credential master key is not configured on the telemetry service")
	}
	r.log.ErrorContext(ctx, "datasource credentials cannot be decrypted", "datasource", id, "error", err)
	return tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource credentials cannot be decrypted; save the datasource again")
}
