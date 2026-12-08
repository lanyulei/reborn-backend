// Package data 持续交付域仓储实现（pgx + PostgreSQL，手写参数化 SQL），外加代码平台 REST 适配器与日志归档存储。
//
// 表的读写分工（迁移 0115 以列级 GRANT 强制）：配置表由 core 读写；运行 / 作业由 core 建单，runner 作业由引擎
// 推进、平台作业由 core 推进；步骤日志由引擎写、core 读与归档后删除。
//
// 密文列（凭据、镜像仓库口令）只写不读；代码源的令牌与 webhook 密钥由 Secrets 读出密文、biz 经 Opener 解密后只进
// 出站请求。时间列一律用数据库 now()。
package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/kit/storage"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5"
)

// ProviderSet is 持续交付域 data providers。
var ProviderSet = wire.NewSet(
	NewProjectRepo, NewScopeRepo, NewEnvironmentRepo, NewCredentialRepo, NewScmSourceRepo, NewRegistryRepo, NewRunnerRepo,
	NewApplicationRepo, NewAppEnvRepo, NewVersionRepo, NewPipelineRepo, NewRunRepo, NewPlatformJobRepo, NewLogRepo,
	NewReleaseRepo, NewDeliveryRepo, NewIdentityRepo, NewSettingRepo, NewStatsRepo, NewArtifactRepo,
	NewPolicyRepo, NewExemptionRepo, NewPolicyHitRepo, NewForkRepo,
	wire.Bind(new(biz.PolicyRepo), new(*policyRepo)),
	wire.Bind(new(biz.ExemptionRepo), new(*exemptionRepo)),
	wire.Bind(new(biz.PolicyHitRepo), new(*policyHitRepo)),
	wire.Bind(new(biz.ForkRepo), new(*forkRepo)),
	NewTemplateRepo, NewDriftRepo, NewInsightRepo, NewDebugRepo,
	wire.Bind(new(biz.DebugRepo), new(*debugRepo)),
	wire.Bind(new(biz.TemplateRepo), new(*templateRepo)),
	wire.Bind(new(biz.DriftRepo), new(*driftRepo)),
	wire.Bind(new(biz.ProbeRepo), new(*insightRepo)),
	wire.Bind(new(biz.ChangeFeedRepo), new(*insightRepo)),
	NewSecretSealer, NewSecretOpener, NewSCMFactory, NewArchiveStore, NewPublisher,
	wire.Bind(new(biz.ProjectRepo), new(*projectRepo)),
	wire.Bind(new(biz.ScopeRepo), new(*scopeRepo)),
	wire.Bind(new(biz.EnvironmentRepo), new(*environmentRepo)),
	wire.Bind(new(biz.CredentialRepo), new(*credentialRepo)),
	wire.Bind(new(biz.ScmSourceRepo), new(*scmSourceRepo)),
	wire.Bind(new(biz.RegistryRepo), new(*registryRepo)),
	wire.Bind(new(biz.RunnerRepo), new(*runnerRepo)),
	wire.Bind(new(biz.ApplicationRepo), new(*applicationRepo)),
	wire.Bind(new(biz.AppEnvRepo), new(*appEnvRepo)),
	wire.Bind(new(biz.VersionRepo), new(*versionRepo)),
	wire.Bind(new(biz.PipelineRepo), new(*pipelineRepo)),
	wire.Bind(new(biz.RunRepo), new(*runRepo)),
	wire.Bind(new(biz.PlatformJobRepo), new(*platformJobRepo)),
	wire.Bind(new(biz.LogRepo), new(*logRepo)),
	wire.Bind(new(biz.ReleaseRepo), new(*releaseRepo)),
	wire.Bind(new(biz.AutoRollbackRepo), new(*releaseRepo)),
	NewMRCommandRepo, wire.Bind(new(biz.MRCommandRepo), new(*mrCommandRepo)),
	NewTrainRepo, wire.Bind(new(biz.TrainRepo), new(*trainRepo)), wire.Bind(new(biz.BatchRepo), new(*releaseRepo)),
	wire.Bind(new(biz.RolloutRepo), new(*releaseRepo)),
	wire.Bind(new(biz.DeliveryRepo), new(*deliveryRepo)),
	wire.Bind(new(biz.IdentityRepo), new(*identityRepo)),
	wire.Bind(new(biz.SettingRepo), new(*settingRepo)),
	wire.Bind(new(biz.StatsRepo), new(*statsRepo)),
	NewDoraRepo, wire.Bind(new(biz.DoraRepo), new(*doraRepo)),
	NewProvenanceRepo, wire.Bind(new(biz.ProvenanceRepo), new(*provenanceRepo)),
	wire.Bind(new(biz.ArtifactRepo), new(*artifactRepo)),
	wire.Bind(new(biz.SecretSealer), new(*SecretSealer)),
	wire.Bind(new(biz.SecretOpener), new(*SecretOpener)),
	wire.Bind(new(biz.SCMFactory), new(*SCMFactory)),
	wire.Bind(new(biz.ArchiveStore), new(*ArchiveStore)),
	wire.Bind(new(biz.Publisher), new(*Publisher)),
)

// maxOptions 下拉选项列表的条数上限。
const maxOptions = 500

// SecretSealer 凭据加密（kit/secretbox）。只暴露 Seal。
type SecretSealer struct {
	box secretbox.Sealer
}

// NewSecretSealer 由顶层 data 包构造的加密器（只写面）包装。
func NewSecretSealer(box secretbox.Sealer) *SecretSealer { return &SecretSealer{box: box} }

// Seal implements biz.SecretSealer.
func (s *SecretSealer) Seal(plaintext string) ([]byte, error) {
	out, err := s.box.Seal(plaintext)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return nil, biz.ErrSecretUnavailable
	}
	return out, err
}

// SecretOpener 代码源令牌 / webhook 密钥的解密（只读面）。
type SecretOpener struct {
	box secretbox.Opener
}

// NewSecretOpener new a SecretOpener.
func NewSecretOpener(box secretbox.Opener) *SecretOpener { return &SecretOpener{box: box} }

// Open implements biz.SecretOpener.
func (o *SecretOpener) Open(sealed []byte) (string, error) {
	out, err := o.box.Open(sealed)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return "", biz.ErrSecretUnavailable
	}
	return out, err
}

// ArchiveStore 日志归档：用 file 域装配好的缺省对象存储驱动（本地磁盘 / S3）。
type ArchiveStore struct {
	store storage.ObjectStore
}

// ArchiveDriver 归档用的对象存储驱动（组合根从 file 域的 Stores 里取缺省驱动）。
type ArchiveDriver storage.ObjectStore

// NewArchiveStore new an ArchiveStore.
func NewArchiveStore(driver ArchiveDriver) *ArchiveStore { return &ArchiveStore{store: driver} }

// Put implements biz.ArchiveStore.
func (a *ArchiveStore) Put(ctx context.Context, key string, data []byte) error {
	return a.store.Put(ctx, key, data)
}

// Get implements biz.ArchiveStore.
func (a *ArchiveStore) Get(ctx context.Context, key string) ([]byte, error) {
	return a.store.Get(ctx, key)
}

// Delete implements biz.ArchiveStore.
func (a *ArchiveStore) Delete(ctx context.Context, key string) error {
	return a.store.Delete(ctx, key)
}

// Publisher 往 core 发件箱写事件。
type Publisher struct {
	data *basedata.Data
}

// NewPublisher new a Publisher.
func NewPublisher(data *basedata.Data) *Publisher { return &Publisher{data: data} }

// PublishTx implements biz.Publisher.
func (p *Publisher) PublishTx(ctx context.Context, tx biz.Tx, topic, key string, payload any) error {
	return publishTx(ctx, p.data, tx, topic, key, payload)
}

// lockVersion 行锁一行配置并校验乐观锁版本（table 为代码内常量）。
func lockVersion(ctx context.Context, tx pgx.Tx, table, id string, expect int32, notFound error) error {
	var version int32
	err := tx.QueryRow(ctx, "SELECT version FROM "+table+" WHERE id = $1 AND delete_time IS NULL FOR UPDATE", id).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return notFound
	}
	if err != nil {
		return fmt.Errorf("lock %s: %w", table, err)
	}
	if version != expect {
		return biz.ErrVersionConflict
	}
	return nil
}

// collectNames 读取 (id, name) 两列的结果集。
func collectNames(rows pgx.Rows, what string) (map[string]string, error) {
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, fmt.Errorf("scan %s: %w", what, err)
		}
		out[id] = name
	}
	return out, rows.Err()
}

// jsonObject 编码为 jsonb（nil 映射写 {}）。
func jsonObject(v any) ([]byte, error) {
	if v == nil {
		return []byte("{}"), nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if string(raw) == "null" {
		return []byte("{}"), nil
	}
	return raw, nil
}

// jsonArray 编码为 jsonb 数组（nil 写 []）。
func jsonArray(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if string(raw) == "null" {
		return []byte("[]"), nil
	}
	return raw, nil
}

// decodeMap 解 jsonb 为字符串映射（空 / null → 空 map）。
func decodeMap(raw []byte) map[string]string {
	out := map[string]string{}
	if len(raw) == 0 {
		return out
	}
	_ = json.Unmarshal(raw, &out)
	if out == nil {
		out = map[string]string{}
	}
	return out
}

// strs 把 nil 切片规整成空切片（text[] 列不接受 NULL）。
func strs(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// pgxTx 取事务背后的 pgx.Tx；不是本包签发的句柄（测试桩）直接报错。
func pgxTx(tx biz.Tx) (pgx.Tx, error) {
	p, ok := basedata.PgxTx(tx)
	if !ok {
		return nil, errors.New("cicd data: transaction handle is not a pgx transaction")
	}
	return p, nil
}

var _ = dbx.NilIfEmpty
