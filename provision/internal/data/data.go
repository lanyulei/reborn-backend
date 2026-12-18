// Package data 实现 biz 定义的仓储接口，是唯一允许 import 数据库驱动的层。
// 与 core 同库，只读写 provision_* 表，权限以 provision_engine_role 为准（core/migrations/0184_provision_init）：
// 配置表只读；栈只改锁、围栏与状态序号这几列；运行只推进不建单；状态版本、资源清单、未采纳状态、日志、
// 进度事件、计划文件由引擎写。只有 engine 角色连接数据库：runner 角色下不建连接池，本包的仓储也不会被调用。
package data

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/conf"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ProviderSet is data providers.
var ProviderSet = wire.NewSet(
	NewData,
	wire.Bind(new(biz.Pinger), new(*Data)),
	NewLocker, wire.Bind(new(loop.Locker), new(*locker)),
	NewCipher, wire.Bind(new(biz.Cipher), new(*Cipher)),
	NewCredentialIssuer, wire.Bind(new(biz.CredentialIssuer), new(*CredentialIssuer)),
	wire.Bind(new(biz.CloudIdentity), new(*CredentialIssuer)),
	NewAuditClient, wire.Bind(new(biz.AuditSource), new(*AuditClient)),
	NewAuditRepo,
	NewCloudOptions, wire.Bind(new(biz.CloudCatalog), new(*cloudOptions)),
	NewOptionsRepo, wire.Bind(new(biz.OptionsRepo), new(*optionsRepo)),
	wire.Bind(new(biz.VerifyRepo), new(*optionsRepo)),
	NewStateIORepo, wire.Bind(new(biz.StateIORepo), new(*stateIORepo)),
	wire.Bind(new(biz.AuditCursorRepo), new(*auditRepo)),
	wire.Bind(new(biz.AuditFactRepo), new(*auditRepo)),
	NewRunnerRepo, wire.Bind(new(biz.RunnerRepo), new(*runnerRepo)),
	NewRunRepo,
	wire.Bind(new(biz.DispatchRepo), new(*runRepo)),
	wire.Bind(new(biz.ProgressRepo), new(*runRepo)),
	wire.Bind(new(biz.SweepRepo), new(*runRepo)),
	wire.Bind(new(biz.PurgeRepo), new(*runRepo)),
	NewStateRepo,
	wire.Bind(new(biz.StateRepo), new(*stateRepo)),
	wire.Bind(new(biz.PlanRepo), new(*stateRepo)),
	wire.Bind(new(biz.PendingRepo), new(*stateRepo)),
	wire.Bind(new(biz.RestoreRepo), new(*stateRepo)),
)

// dataPingTimeout 启动连通性检查超时。
const dataPingTimeout = 3 * time.Second

// Data 持有共享连接池；runner 角色（未启用 engine）下 Pool 为 nil。
type Data struct {
	Pool *pgxpool.Pool
}

// NewData 构造连接池并 Ping 验证；cleanup 释放连接。未启用 engine 角色时不连接数据库：
// 执行节点部署在够不到数据库的网络区域，只凭 runner 配置启动。
func NewData(roles conf.Roles, c *conf.Data) (*Data, func(), error) {
	if !roles.Has(conf.RoleEngine) {
		return &Data{}, func() {}, nil
	}
	pool, err := dbx.NewPoolFromConf(c.GetDatabase(), dataPingTimeout)
	if err != nil {
		return nil, nil, err
	}
	return &Data{Pool: pool}, func() { pool.Close() }, nil
}

// Ping 健康检查（1s 超时）；未连接数据库（runner 角色）时恒为健康。
func (d *Data) Ping() error {
	if d.Pool == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return d.Pool.Ping(ctx)
}

// Cipher 引擎的加解密器 = kit/secretbox.Box（与 core 写路径同一实现）：解密云凭据与敏感变量，
// 加解密状态文件与计划文件。
type Cipher struct {
	box *secretbox.Box
}

// ErrMasterKeyUnavailable 主密钥未配置。
var ErrMasterKeyUnavailable = errors.New("master key unavailable")

// NewCipher 由配置构造。engine 角色必须配置主密钥：没有它既解不开云凭据，也读写不了任何状态，
// 与其让每一次领取、每一次状态读写在运行期失败，不如启动时就报出。未启用 engine 角色时不要求。
func NewCipher(roles conf.Roles, c *conf.Notify) (*Cipher, error) {
	box, err := secretbox.New(c.GetMaster().GetKey())
	if err != nil {
		return nil, err
	}
	if roles.Has(conf.RoleEngine) && !box.Enabled() {
		return nil, errors.New("notify.master.key is required by the engine role (REBORN_NOTIFY_MASTER_KEY, same value as core)")
	}
	return &Cipher{box: box}, nil
}

// Seal implements biz.Cipher.
func (c *Cipher) Seal(plaintext string) ([]byte, error) {
	out, err := c.box.Seal(plaintext)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return nil, ErrMasterKeyUnavailable
	}
	return out, err
}

// Open implements biz.Cipher。明文只应驻留调用栈与下发的任务里，不得写入日志与错误信息。
func (c *Cipher) Open(ciphertext []byte) (string, error) {
	out, err := c.box.Open(ciphertext)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return "", ErrMasterKeyUnavailable
	}
	return out, err
}

var (
	_ loop.Locker = (*locker)(nil)
	_ biz.Cipher  = (*Cipher)(nil)
	_ biz.Pinger  = (*Data)(nil)
)

// locker PG advisory lock 分布式互斥（会话级锁绑定专用连接，连接断即失主）。
type locker struct {
	data *Data
}

// NewLocker new a locker.
func NewLocker(data *Data) *locker { return &locker{data: data} }

// TryLock implements loop.Locker.
func (l *locker) TryLock(ctx context.Context, key string) (func(), bool, error) {
	return dbx.TryAdvisoryLock(ctx, l.data.Pool, key)
}

// 状态字面量拼进语句而不作参数（部分索引谓词与执行计划不变），取值只来自 kit/provisioncontract。
var (
	sqlQueued  = quote(provisioncontract.RunQueued)
	sqlRunning = quote(provisioncontract.RunRunning)
	sqlFailed  = quote(provisioncontract.RunFailed)
	// opPending 栈上待处理的状态操作（provision_state_op.status）。
	opPending    = quote(provisioncontract.OpPending)
	sqlUnknown   = quote(provisioncontract.RunUnknown)
	sqlApproved  = quote(provisioncontract.PendingStateApproved)
	sqlAdopted   = quote(provisioncontract.PendingStateAdopted)
	sqlAdoptFail = quote(provisioncontract.PendingStateFailed)

	sqlRestoreApproved = quote(provisioncontract.StateRestoreApproved)
	sqlRestoreRestored = quote(provisioncontract.StateRestoreRestored)
	sqlRestoreFailed   = quote(provisioncontract.StateRestoreFailed)
)

// blobPlanFile provision_run_blob.kind 的取值：执行器的计划文件。
const blobPlanFile = "plan_file"

// quote 把契约里的状态字面量包成 SQL 字符串常量（取值是固定的小写标识符，不含引号）。
func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// allRunKinds 契约里的全部运行类型（data_test.go 核对它与 provisioncontract.ValidRunKind 一致：契约新增类型而
// 这里没跟上时测试失败）。只读，不得修改。
var allRunKinds = []string{
	provisioncontract.RunPlan, provisioncontract.RunApply, provisioncontract.RunCheck, provisioncontract.RunSync,
	provisioncontract.RunValidate, provisioncontract.RunDetach,
}

// runKinds 契约里满足 pred 的运行类型（作数组实参传给语句，不在 SQL 里另写一份「哪些类型会写」）。
func runKinds(pred func(string) bool) []string {
	var out []string
	for _, k := range allRunKinds {
		if pred(k) {
			out = append(out, k)
		}
	}
	return dbx.TextArray(out)
}

// seconds 把时长转成 SQL 里与 interval '1 second' 相乘的实参。
func seconds(d time.Duration) float64 { return d.Seconds() }
