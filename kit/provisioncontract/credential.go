package provisioncontract

import (
	"errors"
	"fmt"
	"regexp"
)

// ---------------------------------------------------------------------------
// 写凭据的临时凭据签发（provision_account.write_sts，jsonb）
//
// 配置之后，云账号保存的写凭据（长期密钥）只由引擎用来向云厂商的 STS 换取临时凭据，不再下发给执行节点：
// 执行类运行拿到的是有效期只覆盖这一次运行的临时凭据。节点失联后拿不到新的，旧的到期即失效——
// 这是云这一侧的围栏。到期时刻在调用云接口之前就写进 provision_run.cred_expire_time，
// 节点失联时栈的围栏期覆盖到它为止。
// ---------------------------------------------------------------------------

// 临时凭据的签发方式（WriteSTS.Kind）。
const (
	STSAliyun  = "aliyun"  // 阿里云 STS AssumeRole
	STSTencent = "tencent" // 腾讯云 STS AssumeRole
)

const (
	// STSMinDurationSeconds 两家云的 AssumeRole 都接受的最短有效期。
	STSMinDurationSeconds int32 = 900
	// STSMaxDurationSeconds 角色最大会话时长的上限（两家云都是 12 小时）。
	STSMaxDurationSeconds int32 = 43200
	// STSDefaultMaxDurationSeconds 未填 max_duration_seconds 时的取值：两家云新建角色的缺省最大会话时长下限。
	STSDefaultMaxDurationSeconds int32 = 3600
	// STSExpiryMarginSeconds 记入 cred_expire_time 的余量：引擎与云的时钟偏差，加上签发请求在途的时间。
	STSExpiryMarginSeconds int32 = 120
	// STSSessionPrefix 角色会话名的前缀，后接运行 ID：云的操作审计里据此对到平台的运行。
	STSSessionPrefix = "reborn-"
)

// WriteSTS 临时凭据签发的配置。零值不可用，经 Validate 校验。
type WriteSTS struct {
	// Kind 签发方式（STS*）。
	Kind string `json:"kind"`
	// RoleARN 要扮演的角色：写凭据的长期密钥须有扮演它的权限，资源的读写权限授在这个角色上。
	RoleARN string `json:"role_arn"`
	// MaxDurationSeconds 角色的最大会话时长（秒），须与云上角色的设置一致：运行所需的有效期
	// （时限 + 收尾宽限）超过它即不派发，而不是签发一份中途会过期的凭据。
	MaxDurationSeconds int32 `json:"max_duration_seconds"`
	// Region 腾讯云 STS 的接入地域（如 ap-guangzhou）；阿里云不用。
	Region string `json:"region,omitempty"`
}

var (
	aliyunRoleARN  = regexp.MustCompile(`^acs:ram::[0-9]{1,32}:role/[A-Za-z0-9.@_/-]{1,128}$`)
	tencentRoleARN = regexp.MustCompile(`^qcs::cam::uin/[0-9]{1,32}:roleName/[A-Za-z0-9.@_/+=,-]{1,128}$`)
	stsRegion      = regexp.MustCompile(`^[a-z][a-z0-9-]{1,31}$`)
)

// ErrSTSInvalid 临时凭据签发的配置不合法；以 %w 包装具体原因。
var ErrSTSInvalid = errors.New("invalid temporary credential settings")

// Normalize 补缺省值（未填最大会话时长取 STSDefaultMaxDurationSeconds）。
func (c *WriteSTS) Normalize() {
	if c.MaxDurationSeconds == 0 {
		c.MaxDurationSeconds = STSDefaultMaxDurationSeconds
	}
}

// Validate 校验配置。
func (c *WriteSTS) Validate() error {
	switch c.Kind {
	case STSAliyun:
		if !aliyunRoleARN.MatchString(c.RoleARN) {
			return fmt.Errorf("%w: role_arn must look like acs:ram::<account id>:role/<role name>", ErrSTSInvalid)
		}
		if c.Region != "" {
			return fmt.Errorf("%w: region is only used by %s", ErrSTSInvalid, STSTencent)
		}
	case STSTencent:
		if !tencentRoleARN.MatchString(c.RoleARN) {
			return fmt.Errorf("%w: role_arn must look like qcs::cam::uin/<uin>:roleName/<role name>", ErrSTSInvalid)
		}
		if !stsRegion.MatchString(c.Region) {
			return fmt.Errorf("%w: region is required for %s (for example ap-guangzhou)", ErrSTSInvalid, STSTencent)
		}
	default:
		return fmt.Errorf("%w: unknown kind %q", ErrSTSInvalid, c.Kind)
	}
	if c.MaxDurationSeconds < STSMinDurationSeconds || c.MaxDurationSeconds > STSMaxDurationSeconds {
		return fmt.Errorf("%w: max_duration_seconds must be between %d and %d", ErrSTSInvalid, STSMinDurationSeconds, STSMaxDurationSeconds)
	}
	return nil
}

// STSEnv 一种签发方式对应的三个环境变量名：访问密钥 ID、密钥、会话令牌。写凭据里须有前两个（长期密钥，
// 引擎用它调 STS）；下发给节点的任务里这三个是临时凭据，长期密钥不出引擎。
type STSEnv struct{ KeyID, Secret, Token string }

// STSEnvNames 返回 kind 对应的环境变量名；未知的 kind 返回 ok = false。
func STSEnvNames(kind string) (STSEnv, bool) {
	switch kind {
	case STSAliyun:
		return STSEnv{KeyID: "ALICLOUD_ACCESS_KEY", Secret: "ALICLOUD_SECRET_KEY", Token: "ALICLOUD_SECURITY_TOKEN"}, true //nolint:gosec // 环境变量的名字，不是凭据
	case STSTencent:
		return STSEnv{KeyID: "TENCENTCLOUD_SECRET_ID", Secret: "TENCENTCLOUD_SECRET_KEY", Token: "TENCENTCLOUD_SECURITY_TOKEN"}, true //nolint:gosec // 环境变量的名字，不是凭据
	}
	return STSEnv{}, false
}

// STSDuration 一次运行要申请的有效期（秒）：覆盖运行的最迟结束时间（时限 + 收尾宽限），不短于云接受的下限。
// 超过角色的最大会话时长返回 ok = false：不签发一份会在运行中途过期的凭据。
func STSDuration(needSeconds int64, maxSeconds int32) (seconds int32, ok bool) {
	need := max(needSeconds, int64(STSMinDurationSeconds))
	if need > int64(maxSeconds) {
		return 0, false
	}
	return int32(need), true //nolint:gosec // 不超过 maxSeconds（int32）
}

// STSSessionName 角色会话名：前缀 + 运行 ID（两家云都接受字母、数字与 . @ - _，长度在限内）。
func STSSessionName(runID string) string { return STSSessionPrefix + runID }
