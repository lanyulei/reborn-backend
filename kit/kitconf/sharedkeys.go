package kitconf

// SharedKey 一个「各服务必须相同」的共享密钥：名称（system_key_check.name）与本机配置的取值。
// 核对逻辑在 kit/keycheck（含 pgx，仅 cmd 层）；这里只放不依赖驱动的类型，各服务的 conf 包据此实现 SharedKeySource。
type SharedKey struct {
	Name   string
	Secret string
}

// 共享密钥名。
const (
	// SharedKeyMaster 凭据加密主密钥（notify.master.key），全部服务相同。
	SharedKeyMaster = "master"
	// SharedKeyK8sInternal core 与容器平台数据面之间的身份头签名密钥。
	SharedKeyK8sInternal = "k8s_internal"
	// SharedKeyAIInternal core 与 AI 数据面之间的身份头签名密钥。
	SharedKeyAIInternal = "ai_internal"
	// SharedKeyCicdInternal core 与持续交付引擎之间的身份头签名密钥（调试终端中继；core 的 cicd.internal_key ↔ 引擎的 server.internal_key）。
	SharedKeyCicdInternal = "cicd_internal"
	// SharedKeyTelemetryInternal core 与日志链路数据面之间的身份头签名密钥（core 的 telemetry.internal_key ↔ 数据面的 server.internal_key）。
	SharedKeyTelemetryInternal = "telemetry_internal"
	// SharedKeyProvisionInternal core 与资源编排执行引擎之间的身份头签名密钥（实时候选项、状态导出 / 迁入；
	// core 的 provision.internal_key ↔ 引擎的 server.internal_key）。
	SharedKeyProvisionInternal = "provision_internal"
)

// SharedKeySource 由各服务的 conf.Bootstrap 实现（手写文件 internal/conf/keys.go）：列出本服务参与核对的共享密钥。
// kit/bootstrap.Run 在编译期要求配置类型实现它并据此填充核对清单，main 不再手列；keycheck.Audit 在启动期
// 用反射核对配置里按约定一定是共享密钥的值（kitconf.Master.key、名为 internal_key 的字段）都在清单里。
type SharedKeySource interface {
	SharedKeys() []SharedKey
}
