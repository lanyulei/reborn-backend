package conf

import "github.com/lanyulei/reborn/backend/kit/kitconf"

// SharedKeys implements kitconf.SharedKeySource：本服务参与启动期核对的共享密钥（kit/keycheck）。
// 新加一个「各服务必须相同」的密钥时在这里登记；漏登记的会被 keycheck.Audit 在启动期报出（kitconf.Master.key 与
// 名为 internal_key 的字段）。
func (x *Bootstrap) SharedKeys() []kitconf.SharedKey {
	return []kitconf.SharedKey{
		{Name: kitconf.SharedKeyMaster, Secret: x.GetNotify().GetMaster().GetKey()},
		{Name: kitconf.SharedKeyK8sInternal, Secret: x.GetK8S().GetInternalKey()},
		{Name: kitconf.SharedKeyAIInternal, Secret: x.GetAi().GetInternalKey()},
		{Name: kitconf.SharedKeyCicdInternal, Secret: x.GetCicd().GetInternalKey()},
		{Name: kitconf.SharedKeyTelemetryInternal, Secret: x.GetTelemetry().GetInternalKey()},
		{Name: kitconf.SharedKeyProvisionInternal, Secret: x.GetProvision().GetInternalKey()},
	}
}
