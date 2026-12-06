package conf

import "github.com/lanyulei/reborn/backend/kit/kitconf"

// SharedKeys implements kitconf.SharedKeySource：本服务参与启动期核对的共享密钥（kit/keycheck）。
func (x *Bootstrap) SharedKeys() []kitconf.SharedKey {
	return []kitconf.SharedKey{
		{Name: kitconf.SharedKeyMaster, Secret: x.GetNotify().GetMaster().GetKey()},
		{Name: kitconf.SharedKeyCicdInternal, Secret: x.GetServer().GetInternalKey()},
	}
}
