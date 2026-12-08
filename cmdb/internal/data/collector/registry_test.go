package collector

import (
	"slices"
	"testing"

	"github.com/lanyulei/reborn/backend/cmdb/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// 契约里的每个内置提供方都要有采集器、且只有一个：漏注册的提供方能建出采集源，却每次都采集失败。
func TestNewRegistry_CoversProviders(t *testing.T) {
	t.Parallel()
	var got []string
	for _, c := range NewRegistry(&conf.Sync{}, netguard.Policy{}) {
		got = append(got, c.Provider())
	}
	want := cmdbcontract.Providers()
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("registered providers = %v, want %v", got, want)
	}
}
