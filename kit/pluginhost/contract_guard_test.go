package pluginhost

import (
	"testing"

	"github.com/lanyulei/reborn/backend/kit/plugin/host"
	"github.com/lanyulei/reborn/backend/kit/pluginhost/contract"
)

// contract 包不依赖 kit/plugin/host，状态字面量是抄过去的：这里比对两边一致（登记表里的 state 列写的是宿主的 Status.State）。
func TestContractStatesMatchHost(t *testing.T) {
	t.Parallel()
	for name, pair := range map[string][2]string{
		"running": {contract.StateRunning, host.StateRunning}, "stopped": {contract.StateStopped, host.StateStopped},
		"backoff": {contract.StateBackoff, host.StateBackoff}, "quarantined": {contract.StateQuarantined, host.StateQuarantined},
		"disabled": {contract.StateDisabled, host.StateDisabled},
	} {
		if pair[0] != pair[1] {
			t.Errorf("%s: contract %q vs host %q", name, pair[0], pair[1])
		}
	}
}
