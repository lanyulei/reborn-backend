package worker

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	kitroles "github.com/lanyulei/reborn/backend/kit/roles"

	"github.com/go-kratos/kratos/v3/transport"
)

// 后台循环分组：worker 角色的进程可以只跑其中一部分（把知识库入库这类重活放到单独的
// 进程 / 机器上），每个分组对应一个业务域的全部循环。循环本身都是多实例安全的（SKIP LOCKED 或租约），
// 同一分组可以在多个进程里同时跑。
const (
	GroupOncall    = "oncall"
	GroupFile      = "file"
	GroupWorkflow  = "workflow"
	GroupTicket    = "ticket"
	GroupMonitor   = "monitor"
	GroupK8s       = "k8s"
	GroupJob       = "job"
	GroupKnowledge = "knowledge"
	GroupIncident  = "incident"
	GroupAgent     = "agent"
	GroupCicd      = "cicd"
	GroupTelemetry = "telemetry"
	GroupCost      = "cost"
	GroupCmdb      = "cmdb"
	GroupProvision = "provision"
	// 事件总线分组的名字在 bus.go（GroupBus）。
)

// GroupNames 全部分组（按固定顺序）。
var GroupNames = []string{GroupOncall, GroupFile, GroupWorkflow, GroupTicket, GroupMonitor, GroupK8s, GroupJob, GroupKnowledge, GroupIncident, GroupAgent, GroupCicd, GroupTelemetry, GroupCost, GroupCmdb, GroupProvision, GroupBus}

// LoopsEnv 选分组的环境变量（逗号分隔），优先于 conf.server.loops。
const LoopsEnv = "SERVER_LOOPS"

// Groups 本进程启用的循环分组。
type Groups map[string]struct{}

// NewGroups 解析分组：SERVER_LOOPS 优先，其次 conf.server.loops，两者皆空 = 全部。不认识的分组名直接报错
// （拼错一个字母就悄悄少跑一个域的循环，比启动失败危险得多）。
func NewGroups(c *conf.Server, logger *slog.Logger) (Groups, error) {
	set, explicit, err := kitroles.ResolveFrom(LoopsEnv, c.GetLoops(), GroupNames...)
	if err != nil {
		return nil, fmt.Errorf("server.loops: %w", err)
	}
	g := Groups(set)
	if explicit {
		logger.Warn("only some background loop groups are enabled in this process; make sure the others run elsewhere",
			"enabled", g.List(), "disabled", g.missing())
	}
	return g, nil
}

// Has 报告分组是否启用。
func (g Groups) Has(name string) bool {
	_, ok := g[name]
	return ok
}

// List 按固定顺序列出已启用的分组。
func (g Groups) List() []string {
	out := make([]string, 0, len(g))
	for _, name := range GroupNames {
		if g.Has(name) {
			out = append(out, name)
		}
	}
	return out
}

func (g Groups) missing() string {
	var out []string
	for _, name := range GroupNames {
		if !g.Has(name) {
			out = append(out, name)
		}
	}
	return strings.Join(out, ",")
}

// LoopSet 一个分组的循环（各域的 XxxLoops 都实现）。
type LoopSet interface {
	Servers() []transport.Server
}

// Named 分组名与它的循环。
type Named struct {
	Group string
	Loops LoopSet
}

// Servers 取出已启用分组的循环（供 kratos 托管）；未启用的分组一个都不起。
func (g Groups) Servers(sets ...Named) []transport.Server {
	var out []transport.Server
	for _, s := range sets {
		if g.Has(s.Group) {
			out = append(out, s.Loops.Servers()...)
		}
	}
	return out
}
