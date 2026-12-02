// Package biz 流程引擎业务核心：流程定义（有向图 DSL）与校验、条件表达式、执行状态机。
// 引擎与业务无关：只认 business_type + business_id + 变量，不认识工单等上层域。
package biz

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/idgen"
)

func (g *Graph) Validate() []Issue {
	v := &validator{g: g}
	v.structure()
	if len(v.issues) > 0 {
		return v.issues // 结构不成立时后续分析没有意义
	}
	v.nodeRules()
	v.reachability()
	v.parallelRegions()
	v.jumps()
	v.autoLoops()
	return v.issues
}

type validator struct {
	g      *Graph
	issues []Issue
}

func (v *validator) node(id, code, format string, args ...any) {
	v.issues = append(v.issues, Issue{NodeID: id, Code: code, Message: fmt.Sprintf(format, args...)})
}

func (v *validator) edge(id, code, format string, args ...any) {
	v.issues = append(v.issues, Issue{EdgeID: id, Code: code, Message: fmt.Sprintf(format, args...)})
}

// structure 基础结构：规模、ID 唯一、连线端点存在、开始 / 结束节点数量。
func (v *validator) structure() {
	g := v.g
	if len(g.Nodes) == 0 || len(g.Nodes) > maxNodes || len(g.Edges) > maxEdges {
		v.node("", "GRAPH_SIZE", "graph must have 1-%d nodes and at most %d edges", maxNodes, maxEdges)
		return
	}
	seen := make(map[string]struct{}, len(g.Nodes))
	starts, ends := 0, 0
	for i := range g.Nodes {
		n := &g.Nodes[i]
		if !idPattern.MatchString(n.ID) {
			v.node(n.ID, "NODE_ID_INVALID", "node id must be 1-64 letters, digits, underscores or hyphens")
			continue
		}
		if len(n.Name) > maxNodeName {
			v.node(n.ID, "NODE_NAME_TOO_LONG", "node name exceeds %d bytes", maxNodeName)
		}
		if _, dup := seen[n.ID]; dup {
			v.node(n.ID, "NODE_ID_DUPLICATE", "duplicate node id %q", n.ID)
		}
		seen[n.ID] = struct{}{}
		switch n.Type {
		case NodeStart:
			starts++
		case NodeEnd:
			ends++
		case NodeUserTask, NodeCC, NodeExclusive, NodeParallel, NodeInclusive, NodeTimer, NodeService, NodeSubProcess:
		default:
			v.node(n.ID, "NODE_TYPE_UNKNOWN", "unknown node type %q", n.Type)
		}
	}
	if starts != 1 {
		v.node("", "START_COUNT", "graph must have exactly one start node, got %d", starts)
	}
	if ends == 0 {
		v.node("", "END_MISSING", "graph must have at least one end node")
	}
	if len(g.Settings.Admins) > maxAdmins {
		v.node("", "ADMINS_INVALID", "workflow admins must be at most %d user ids", maxAdmins)
	}
	edgeIDs := make(map[string]struct{}, len(g.Edges))
	pairs := make(map[[2]string]struct{}, len(g.Edges))
	for i := range g.Edges {
		e := &g.Edges[i]
		if !idPattern.MatchString(e.ID) {
			v.edge(e.ID, "EDGE_ID_INVALID", "edge id must be 1-64 letters, digits, underscores or hyphens")
			continue
		}
		if _, dup := edgeIDs[e.ID]; dup {
			v.edge(e.ID, "EDGE_ID_DUPLICATE", "duplicate edge id %q", e.ID)
		}
		edgeIDs[e.ID] = struct{}{}
		if g.nodes[e.Source] == nil || g.nodes[e.Target] == nil {
			v.edge(e.ID, "EDGE_ENDPOINT_MISSING", "edge %q references a missing node", e.ID)
			continue
		}
		if e.Source == e.Target {
			v.edge(e.ID, "EDGE_SELF_LOOP", "edge %q connects a node to itself", e.ID)
		}
		pair := [2]string{e.Source, e.Target}
		if _, dup := pairs[pair]; dup {
			v.edge(e.ID, "EDGE_DUPLICATE", "duplicate edge from %q to %q", e.Source, e.Target)
		}
		pairs[pair] = struct{}{}
	}
}

// nodeRules 各类型节点的度数、处理人、条件规则；并编译条件表达式。
func (v *validator) nodeRules() {
	g := v.g
	g.programs = make(map[string]*condition, len(g.Edges))
	for i := range g.Nodes {
		n := &g.Nodes[i]
		out, in := g.out[n.ID], g.in[n.ID]
		if n.Type != NodeExclusive && n.Type != NodeInclusive {
			for _, e := range out {
				if e.Condition != "" || e.IsDefault {
					v.edge(e.ID, "CONDITION_NOT_ALLOWED", "only edges leaving an exclusive or inclusive gateway may carry a condition")
				}
			}
		}
		if !validFormPermissions(n) {
			v.node(n.ID, "FORM_PERMISSION_INVALID", "form permissions must map field codes to hidden, readonly, editable or required")
		}
		if n.Timeout != nil && n.Type != NodeUserTask {
			v.node(n.ID, "TIMEOUT_NOT_ALLOWED", "only user tasks may configure a timeout")
		}
		switch n.Type {
		case NodeStart:
			if in != 0 || len(out) != 1 {
				v.node(n.ID, "START_DEGREE", "start node must have no incoming and exactly one outgoing edge")
			}
		case NodeEnd:
			if len(out) != 0 || in == 0 {
				v.node(n.ID, "END_DEGREE", "end node must have incoming edges and no outgoing edge")
			}
		case NodeUserTask, NodeCC:
			if in == 0 || len(out) != 1 {
				v.node(n.ID, "TASK_DEGREE", "task node must have incoming edges and exactly one outgoing edge")
			}
			v.assignee(n)
			v.timeout(n)
			if n.OnReject != nil && n.OnReject.To != "" {
				if n.Type != NodeUserTask {
					v.node(n.ID, "ON_REJECT_NOT_ALLOWED", "only user tasks may configure a reject target")
				} else if t := g.nodes[n.OnReject.To]; t == nil || t.Type != NodeUserTask || t.ID == n.ID {
					v.node(n.ID, "ON_REJECT_TARGET", "reject target must be another user task")
				}
			}
		case NodeExclusive, NodeInclusive:
			v.exclusive(n, out, in)
		case NodeTimer, NodeService, NodeSubProcess:
			if in == 0 || len(out) != 1 {
				v.node(n.ID, "TASK_DEGREE", "task node must have incoming edges and exactly one outgoing edge")
			}
			v.waitNode(n)
		case NodeParallel:
			if in == 0 || len(out) == 0 {
				v.node(n.ID, "GATEWAY_DEGREE", "gateway must have incoming and outgoing edges")
			}
		}
	}
}

func (v *validator) exclusive(n *Node, out []*Edge, in int) {
	if in == 0 || len(out) == 0 {
		v.node(n.ID, "GATEWAY_DEGREE", "gateway must have incoming and outgoing edges")
		return
	}
	if len(out) == 1 { // 纯汇合：唯一出边无条件
		if out[0].Condition != "" {
			v.edge(out[0].ID, "CONDITION_NOT_ALLOWED", "the single outgoing edge of a merging gateway must not carry a condition")
		}
		return
	}
	defaults := 0
	for _, e := range out {
		if e.IsDefault {
			defaults++
			if e.Condition != "" {
				v.edge(e.ID, "DEFAULT_WITH_CONDITION", "the default branch must not carry a condition")
			}
			continue
		}
		switch {
		case strings.TrimSpace(e.Condition) == "":
			v.edge(e.ID, "CONDITION_MISSING", "branch condition is required")
		case len(e.Condition) > maxConditionSize:
			v.edge(e.ID, "CONDITION_TOO_LONG", "branch condition exceeds %d characters", maxConditionSize)
		default:
			prog, err := compileCondition(e.Condition)
			if err != nil {
				v.edge(e.ID, "CONDITION_INVALID", "invalid branch condition: %v", err)
				continue
			}
			v.g.programs[e.ID] = prog
		}
	}
	if defaults != 1 {
		v.node(n.ID, "DEFAULT_BRANCH", "an exclusive gateway with several branches must have exactly one default branch, got %d", defaults)
	}
}

func (v *validator) assignee(n *Node) {
	a := n.Assignee
	if a == nil || len(a.Rules) == 0 {
		v.node(n.ID, "ASSIGNEE_MISSING", "assignee rules are required")
		return
	}
	if len(a.Rules) > maxRulesPerNode {
		v.node(n.ID, "ASSIGNEE_TOO_MANY", "at most %d assignee rules per node", maxRulesPerNode)
	}
	if n.Type == NodeUserTask {
		switch a.Mode {
		case "", ModeAny, ModeAll, ModeSequential:
		default:
			v.node(n.ID, "ASSIGNEE_MODE", "unknown assignee mode %q", a.Mode)
		}
	}
	switch a.OnEmpty {
	case "", OnEmptySkip, OnEmptyAdmin:
	case OnEmptyBlock:
		if n.Type != NodeUserTask {
			v.node(n.ID, "ON_EMPTY_BLOCK_NOT_ALLOWED", "only user tasks may block the workflow when no assignee is found")
		}
	default:
		v.node(n.ID, "ASSIGNEE_ON_EMPTY", "unknown onEmpty policy %q", a.OnEmpty)
	}
	for _, r := range a.Rules {
		ok := true
		switch r.Kind {
		case RuleUser:
			ok = len(r.UserIDs) > 0 && len(r.UserIDs) <= maxRuleTargets
		case RuleRole:
			ok = len(r.RoleCodes) > 0 && len(r.RoleCodes) <= maxRuleTargets
		case RuleInitiator, RuleSuperAdmin, RuleHandlerDeptLeader, RuleHandlerDeptMember:
		case RuleDeptLeader:
			ok = r.Level >= 1 && r.Level <= maxDeptLevel
		case RuleDeptLeaderOf, RuleDeptMember:
			ok = r.DeptID != "" && len(r.DeptID) <= 64
		case RuleFormUser, RuleFormDeptLeader, RuleFormOncall, RuleFormDeptMember:
			ok = r.Field != "" && len(r.Field) <= 64
		case RuleOncall:
			ok = r.ScheduleID != "" && len(r.ScheduleID) <= 64 && len(r.GroupID) <= 64
		default:
			v.node(n.ID, "ASSIGNEE_RULE_UNKNOWN", "unknown assignee rule kind %q", r.Kind)
			continue
		}
		if !ok {
			v.node(n.ID, "ASSIGNEE_RULE_INVALID", "assignee rule %q is incomplete", r.Kind)
		}
	}
}

// timeout 人工任务的处理时限配置。
func (v *validator) timeout(n *Node) {
	t := n.Timeout
	if t == nil || n.Type != NodeUserTask {
		return
	}
	switch t.Action {
	case TimeoutRemind, TimeoutApprove, TimeoutReject, TimeoutAdmin:
	default:
		v.node(n.ID, "TIMEOUT_INVALID", "unknown timeout action %q", t.Action)
	}
	if !t.valid() {
		v.node(n.ID, "TIMEOUT_INVALID", "timeout duration is invalid")
	}
	if r := t.Remind; r != nil && (!r.valid() || r.WorkTime != t.WorkTime || r.Unit != t.Unit || r.Value >= t.Value) {
		v.node(n.ID, "TIMEOUT_INVALID", "the reminder must use the same unit and calendar as the timeout and be shorter")
	}
}

// waitNode 定时 / 自动任务 / 子流程节点各自的配置。
func (v *validator) waitNode(n *Node) {
	switch n.Type {
	case NodeTimer:
		t := n.Timer
		ok := t != nil
		if ok {
			switch t.Mode {
			case TimerDelay:
				ok = t.Duration != nil && t.Duration.valid()
			case TimerUntil:
				ok = t.Field != "" && len(t.Field) <= 64
			case TimerSignal:
				ok = signalPattern.MatchString(t.Signal)
			default:
				ok = false
			}
		}
		if !ok {
			v.node(n.ID, "TIMER_INVALID", "timer configuration is incomplete or invalid")
		}
	case NodeService:
		if n.Service == nil || !idgen.IsUUID(n.Service.WebhookID) {
			v.node(n.ID, "SERVICE_INVALID", "an automatic task must reference a webhook endpoint")
		}
	case NodeSubProcess:
		if n.SubProcess == nil || !definitionKeyPattern.MatchString(n.SubProcess.DefinitionKey) {
			v.node(n.ID, "SUBPROCESS_INVALID", "a sub-process node must reference a workflow key")
		}
	}
}

// reachability 每个节点都从开始节点可达，且都能到达某个结束节点（无孤岛、无死路）。
func (v *validator) reachability() {
	g := v.g
	var start string
	rev := make(map[string][]string, len(g.Nodes))
	var ends []string
	for i := range g.Nodes {
		switch n := &g.Nodes[i]; n.Type {
		case NodeStart:
			start = n.ID
		case NodeEnd:
			ends = append(ends, n.ID)
		}
	}
	for i := range g.Edges {
		rev[g.Edges[i].Target] = append(rev[g.Edges[i].Target], g.Edges[i].Source)
	}
	forward := walk([]string{start}, func(id string) []string {
		next := make([]string, 0, len(g.out[id]))
		for _, e := range g.out[id] {
			next = append(next, e.Target)
		}
		return next
	})
	backward := walk(ends, func(id string) []string { return rev[id] })
	for i := range g.Nodes {
		id := g.Nodes[i].ID
		if _, ok := forward[id]; !ok {
			v.node(id, "UNREACHABLE", "node is not reachable from the start node")
		} else if _, ok := backward[id]; !ok {
			v.node(id, "DEAD_END", "node cannot reach any end node")
		}
	}
}

// walk 从 seeds 出发做广度遍历，返回访问到的节点集合。
func walk(seeds []string, next func(id string) []string) map[string]struct{} {
	seen := make(map[string]struct{}, len(seeds))
	queue := slices.Clone(seeds)
	for _, s := range seeds {
		seen[s] = struct{}{}
	}
	for len(queue) > 0 {
		id := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		for _, n := range next(id) {
			if _, ok := seen[n]; !ok {
				seen[n] = struct{}{}
				queue = append(queue, n)
			}
		}
	}
	return seen
}

// parallelRegions 校验并行网关构成严格的块结构，并计算每个节点所在的并行区域。
//
// 引擎在并行汇聚处等齐「入边条数」个执行位置才继续，因此到达汇聚的执行位置必须
// 恰好来自与它配对的那一个分叉的各条分支，一个不多、一个不少。为此要求：
//  1. 入边多于一条的并行网关必是汇聚，且恰被一个分叉引用；汇聚的入边数 = 分叉的分支数；
//  2. 分支 = 从分叉的一条出边出发、到达配对汇聚之前经过的全部节点；同一分叉的各分支
//     互不相交，分支内不得出现开始 / 结束节点，也不得绕回分叉；
//  3. 进入分支的连线只能来自分叉自身或同一分支内部（不能从外面连进并行分支）；
//     进入汇聚的连线只能来自分叉自身（空分支）或它的分支内部；
//  4. 嵌套分叉的汇聚必须位于外层分支之内（不能直接借用外层的汇聚）。
//
// 满足以上各条时，并行区域构成一棵嵌套的树，任何一次分叉产生的执行位置都会且只会
// 在它配对的汇聚处合并。
func (v *validator) parallelRegions() {
	g := v.g
	joinOf := make(map[string]string, 8)                 // 汇聚 → 分叉
	enclosing := make(map[string][]string, len(g.Nodes)) // 节点 → 包围它的「分叉#分支」
	type region struct {
		fork, join string
		inside     map[string]struct{} // 全部分支的节点并集
	}
	var regions []region
	for i := range g.Nodes {
		f := &g.Nodes[i]
		if !paired(f.Type) {
			continue
		}
		if !g.isFork(f) {
			if f.Join != "" {
				v.node(f.ID, "JOIN_NOT_ALLOWED", "only a forking parallel gateway may reference a join")
			}
			continue
		}
		j := g.nodes[f.Join]
		if j == nil || j.Type != f.Type || j.ID == f.ID {
			v.node(f.ID, "JOIN_MISSING", "a forking gateway must reference its joining gateway of the same type")
			continue
		}
		if other, taken := joinOf[j.ID]; taken {
			v.node(f.ID, "JOIN_SHARED", "join %q is already paired with fork %q", j.ID, other)
			continue
		}
		joinOf[j.ID] = f.ID
		if g.in[j.ID] != len(g.out[f.ID]) {
			v.node(f.ID, "JOIN_MISMATCH", "fork has %d branches but its join has %d incoming edges", len(g.out[f.ID]), g.in[j.ID])
		}
		r := region{fork: f.ID, join: j.ID, inside: map[string]struct{}{}}
		escaped, overlapped := false, false
		for branch, first := range g.out[f.ID] {
			if first.Target == j.ID {
				continue // 空分支：直接连到汇聚
			}
			nodes := walk([]string{first.Target}, func(id string) []string {
				next := make([]string, 0, len(g.out[id]))
				for _, e := range g.out[id] {
					if e.Target != j.ID {
						next = append(next, e.Target)
					}
				}
				return next
			})
			tag := f.ID + "#" + strconv.Itoa(branch)
			for id := range nodes {
				if t := g.nodes[id].Type; t == NodeStart || t == NodeEnd || id == f.ID {
					escaped = true
				}
				if _, dup := r.inside[id]; dup {
					overlapped = true
				}
				r.inside[id] = struct{}{}
				enclosing[id] = append(enclosing[id], tag)
			}
		}
		if escaped {
			v.node(f.ID, "PARALLEL_ESCAPE", "a parallel branch must reach its join; it cannot end the flow or leave the branch")
		}
		if overlapped {
			v.node(f.ID, "PARALLEL_OVERLAP", "branches of a parallel gateway must not share nodes")
		}
		regions = append(regions, r)
	}

	// 入边多于一条的并行网关必须是某个分叉的汇聚（否则它会永远等不齐）。
	for i := range g.Nodes {
		n := &g.Nodes[i]
		if paired(n.Type) && g.in[n.ID] > 1 {
			if _, ok := joinOf[n.ID]; !ok {
				v.node(n.ID, "JOIN_UNPAIRED", "a parallel gateway with several incoming edges must be the join of a fork")
			}
		}
	}

	g.regions = make(map[string]string, len(enclosing))
	for id, tags := range enclosing {
		slices.Sort(tags)
		g.regions[id] = strings.Join(tags, ",")
	}

	// 连线不得穿越并行区域的边界。
	for _, r := range regions {
		for i := range g.Edges {
			e := &g.Edges[i]
			_, srcIn := r.inside[e.Source]
			_, dstIn := r.inside[e.Target]
			switch {
			case dstIn && !srcIn && e.Source != r.fork:
				// 从外面连进并行分支。
				v.edge(e.ID, "PARALLEL_ENTRY", "an edge may not enter a parallel branch from outside its fork")
			case dstIn && srcIn && g.regions[e.Source] != g.regions[e.Target] && !nestedStep(g, e):
				// 同一分叉内跨分支。
				v.edge(e.ID, "PARALLEL_CROSS", "an edge may not connect two different parallel branches")
			case e.Target == r.join && !srcIn && e.Source != r.fork:
				v.edge(e.ID, "PARALLEL_ENTRY", "an edge may not enter a join from outside its fork")
			}
		}
		// 嵌套：内层分叉位于本区域内时，它的汇聚也必须在本区域内。
		for inner, fork := range joinOf {
			if _, forkIn := r.inside[fork]; !forkIn {
				continue
			}
			if _, joinIn := r.inside[inner]; !joinIn {
				v.node(fork, "JOIN_OUTSIDE", "the join of a nested fork must stay inside the enclosing parallel branch")
			}
		}
	}
}

// nestedStep 报告连线是否是「进入内层分叉的分支」或「从内层分支到内层汇聚」这类合法的
// 嵌套层级变化：一端是并行网关，且两端的区域签名互为前缀扩展。
func nestedStep(g *Graph, e *Edge) bool {
	src, dst := g.nodes[e.Source], g.nodes[e.Target]
	a, b := g.regions[e.Source], g.regions[e.Target]
	if paired(src.Type) && isExtension(a, b) {
		return true // 分叉 → 分支首节点
	}
	return paired(dst.Type) && isExtension(b, a) // 分支末节点 → 汇聚
}

// isExtension 报告区域签名 inner 是否是在 outer 的基础上多套了若干层分支。
func isExtension(outer, inner string) bool {
	if outer == "" {
		return inner != ""
	}
	have := strings.Split(inner, ",")
	for _, tag := range strings.Split(outer, ",") {
		if !slices.Contains(have, tag) {
			return false
		}
	}
	return len(have) > strings.Count(outer, ",")+1
}

// jumps 拒绝去向必须留在同一并行区域内（跨区域移动执行位置会破坏并行配对）。
func (v *validator) jumps() {
	g := v.g
	for i := range g.Nodes {
		n := &g.Nodes[i]
		if n.OnReject != nil && n.OnReject.To != "" && g.nodes[n.OnReject.To] != nil && !g.SameRegion(n.ID, n.OnReject.To) {
			v.node(n.ID, "ON_REJECT_REGION", "reject target must be in the same parallel branch")
		}
	}
}

// autoLoops 不经过任何人工任务的回路会让引擎空转：在去掉人工任务后的子图上找环。
func (v *validator) autoLoops() {
	g := v.g
	const (
		white = iota
		grey
		black
	)
	color := make(map[string]int, len(g.Nodes))
	var visit func(id string) bool
	visit = func(id string) bool {
		color[id] = grey
		for _, e := range g.out[id] {
			t := g.nodes[e.Target]
			if t.Type == NodeUserTask {
				continue
			}
			switch color[t.ID] {
			case grey:
				return true
			case white:
				if visit(t.ID) {
					return true
				}
			}
		}
		color[id] = black
		return false
	}
	for i := range g.Nodes {
		n := &g.Nodes[i]
		if n.Type != NodeUserTask && color[n.ID] == white && visit(n.ID) {
			v.node(n.ID, "AUTO_LOOP", "the flow contains a loop that passes no user task")
			return
		}
	}
}

// validFormPermissions 节点的字段权限是否合法：字段码与表单标识非空且 ≤64 位、权限取值在
// 约定范围内、通用与各表单专属的合计条数不超过上限。
func validFormPermissions(n *Node) bool {
	valid := func(perms map[string]string) bool {
		for field, perm := range perms {
			if _, ok := permRank[perm]; !ok || field == "" || len(field) > 64 {
				return false
			}
		}
		return true
	}
	total := len(n.FormPermissions)
	if !valid(n.FormPermissions) {
		return false
	}
	for form, perms := range n.FormPermissionsByForm {
		if form == "" || len(form) > 64 || len(perms) == 0 || !valid(perms) {
			return false
		}
		total += len(perms)
	}
	return total <= maxFormPermissions
}
