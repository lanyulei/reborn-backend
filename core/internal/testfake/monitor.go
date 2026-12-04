package testfake

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// MonitorStore 监控告警域的内存仓储：语义对齐 internal/data/monitor（范围过滤、乐观锁、重名、
// 引用检查、版本快照、发件箱领取顺序）。无事务回滚语义——原子性由 data 层集成测试覆盖。
// 运行表（告警事件、评估任务、发件箱）由评估引擎写，这里经 Seed* 预置。
type MonitorStore struct {
	mu         sync.Mutex
	now        func() time.Time
	groups     map[string]*biz.RuleGroup
	scopes     []*biz.RoleScope
	sources    map[string]*biz.Datasource
	secrets    map[string][]byte
	rules      map[string]*biz.Rule
	deleted    map[string]bool
	versions   map[string][]*biz.RuleVersion
	tasks      map[string][]*biz.EvalTask
	records    []*biz.EvalRecord
	alerts     map[string]*biz.Alert
	logs       []*biz.NotifyLog
	mutes      map[string]*biz.Mute
	subs       map[string]*biz.Subscription
	outbox     []*MonitorOutboxRow
	cfg        map[string]int
	failInsert error
	failCount  int
	// treeReads / countReads 分组树与规则计数被读取的次数（断言派发不做多余的读取）。
	treeReads  int
	countReads int
}

// GroupReads 分组树与规则计数各被读取了多少次。
func (s *MonitorStore) GroupReads() (tree, counts int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.treeReads, s.countReads
}

// MonitorOutboxRow 发件箱的一行。
type MonitorOutboxRow struct {
	biz.OutboxItem
	Status    int32
	LastError string
	Create    time.Time
}

// NewMonitorStore 构造内存仓储，预置迁移内置的根分组。
func NewMonitorStore() *MonitorStore {
	s := &MonitorStore{
		now: time.Now, groups: map[string]*biz.RuleGroup{}, sources: map[string]*biz.Datasource{}, secrets: map[string][]byte{},
		rules: map[string]*biz.Rule{}, deleted: map[string]bool{}, versions: map[string][]*biz.RuleVersion{},
		tasks: map[string][]*biz.EvalTask{}, alerts: map[string]*biz.Alert{}, mutes: map[string]*biz.Mute{},
		subs: map[string]*biz.Subscription{}, cfg: map[string]int{},
	}
	s.groups[mc.RootGroupID] = &biz.RuleGroup{ID: mc.RootGroupID, Path: "/" + mc.RootGroupID + "/", Name: "默认分组", CreateTime: s.now(), UpdateTime: s.now()}
	return s
}

// CfgVersion 某张配置表被 bump 的次数。
func (s *MonitorStore) CfgVersion(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg[name]
}

// SeedGroup 预置分组（parentID 为空 = 顶级）。
func (s *MonitorStore) SeedGroup(id, parentID, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := "/"
	if p, ok := s.groups[parentID]; ok {
		path = p.Path
	}
	s.groups[id] = &biz.RuleGroup{ID: id, ParentID: parentID, Path: path + id + "/", Name: name, CreateTime: s.now(), UpdateTime: s.now()}
}

// SeedRoleScope 预置角色授权。
func (s *MonitorStore) SeedRoleScope(roleID, groupID string, level int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scopes = append(s.scopes, &biz.RoleScope{RoleID: roleID, GroupID: groupID, Level: level, UpdateTime: s.now()})
}

// SeedAlert 预置告警事件（评估引擎的产物）。
func (s *MonitorStore) SeedAlert(a *biz.Alert) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *a
	s.alerts[a.ID] = &cp
}

// SeedOutbox 预置一条待派发的发件箱行。
func (s *MonitorStore) SeedOutbox(id, alertID string, kind, seq int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outbox = append(s.outbox, &MonitorOutboxRow{
		OutboxItem: biz.OutboxItem{ID: id, AlertID: alertID, Kind: kind, Seq: seq}, Status: mc.OutboxPending,
		Create: s.now().Add(time.Duration(len(s.outbox)) * time.Millisecond),
	})
}

// SeedEvalTask 预置评估任务。
func (s *MonitorStore) SeedEvalTask(t *biz.EvalTask) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *t
	s.tasks[t.RuleID] = append(s.tasks[t.RuleID], &cp)
}

// SeedEvalRecord 预置判定记录。
func (s *MonitorStore) SeedEvalRecord(r *biz.EvalRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *r
	s.records = append(s.records, &cp)
}

// RearmOutbox 模拟评估引擎在屏蔽解除后把已丢弃的行重新置为待派发：状态回到待派发，失败次数与
// 错误清零，入箱时间取当前（与 backend/monitor 的 queueOutbox 同语义）。行不是已丢弃状态时不动。
func (s *MonitorStore) RearmOutbox(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.outbox {
		if r.ID == id && r.Status == mc.OutboxDropped {
			r.Status, r.Attempts, r.LastError, r.Create = mc.OutboxPending, 0, "", s.now()
		}
	}
}

// SetAlert 改写告警事件（模拟评估引擎推进状态：屏蔽、恢复、关闭）。
func (s *MonitorStore) SetAlert(id string, mutate func(a *biz.Alert)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a, ok := s.alerts[id]; ok {
		mutate(a)
	}
}

// OutboxRow 读取发件箱行的当前状态（不存在返回 nil）。
func (s *MonitorStore) OutboxRow(id string) *MonitorOutboxRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.outbox {
		if r.ID == id {
			cp := *r
			return &cp
		}
	}
	return nil
}

// NotifyLogs 全部通知记录（按写入顺序）。
func (s *MonitorStore) NotifyLogs() []*biz.NotifyLog {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.logs)
}

// Alert 读取告警事件的当前状态。
func (s *MonitorStore) Alert(id string) *biz.Alert {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a, ok := s.alerts[id]; ok {
		cp := *a
		return &cp
	}
	return nil
}

// FailNextLogInsert 让下一次写通知记录失败（模拟派发事务中途出错）。
func (s *MonitorStore) FailNextLogInsert(err error) { s.FailLogInserts(1, err) }

// FailLogInserts 让接下来 n 次写通知记录失败。
func (s *MonitorStore) FailLogInserts(n int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failInsert, s.failCount = err, n
}

func inGroups(f biz.GroupFilter, groupID string) bool {
	return f.All || slices.Contains(f.IDs, groupID)
}

func pageOf[T any](items []T, page, pageSize int64) ([]T, int64) {
	total := int64(len(items))
	start := min((page-1)*pageSize, total)
	return items[start:min(start+pageSize, total)], total
}

func cloneRule(r *biz.Rule) *biz.Rule {
	cp := *r
	cp.Spec.Queries = slices.Clone(r.Spec.Queries)
	cp.Spec.DatasourceIDs = slices.Clone(r.Spec.DatasourceIDs)
	return &cp
}

// ---- 跨域窄接口桩 ----

// MonitorOrg 监控域跨域依赖的内存桩：角色、组织目录、部门负责人、值班与值班表名称。
// 字段在装配后只读；测试在启动前填好。
type MonitorOrg struct {
	// Admins 超级管理员用户。
	Admins []string
	// UserRoles 用户 → 启用角色。
	UserRoles map[string][]string
	// Roles 全部角色。
	Roles []biz.RoleRef
	// Users 可用用户 → 显示名。
	Users map[string]string
	// Disabled 已停用的用户 → 显示名：仍能查到名字（历史记录要显示），但不是可用用户。
	Disabled map[string]string
	// AlertReaders 持有「查询告警事件」接口权限的用户；DatasourceEditors 持有「编辑监控数据源」接口
	// 权限的用户；OncallViewers 持有「查询值班班次」接口权限的用户。超级管理员恒有。
	AlertReaders      []string
	DatasourceEditors []string
	OncallViewers     []string
	// Depts 部门 → 名称；Leaders 部门 → 负责人。
	Depts   map[string]string
	Leaders map[string][]string
	// Schedules 启用的值班表 → 名称；OnDutyUsers 值班表 → 当前值班人。
	Schedules   map[string]string
	OnDutyUsers map[string][]string
}

// EnabledRoleIDs implements biz.RoleSource.
func (o *MonitorOrg) EnabledRoleIDs(_ context.Context, userID string) (bool, []string, error) {
	if slices.Contains(o.Admins, userID) {
		return true, nil, nil
	}
	return false, o.UserRoles[userID], nil
}

// ListRoles implements biz.RoleDirectory.
func (o *MonitorOrg) ListRoles(context.Context) ([]biz.RoleRef, error) { return o.Roles, nil }

// ActiveUserIDs implements biz.Directory.
func (o *MonitorOrg) ActiveUserIDs(_ context.Context, ids []string) ([]string, error) {
	var out []string
	for _, id := range ids {
		if _, ok := o.Users[id]; ok && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out, nil
}

func pick(src map[string]string, ids []string) map[string]string {
	out := map[string]string{}
	for _, id := range ids {
		if name, ok := src[id]; ok {
			out[id] = name
		}
	}
	return out
}

// UserNames implements biz.Directory：停用的用户照样返回名字（与 system 域的口径一致）。
func (o *MonitorOrg) UserNames(_ context.Context, ids []string) (map[string]string, error) {
	out := pick(o.Users, ids)
	maps.Copy(out, pick(o.Disabled, ids))
	return out, nil
}

// CanReadAlerts implements biz.Permissions.
func (o *MonitorOrg) CanReadAlerts(_ context.Context, userID string) (bool, error) {
	return slices.Contains(o.Admins, userID) || slices.Contains(o.AlertReaders, userID), nil
}

// CanEditDatasource implements biz.Permissions.
func (o *MonitorOrg) CanEditDatasource(_ context.Context, userID string) (bool, error) {
	return slices.Contains(o.Admins, userID) || slices.Contains(o.DatasourceEditors, userID), nil
}

// CanViewOncallCalendar implements biz.Permissions：持有「查询值班班次」权限的用户（OncallViewers）。超级管理员恒有。
func (o *MonitorOrg) CanViewOncallCalendar(_ context.Context, userID string) (bool, error) {
	return slices.Contains(o.Admins, userID) || slices.Contains(o.OncallViewers, userID), nil
}

// DeptNames implements biz.Directory.
func (o *MonitorOrg) DeptNames(_ context.Context, ids []string) (map[string]string, error) {
	return pick(o.Depts, ids), nil
}

// DeptLeaderIDs implements biz.Directory.
func (o *MonitorOrg) DeptLeaderIDs(_ context.Context, deptID string, _ int, _ string) ([]string, error) {
	return o.Leaders[deptID], nil
}

// OnDuty implements biz.Duty.
func (o *MonitorOrg) OnDuty(_ context.Context, scheduleID string, _ time.Time) ([]string, error) {
	return o.OnDutyUsers[scheduleID], nil
}

// ScheduleNames implements biz.Schedules.
func (o *MonitorOrg) ScheduleNames(_ context.Context, ids []string) (map[string]string, error) {
	return pick(o.Schedules, ids), nil
}

// MonitorCipher 凭据加解密桩：Enabled=false 模拟主密钥未配置；密文 = "sealed:" + 明文。
type MonitorCipher struct {
	Enabled bool
}

// Seal implements biz.SecretCipher.
func (c *MonitorCipher) Seal(plaintext string) ([]byte, error) {
	if !c.Enabled {
		return nil, biz.ErrSecretUnavailable
	}
	return []byte("sealed:" + plaintext), nil
}

// Open implements biz.SecretCipher.
func (c *MonitorCipher) Open(sealed []byte) (string, error) {
	if !c.Enabled {
		return "", biz.ErrSecretUnavailable
	}
	return strings.TrimPrefix(string(sealed), "sealed:"), nil
}

// MonitorQueryClient 数据源查询桩：记录收到的连接配置；Err 非空时查询失败。
type MonitorQueryClient struct {
	mu     sync.Mutex
	Err    error
	Result *biz.QueryResult
	conns  []biz.Connection
	names  []string
	limits []int
	// Block 非空时查询阻塞到它被关闭（并发额度测试用）。
	Block chan struct{}
}

// Conns 收到过的连接配置（含凭据明文，供断言「沿用已保存凭据」）。
func (c *MonitorQueryClient) Conns() []biz.Connection {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.conns)
}

// Validate implements biz.QueryClient：只做最基本的地址检查。
func (c *MonitorQueryClient) Validate(conn biz.Connection) error {
	if !strings.HasPrefix(conn.URL, "http://") && !strings.HasPrefix(conn.URL, "https://") {
		return biz.DatasourceInvalid("base url scheme must be http or https")
	}
	return nil
}

// ValidateWriteURL implements biz.QueryClient：不做出站地址策略检查（用例已校验格式），恒通过。
func (c *MonitorQueryClient) ValidateWriteURL(string) error { return nil }

func (c *MonitorQueryClient) run(conn biz.Connection) (*biz.QueryResult, error) {
	c.mu.Lock()
	c.conns = append(c.conns, conn)
	block, err, res := c.Block, c.Err, c.Result
	c.mu.Unlock()
	if block != nil {
		<-block
	}
	if err != nil {
		return nil, err
	}
	if res == nil {
		res = &biz.QueryResult{Type: "vector"}
	}
	cp := *res
	return &cp, nil
}

// Instant implements biz.QueryClient.
func (c *MonitorQueryClient) Instant(_ context.Context, conn biz.Connection, _ string, _ time.Time, _ int) (*biz.QueryResult, error) {
	return c.run(conn)
}

// Range implements biz.QueryClient.
func (c *MonitorQueryClient) Range(_ context.Context, conn biz.Connection, _ string, _, _ time.Time, _ time.Duration, _ int) (*biz.QueryResult, error) {
	return c.run(conn)
}

// Names 收到过的补全请求记录（按调用顺序：__name__ / __label_names__ / 具体标签名）。
func (c *MonitorQueryClient) Names() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.names)
}

// Limits 收到过的补全 limit（与 Names 一一对应；断言用例层的夹紧）。
func (c *MonitorQueryClient) Limits() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.limits)
}

// MetricNames implements biz.QueryClient.
func (c *MonitorQueryClient) MetricNames(_ context.Context, conn biz.Connection, limit int) ([]string, error) {
	c.mu.Lock()
	c.conns = append(c.conns, conn)
	c.names = append(c.names, "__name__")
	c.limits = append(c.limits, limit)
	err := c.Err
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return []string{"up", "process_cpu_seconds_total"}, nil
}

// LabelNames implements biz.QueryClient.
func (c *MonitorQueryClient) LabelNames(_ context.Context, conn biz.Connection, limit int) ([]string, error) {
	c.mu.Lock()
	c.conns = append(c.conns, conn)
	c.names = append(c.names, "__label_names__")
	c.limits = append(c.limits, limit)
	err := c.Err
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return []string{"job", "instance"}, nil
}

// LabelValues implements biz.QueryClient.
func (c *MonitorQueryClient) LabelValues(_ context.Context, conn biz.Connection, label string, limit int) ([]string, error) {
	c.mu.Lock()
	c.conns = append(c.conns, conn)
	c.names = append(c.names, label)
	c.limits = append(c.limits, limit)
	err := c.Err
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return []string{"value-1", "value-2"}, nil
}

// MonitorTargets 通知对象候选项的内存桩（biz.TargetSource）。
type MonitorTargets struct {
	ScheduleItems []biz.TargetSchedule
	DeptItems     []biz.TargetDept
	UserItems     []biz.TargetUser
}

// Schedules implements biz.TargetSource.
func (m *MonitorTargets) Schedules(context.Context) ([]biz.TargetSchedule, error) {
	return m.ScheduleItems, nil
}

// Depts implements biz.TargetSource.
func (m *MonitorTargets) Depts(context.Context) ([]biz.TargetDept, error) { return m.DeptItems, nil }

// Users implements biz.TargetSource：登录名 / 昵称包含关键字的用户，至多 limit 个。
func (m *MonitorTargets) Users(_ context.Context, keyword string, limit int64) ([]biz.TargetUser, error) {
	out := make([]biz.TargetUser, 0, len(m.UserItems))
	for _, u := range m.UserItems {
		if int64(len(out)) < limit && (strings.Contains(u.Username, keyword) || strings.Contains(u.Nickname, keyword)) {
			out = append(out, u)
		}
	}
	return out, nil
}
