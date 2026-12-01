//go:build integration

package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/operator"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/go-kratos/kratos/v3/errors"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// missingBundleID 是不存在于库中的合法 UUID。
	missingBundleID = "018f3e1a-ffff-7000-8000-000000000001"
	// testOperatorID 审计列断言用的操作者。
	testOperatorID = "018f3e1a-0000-7000-8000-0000000000aa"
)

// digestOf 由名字派生一个合法的小写十六进制摘要：同一摘要只能登记在一个插件包下，
// 各测试包因此各用各的。
func digestOf(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

// newIntegrationPluginData 构造真实连接池并清空插件各表；护栏与其余域相同：库名不含
// "test" 直接失败（集成测试 TRUNCATE 业务表，禁止指向开发库）。
func newIntegrationPluginData(t *testing.T) *basedata.Data {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_SOURCE")
	if dsn == "" {
		t.Skip("TEST_DATABASE_SOURCE not set, skipping data integration tests")
	}
	if cfg, err := pgxpool.ParseConfig(dsn); err != nil {
		t.Fatalf("parse TEST_DATABASE_SOURCE: %v", err)
	} else if db := cfg.ConnConfig.Database; !strings.Contains(db, "test") {
		t.Fatalf("TEST_DATABASE_SOURCE 指向库 %q：库名须含 \"test\"（集成测试会 TRUNCATE 业务表，禁止指向开发/生产库；请用 reborn_test）", db)
	}
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dsn}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE plugin_bundle, plugin_item, plugin_instance, plugin_host, plugin_discovery, plugin_audit"); err != nil {
		t.Fatalf("truncate tables: %v", err)
	}
	return d
}

// newBundleDO 返回带固定 ID 的 cmdb 分组插件包 DO（每个插件声明一个资源类型）。
func newBundleDO(id, name string, items ...string) *biz.Bundle {
	b := &biz.Bundle{
		ID:       id,
		Group:    pluginhost.GroupCMDB,
		Name:     name,
		Version:  "1.0.0",
		FileName: name + "-linux-amd64",
		SHA256:   digestOf(name),
		Limits:   pluginhost.Limits{MemoryMB: 128, CPUs: 0.5},
		Enabled:  true,
		Remark:   "备注 " + name,
	}
	for _, item := range items {
		b.Items = append(b.Items, biz.Item{Name: item, Title: "插件 " + item, Meta: pluginhost.ItemMeta{Models: []string{"host", "disk"}}})
	}
	return b
}

// keep 是「原样保留」的改动：只刷新 update_time / update_user。
func keep(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
	return &biz.BundleMutation{Next: current}, nil
}

// allow 是放行的删除守卫。
func allow(context.Context, *biz.Bundle) (*biz.AuditEntry, error) { return nil, nil }

// seedInstance 直接写一行实例状态；age 为距今多久上报的（PG interval 字面量）。
func seedInstance(t *testing.T, d *basedata.Data, instanceID, bundleID string, revision int64, state, age string) {
	t.Helper()
	if _, err := d.Pool.Exec(context.Background(),
		`INSERT INTO plugin_instance (instance_id, bundle_id, group_code, revision, version, state, isolation, pid, starts, memory_bytes, last_error, report_time)
		 VALUES ($1, $2, 'cmdb', $3, '1.0.0', $4, 'watchdog', 4242, 3, 1048576, $5, now() - $6::interval)`,
		instanceID, bundleID, revision, state, "err of "+instanceID, age); err != nil {
		t.Fatalf("seed instance %s: %v", instanceID, err)
	}
}

func TestIntegration_BundleCreateGetList(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	ctx := operator.WithID(context.Background(), testOperatorID)

	// 新建：jsonb 限额 / 元数据、bytea 签名往返；revision 取缺省 1；插件按名升序。
	collector := newBundleDO("018f3e1a-0304-7000-8000-0000000000c1", "collector", "ucloud", "huawei")
	collector.Signature = bytes.Repeat([]byte{7}, 64)
	if err := repo.CreateBundle(ctx, collector, nil); err != nil {
		t.Fatalf("CreateBundle() error = %v", err)
	}
	got, err := repo.GetBundle(ctx, collector.ID)
	if err != nil {
		t.Fatalf("GetBundle() error = %v", err)
	}
	if got.Group != pluginhost.GroupCMDB || got.Name != "collector" || got.Version != "1.0.0" ||
		got.FileName != "collector-linux-amd64" || got.SHA256 != digestOf("collector") || !bytes.Equal(got.Signature, collector.Signature) ||
		!got.Enabled || got.Revision != 1 || got.RestartSeq != 0 || got.Remark != "备注 collector" {
		t.Fatalf("GetBundle() = %+v", got)
	}
	if got.Limits != (pluginhost.Limits{MemoryMB: 128, CPUs: 0.5}) {
		t.Fatalf("GetBundle() limits = %+v", got.Limits)
	}
	if got.CreateTime.IsZero() || !got.CreateTime.Equal(got.UpdateTime) {
		t.Fatalf("GetBundle() timestamps = %v / %v", got.CreateTime, got.UpdateTime)
	}
	if len(got.Items) != 2 || got.Items[0].Name != "huawei" || got.Items[1].Name != "ucloud" ||
		got.Items[0].BundleID != collector.ID || got.Items[0].Group != pluginhost.GroupCMDB ||
		got.Items[0].Title != "插件 huawei" || !slices.Equal(got.Items[0].Meta.Models, []string{"host", "disk"}) {
		t.Fatalf("GetBundle() items = %+v", got.Items)
	}
	var createUser, updateUser *string
	if err := d.Pool.QueryRow(ctx, "SELECT create_user::text, update_user::text FROM plugin_bundle WHERE id = $1", collector.ID).
		Scan(&createUser, &updateUser); err != nil {
		t.Fatalf("read audit columns: %v", err)
	}
	if createUser == nil || *createUser != testOperatorID || updateUser == nil || *updateUser != testOperatorID {
		t.Fatalf("audit columns = %v / %v, want operator", createUser, updateUser)
	}

	// 唯一冲突按约束名映射；失败的创建整体回滚（不留半个包）。
	dup := newBundleDO("018f3e1a-0304-7000-8000-0000000000c2", "collector", "other")
	if err := repo.CreateBundle(ctx, dup, nil); !errors.Is(err, biz.ErrBundleNameExists) {
		t.Fatalf("CreateBundle(dup name) error = %v, want ErrBundleNameExists", err)
	}
	dupItem := newBundleDO("018f3e1a-0304-7000-8000-0000000000c3", "second", "qiniu", "huawei")
	if err := repo.CreateBundle(ctx, dupItem, nil); !errors.Is(err, biz.ErrItemNameExists) {
		t.Fatalf("CreateBundle(dup item) error = %v, want ErrItemNameExists", err)
	}
	if _, err := repo.GetBundle(ctx, dupItem.ID); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("GetBundle(rolled back) error = %v, want ErrBundleNotFound", err)
	}
	if item, err := repo.FindItem(ctx, pluginhost.GroupCMDB, "qiniu"); err != nil || item != nil {
		t.Fatalf("FindItem(rolled back) = %+v, %v, want nil, nil", item, err)
	}
	if _, err := repo.GetBundle(ctx, missingBundleID); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("GetBundle(missing) error = %v, want ErrBundleNotFound", err)
	}

	// 无签名 / 零值限额：signature 落 NULL，limits 落 '{}'。
	sms := newBundleDO("018f3e1a-0304-7000-8000-0000000000c4", "sms_gateway")
	sms.Group, sms.Limits, sms.Remark = pluginhost.GroupNotify, pluginhost.Limits{}, "50%_off 渠道"
	sms.Items = []biz.Item{{Name: "sms_acme"}}
	if err := repo.CreateBundle(ctx, sms, nil); err != nil {
		t.Fatalf("CreateBundle(notify) error = %v", err)
	}
	var (
		signatureIsNull bool
		limits, meta    string
	)
	if err := d.Pool.QueryRow(ctx,
		"SELECT b.signature IS NULL, b.limits::text, i.meta::text FROM plugin_bundle b JOIN plugin_item i ON i.bundle_id = b.id WHERE b.id = $1",
		sms.ID).Scan(&signatureIsNull, &limits, &meta); err != nil {
		t.Fatalf("read raw columns: %v", err)
	}
	if !signatureIsNull || limits != "{}" || meta != "{}" {
		t.Fatalf("raw columns = null %v / %s / %s, want NULL / {} / {}", signatureIsNull, limits, meta)
	}
	if got, err = repo.GetBundle(ctx, sms.ID); err != nil || len(got.Signature) != 0 || got.Limits != (pluginhost.Limits{}) ||
		len(got.Items) != 1 || len(got.Items[0].Meta.Models) != 0 {
		t.Fatalf("GetBundle(notify) = %+v, %v", got, err)
	}

	// 列表：分组 / 关键字（包名或备注，LIKE 元字符按字面匹配）/ 分页；带插件清单。
	third := newBundleDO("018f3e1a-0304-7000-8000-0000000000c5", "edge", "edge_probe")
	if err := repo.CreateBundle(ctx, third, nil); err != nil {
		t.Fatalf("CreateBundle(third) error = %v", err)
	}
	items, total, err := repo.ListBundles(ctx, biz.BundleFilter{Group: pluginhost.GroupCMDB}, 1, 20)
	if err != nil || total != 2 || len(items) != 2 {
		t.Fatalf("ListBundles(group) = %d items, total %d, err %v, want 2/2", len(items), total, err)
	}
	if items[0].ID != third.ID || items[1].ID != collector.ID || len(items[1].Items) != 2 || len(items[0].Items) != 1 {
		t.Fatalf("ListBundles(group) order/items = %+v / %+v", items[0], items[1])
	}
	if items, total, err = repo.ListBundles(ctx, biz.BundleFilter{Keyword: "collect"}, 1, 20); err != nil || total != 1 || items[0].ID != collector.ID {
		t.Fatalf("ListBundles(name keyword) = %+v, total %d, err %v", items, total, err)
	}
	if items, total, err = repo.ListBundles(ctx, biz.BundleFilter{Keyword: "50%_off"}, 1, 20); err != nil || total != 1 || items[0].ID != sms.ID {
		t.Fatalf("ListBundles(remark keyword) = %+v, total %d, err %v", items, total, err)
	}
	if _, total, err = repo.ListBundles(ctx, biz.BundleFilter{Keyword: "%"}, 1, 20); err != nil || total != 1 {
		t.Fatalf("ListBundles(literal %%) total = %d, err %v, want 1 (escaped)", total, err)
	}
	if items, total, err = repo.ListBundles(ctx, biz.BundleFilter{}, 2, 2); err != nil || total != 3 || len(items) != 1 || items[0].ID != collector.ID {
		t.Fatalf("ListBundles(paged) = %+v, total %d, err %v", items, total, err)
	}
	if items, total, err = repo.ListBundles(ctx, biz.BundleFilter{Keyword: "nothing-matches"}, 1, 20); err != nil || total != 0 || len(items) != 0 {
		t.Fatalf("ListBundles(no match) = %d items, total %d, err %v", len(items), total, err)
	}

	// FindItem：按分组 + 插件名。
	item, err := repo.FindItem(ctx, pluginhost.GroupCMDB, "huawei")
	if err != nil || item == nil || item.BundleID != collector.ID || item.Title != "插件 huawei" ||
		!slices.Equal(item.Meta.Models, []string{"host", "disk"}) {
		t.Fatalf("FindItem() = %+v, %v", item, err)
	}
	if item, err = repo.FindItem(ctx, pluginhost.GroupNotify, "huawei"); err != nil || item != nil {
		t.Fatalf("FindItem(other group) = %+v, %v, want nil, nil", item, err)
	}
}

func TestIntegration_BundleMutate(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	ctx := context.Background()

	collector := newBundleDO("018f3e1a-0304-7000-8000-0000000000d1", "collector", "huawei", "ucloud")
	other := newBundleDO("018f3e1a-0304-7000-8000-0000000000d2", "other", "qiniu")
	for _, b := range []*biz.Bundle{collector, other} {
		if err := repo.CreateBundle(ctx, b, nil); err != nil {
			t.Fatalf("CreateBundle(%s) error = %v", b.Name, err)
		}
	}
	// 把 update_time 拨回过去，便于断言「每次改动都刷新」。
	if _, err := d.Pool.Exec(ctx, "UPDATE plugin_bundle SET update_time = now() - interval '1 hour'"); err != nil {
		t.Fatalf("age update_time: %v", err)
	}
	read := func() *biz.Bundle {
		t.Helper()
		got, err := repo.GetBundle(ctx, collector.ID)
		if err != nil {
			t.Fatalf("GetBundle() error = %v", err)
		}
		return got
	}
	before := read()

	// 回调收到的是锁定的当前行（含插件清单）；不带标记的改动：两个计数都不动，
	// update_time / update_user 刷新。
	opCtx := operator.WithID(ctx, testOperatorID)
	if err := repo.MutateBundle(opCtx, collector.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		if current.ID != collector.ID || current.Revision != 1 || len(current.Items) != 2 || current.Items[0].Name != "huawei" {
			t.Errorf("mutate got current = %+v", current)
		}
		next := *current
		next.Remark, next.Enabled = "只改备注", false
		return &biz.BundleMutation{Next: &next}, nil
	}); err != nil {
		t.Fatalf("MutateBundle(remark) error = %v", err)
	}
	got := read()
	if got.Remark != "只改备注" || got.Enabled || got.Revision != 1 || got.RestartSeq != 0 || len(got.Items) != 2 {
		t.Fatalf("MutateBundle(remark) = %+v", got)
	}
	if !got.UpdateTime.After(before.UpdateTime) || !got.CreateTime.Equal(before.CreateTime) {
		t.Fatalf("MutateBundle(remark) update_time = %v (was %v)", got.UpdateTime, before.UpdateTime)
	}
	var updateUser, createUser *string
	if err := d.Pool.QueryRow(ctx, "SELECT update_user::text, create_user::text FROM plugin_bundle WHERE id = $1", collector.ID).
		Scan(&updateUser, &createUser); err != nil {
		t.Fatalf("read audit columns: %v", err)
	}
	if updateUser == nil || *updateUser != testOperatorID || createUser != nil {
		t.Fatalf("audit columns = update %v / create %v, want operator / NULL", updateUser, createUser)
	}

	// 规格改动 + 整组替换清单：revision +1，全部字段与清单一并落库。
	if err := repo.MutateBundle(ctx, collector.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		next := *current
		next.Version, next.FileName, next.SHA256 = "2.0.0", "collector-v2", strings.Repeat("cd", 32)
		next.Signature = bytes.Repeat([]byte{9}, 64)
		next.Limits = pluginhost.Limits{MaxConcurrency: 4, CallTimeoutMS: 3000}
		next.Enabled = true
		next.Items = []biz.Item{
			{Name: "ucloud", Title: "新名", Meta: pluginhost.ItemMeta{Models: []string{"vpc"}}},
			{Name: "aws_lite", Meta: pluginhost.ItemMeta{Models: []string{"host"}}},
		}
		return &biz.BundleMutation{Next: &next, ReplaceItems: true, BumpRevision: true}, nil
	}); err != nil {
		t.Fatalf("MutateBundle(spec) error = %v", err)
	}
	got = read()
	if got.Version != "2.0.0" || got.FileName != "collector-v2" || got.SHA256 != strings.Repeat("cd", 32) ||
		len(got.Signature) != 64 || got.Limits != (pluginhost.Limits{MaxConcurrency: 4, CallTimeoutMS: 3000}) ||
		!got.Enabled || got.Revision != 2 || got.RestartSeq != 0 {
		t.Fatalf("MutateBundle(spec) = %+v", got)
	}
	if len(got.Items) != 2 || got.Items[0].Name != "aws_lite" || got.Items[1].Name != "ucloud" || got.Items[1].Title != "新名" ||
		!slices.Equal(got.Items[1].Meta.Models, []string{"vpc"}) || got.Items[0].Group != pluginhost.GroupCMDB {
		t.Fatalf("MutateBundle(spec) items = %+v", got.Items)
	}
	if item, err := repo.FindItem(ctx, pluginhost.GroupCMDB, "huawei"); err != nil || item != nil {
		t.Fatalf("FindItem(removed) = %+v, %v, want nil, nil", item, err)
	}

	// 重启标记：只动 restart_seq；清除签名落 NULL。
	if err := repo.MutateBundle(ctx, collector.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		next := *current
		next.Signature = nil
		return &biz.BundleMutation{Next: &next, BumpRestart: true}, nil
	}); err != nil {
		t.Fatalf("MutateBundle(restart) error = %v", err)
	}
	if got = read(); got.Revision != 2 || got.RestartSeq != 1 || len(got.Signature) != 0 || len(got.Items) != 2 {
		t.Fatalf("MutateBundle(restart) = %+v", got)
	}

	// 事务语义：替换清单撞上别的包的插件名 → 409，且同一事务里的字段改动与计数一并回滚。
	err := repo.MutateBundle(ctx, collector.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		next := *current
		next.Version = "9.9.9"
		next.Items = []biz.Item{{Name: "qiniu", Meta: pluginhost.ItemMeta{Models: []string{"host"}}}}
		return &biz.BundleMutation{Next: &next, ReplaceItems: true, BumpRevision: true, BumpRestart: true}, nil
	})
	if !errors.Is(err, biz.ErrItemNameExists) {
		t.Fatalf("MutateBundle(item owned by other) error = %v, want ErrItemNameExists", err)
	}
	if got = read(); got.Version != "2.0.0" || got.Revision != 2 || got.RestartSeq != 1 || len(got.Items) != 2 {
		t.Fatalf("MutateBundle(conflict) leaked: %+v", got)
	}

	// 回调返回的错误原样透传并回滚；不存在的包不调回调。
	if err := repo.MutateBundle(ctx, collector.ID, func(context.Context, *biz.Bundle) (*biz.BundleMutation, error) {
		return nil, biz.ErrBundleDisabled
	}); !errors.Is(err, biz.ErrBundleDisabled) {
		t.Fatalf("MutateBundle(callback error) = %v, want passthrough", err)
	}
	called := false
	if err := repo.MutateBundle(ctx, missingBundleID, func(ctx context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		called = true
		return keep(ctx, current)
	}); !errors.Is(err, biz.ErrBundleNotFound) || called {
		t.Fatalf("MutateBundle(missing) = %v (called %v), want ErrBundleNotFound without callback", err, called)
	}

	// 另一个包不受影响。
	if untouched, err := repo.GetBundle(ctx, other.ID); err != nil || untouched.Revision != 1 || len(untouched.Items) != 1 {
		t.Fatalf("GetBundle(other) = %+v, %v", untouched, err)
	}
}

func TestIntegration_BundleInstancesAndDelete(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	ctx := context.Background()

	collector := newBundleDO("018f3e1a-0304-7000-8000-0000000000e1", "collector", "huawei")
	quiet := newBundleDO("018f3e1a-0304-7000-8000-0000000000e2", "quiet", "ucloud")
	stale := newBundleDO("018f3e1a-0304-7000-8000-0000000000e3", "stale", "qiniu")
	// off：已停用、规格升到 revision 3；宿主不加载停用的包，实例如实上报 disabled、revision 0。
	off := newBundleDO("018f3e1a-0304-7000-8000-0000000000e4", "off", "tianyi")
	off.Enabled = false
	for _, b := range []*biz.Bundle{collector, quiet, stale, off} {
		if err := repo.CreateBundle(ctx, b, nil); err != nil {
			t.Fatalf("CreateBundle(%s) error = %v", b.Name, err)
		}
	}
	for range 2 {
		if err := repo.MutateBundle(ctx, off.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
			return &biz.BundleMutation{Next: current, BumpRevision: true}, nil
		}); err != nil {
			t.Fatalf("MutateBundle(bump off) error = %v", err)
		}
	}
	seedInstance(t, d, "cmdb@a", off.ID, 0, plugin.StateDisabled, "5 seconds")
	// collector 升到 revision 2：停在 1 的实例算「规格版本落后」。
	if err := repo.MutateBundle(ctx, collector.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		return &biz.BundleMutation{Next: current, BumpRevision: true}, nil
	}); err != nil {
		t.Fatalf("MutateBundle(bump) error = %v", err)
	}
	seedInstance(t, d, "cmdb@a", collector.ID, 2, "running", "5 seconds")
	seedInstance(t, d, "cmdb@b", collector.ID, 2, pluginhost.StateFailed, "10 seconds")
	seedInstance(t, d, "cmdb@c", collector.ID, 2, "quarantined", "30 seconds")
	seedInstance(t, d, "cmdb@d", collector.ID, 1, "running", "60 seconds")
	seedInstance(t, d, "cmdb@e", collector.ID, 2, "backoff", "90 seconds")
	seedInstance(t, d, "cmdb@g", collector.ID, 1, plugin.StateDisabled, "5 seconds")   // disabled：规格版本落后不算异常
	seedInstance(t, d, "cmdb@f", collector.ID, 0, pluginhost.StateFailed, "3 minutes") // 已下线：不计入
	seedInstance(t, d, "cmdb@a", stale.ID, 1, pluginhost.StateFailed, "1 hour")        // 只有下线的实例

	// 列表汇总：一条聚合查询补齐本页；没有在线实例的包为 0 / 0。
	items, total, err := repo.ListBundles(ctx, biz.BundleFilter{}, 1, 20)
	if err != nil || total != 4 || len(items) != 4 {
		t.Fatalf("ListBundles() = %d items, total %d, err %v", len(items), total, err)
	}
	summary := make(map[string][2]int64, len(items))
	for _, b := range items {
		summary[b.Name] = [2]int64{b.InstanceTotal, b.InstanceFailed}
	}
	if summary["collector"] != [2]int64{6, 3} || summary["quiet"] != [2]int64{0, 0} || summary["stale"] != [2]int64{0, 0} ||
		summary["off"] != [2]int64{1, 0} {
		t.Fatalf("ListBundles() instance summary = %v, want collector 6/3, off 1/0, others 0/0", summary)
	}
	// 详情的汇总由用例层按实例明细算（biz.Instance.Failed），口径须与列表的 SQL 一致。
	uc := biz.NewBundleUsecase(repo, nil)
	for id, want := range map[string][2]int64{collector.ID: {6, 3}, off.ID: {1, 0}} {
		got, _, err := uc.Get(ctx, id)
		if err != nil {
			t.Fatalf("Get(%s) error = %v", id, err)
		}
		if got.InstanceTotal != want[0] || got.InstanceFailed != want[1] {
			t.Fatalf("Get(%s) summary = %d/%d, want %d/%d", got.Name, got.InstanceTotal, got.InstanceFailed, want[0], want[1])
		}
	}
	if got, err := repo.GetBundle(ctx, off.ID); err != nil || got.Revision != 3 || got.Enabled {
		t.Fatalf("GetBundle(off) = %+v, %v; want revision 3, disabled", got, err)
	}
	if rows, err := repo.ListInstances(ctx, off.ID); err != nil || len(rows) != 1 || rows[0].InSync || rows[0].Stale || rows[0].State != plugin.StateDisabled {
		t.Fatalf("ListInstances(off) = %+v, %v; want one live disabled row that is not in sync", rows, err)
	}

	// 实例明细：全部行按 instance_id 升序；stale 按数据库时钟、in_sync 按当前 revision。
	instances, err := repo.ListInstances(ctx, collector.ID)
	if err != nil || len(instances) != 7 {
		t.Fatalf("ListInstances() = %d rows, err %v, want 7", len(instances), err)
	}
	type flags struct{ stale, inSync bool }
	want := map[string]flags{
		"cmdb@a": {false, true}, "cmdb@b": {false, true}, "cmdb@c": {false, true},
		"cmdb@d": {false, false}, "cmdb@e": {false, true}, "cmdb@f": {true, false}, "cmdb@g": {false, false},
	}
	for i, inst := range instances {
		if i > 0 && instances[i-1].InstanceID >= inst.InstanceID {
			t.Fatalf("ListInstances() not ordered by instance_id: %s before %s", instances[i-1].InstanceID, inst.InstanceID)
		}
		if got := (flags{inst.Stale, inst.InSync}); got != want[inst.InstanceID] {
			t.Errorf("ListInstances() %s flags = %+v, want %+v", inst.InstanceID, got, want[inst.InstanceID])
		}
	}
	a := instances[0]
	if a.Revision != 2 || a.Version != "1.0.0" || a.State != "running" || a.Isolation != "watchdog" || a.PID != 4242 ||
		a.Starts != 3 || a.MemoryBytes != 1048576 || a.LastError != "err of cmdb@a" || time.Since(a.ReportTime) > time.Minute {
		t.Fatalf("ListInstances() first row = %+v", a)
	}
	if rows, err := repo.ListInstances(ctx, quiet.ID); err != nil || len(rows) != 0 {
		t.Fatalf("ListInstances(no rows) = %d rows, err %v", len(rows), err)
	}

	// 删除：守卫拒绝时什么都不删；放行后插件与实例状态级联清掉；重复删 404。
	if err := repo.DeleteBundle(ctx, collector.ID, func(_ context.Context, current *biz.Bundle) (*biz.AuditEntry, error) {
		if current.ID != collector.ID || len(current.Items) != 1 || current.Items[0].Name != "huawei" {
			t.Errorf("guard got current = %+v", current)
		}
		return nil, biz.ErrBundleInUse
	}); !errors.Is(err, biz.ErrBundleInUse) {
		t.Fatalf("DeleteBundle(guarded) error = %v, want passthrough", err)
	}
	if _, err := repo.GetBundle(ctx, collector.ID); err != nil {
		t.Fatalf("GetBundle(after rejected delete) error = %v", err)
	}
	if err := repo.DeleteBundle(ctx, collector.ID, allow); err != nil {
		t.Fatalf("DeleteBundle() error = %v", err)
	}
	if _, err := repo.GetBundle(ctx, collector.ID); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("GetBundle(deleted) error = %v, want ErrBundleNotFound", err)
	}
	var itemsLeft, instancesLeft int
	if err := d.Pool.QueryRow(ctx,
		"SELECT (SELECT count(*) FROM plugin_item WHERE bundle_id = $1), (SELECT count(*) FROM plugin_instance WHERE bundle_id = $1)",
		collector.ID).Scan(&itemsLeft, &instancesLeft); err != nil {
		t.Fatalf("count cascade leftovers: %v", err)
	}
	if itemsLeft != 0 || instancesLeft != 0 {
		t.Fatalf("delete cascade left %d items / %d instances", itemsLeft, instancesLeft)
	}
	if err := repo.DeleteBundle(ctx, collector.ID, allow); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("DeleteBundle(twice) error = %v, want ErrBundleNotFound", err)
	}
	// 删掉的插件名可被别的包重新登记；其余包的实例状态不受影响。
	reuse := newBundleDO("018f3e1a-0304-7000-8000-0000000000e9", "reuse", "huawei")
	if err := repo.CreateBundle(ctx, reuse, nil); err != nil {
		t.Fatalf("CreateBundle(reuse item name) error = %v", err)
	}
	if rows, err := repo.ListInstances(ctx, stale.ID); err != nil || len(rows) != 1 || !rows[0].Stale {
		t.Fatalf("ListInstances(other bundle) = %+v, %v", rows, err)
	}
}

func TestIntegration_BundleListItems(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	ctx := context.Background()

	if items, err := repo.ListItems(ctx, pluginhost.GroupCMDB); err != nil || len(items) != 0 {
		t.Fatalf("ListItems(empty registry) = %+v, %v", items, err)
	}

	on := newBundleDO("018f3e1a-0304-7000-8000-0000000000f1", "zeta", "ucloud", "huawei")
	off := newBundleDO("018f3e1a-0304-7000-8000-0000000000f2", "alpha", "qiniu")
	off.Enabled = false
	sms := newBundleDO("018f3e1a-0304-7000-8000-0000000000f3", "sms", "sms_acme")
	sms.Group = pluginhost.GroupNotify
	sms.Items[0].Meta = pluginhost.ItemMeta{}
	for _, b := range []*biz.Bundle{on, off, sms} {
		if err := repo.CreateBundle(ctx, b, nil); err != nil {
			t.Fatalf("CreateBundle(%s) error = %v", b.Name, err)
		}
	}

	// 只列该分组，按插件名升序（与所属包、创建顺序无关）；带所属包的启用状态。
	items, err := repo.ListItems(ctx, pluginhost.GroupCMDB)
	if err != nil || len(items) != 3 {
		t.Fatalf("ListItems(cmdb) = %d items, %v; want 3", len(items), err)
	}
	type row struct {
		name, bundle, title string
		enabled             bool
	}
	want := []row{{"huawei", on.ID, "插件 huawei", true}, {"qiniu", off.ID, "插件 qiniu", false}, {"ucloud", on.ID, "插件 ucloud", true}}
	for i, item := range items {
		got := row{item.Name, item.BundleID, item.Title, item.BundleEnabled}
		if got != want[i] || item.Group != pluginhost.GroupCMDB || !slices.Equal(item.Meta.Models, []string{"host", "disk"}) {
			t.Errorf("ListItems(cmdb)[%d] = %+v, want %+v", i, item, want[i])
		}
	}

	// 启停如实反映；别的分组各看各的；没有插件的分组为空。
	if err := repo.MutateBundle(ctx, on.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		next := *current
		next.Enabled = false
		return &biz.BundleMutation{Next: &next}, nil
	}); err != nil {
		t.Fatalf("MutateBundle(disable) error = %v", err)
	}
	if items, err = repo.ListItems(ctx, pluginhost.GroupCMDB); err != nil || len(items) != 3 || items[0].BundleEnabled || items[1].BundleEnabled || items[2].BundleEnabled {
		t.Fatalf("ListItems(cmdb) after disable = %+v, %v", items, err)
	}
	if items, err = repo.ListItems(ctx, pluginhost.GroupNotify); err != nil || len(items) != 1 || items[0].Name != "sms_acme" ||
		items[0].BundleID != sms.ID || !items[0].BundleEnabled || len(items[0].Meta.Models) != 0 {
		t.Fatalf("ListItems(notify) = %+v, %v", items, err)
	}
	if items, err = repo.ListItems(ctx, "monitor"); err != nil || len(items) != 0 {
		t.Fatalf("ListItems(unknown group) = %+v, %v", items, err)
	}
}
