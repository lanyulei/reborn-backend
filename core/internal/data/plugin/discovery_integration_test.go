//go:build integration

package data

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/go-kratos/kratos/v3/errors"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
)

// discoveryRow 一行宿主上报的发现结果（测试种子）。
type discoveryRow struct {
	instance, file, group, sha string
	manifest                   string // 空 = NULL
	manifestError              string
	signature                  []byte // nil = NULL
	signatureOK                bool
	age                        string // 距今多久上报的（PG interval 字面量）
}

// seedDiscovery 直接写一行发现结果；缺省值：cmdb 分组、10 秒前上报。
func seedDiscovery(t *testing.T, d *basedata.Data, row discoveryRow) {
	t.Helper()
	if row.group == "" {
		row.group = pluginhost.GroupCMDB
	}
	if row.age == "" {
		row.age = "10 seconds"
	}
	var manifest any
	if row.manifest != "" {
		manifest = row.manifest
	}
	if _, err := d.Pool.Exec(context.Background(),
		`INSERT INTO plugin_discovery (instance_id, file_name, group_code, sha256, size_bytes, manifest, manifest_error, signature, signature_ok, report_time)
		 VALUES ($1, $2, $3, $4, 4096, $5::jsonb, $6, $7, $8, now() - $9::interval)`,
		row.instance, row.file, row.group, row.sha, manifest, row.manifestError, row.signature, row.signatureOK, row.age); err != nil {
		t.Fatalf("seed discovery %s@%s: %v", row.file, row.instance, err)
	}
}

// seedHost 直接写一行宿主心跳。
func seedHost(t *testing.T, d *basedata.Data, instanceID, group, isolation string, signatureRequired, conflict bool, age string) {
	t.Helper()
	if _, err := d.Pool.Exec(context.Background(),
		`INSERT INTO plugin_host (instance_id, group_code, boot_id, isolation, signature_required, conflict, start_time, report_time)
		 VALUES ($1, $2, 'boot', $3, $4, $5, now() - interval '1 day', now() - $6::interval)`,
		instanceID, group, isolation, signatureRequired, conflict, age); err != nil {
		t.Fatalf("seed host %s: %v", instanceID, err)
	}
}

// cmdbManifest 返回 cmdb 分组清单的 JSON（每个插件声明 host 一个资源类型）。
func cmdbManifest(bundle, version string, plugins ...string) string {
	parts := make([]string, 0, len(plugins))
	for _, name := range plugins {
		parts = append(parts, `{"name":"`+name+`","title":"采集器 `+name+`","models":["host"]}`)
	}
	return `{"bundle":"` + bundle + `","group":"cmdb","version":"` + version + `","plugins":[` + strings.Join(parts, ",") + `]}`
}

// auditRow 是直接从 audit_event 读出的一行插件操作记录（按写入顺序）。
type auditRow struct {
	bundleID, group, name, action, detail string
	operator                              *string
}

// readAudits 读出全部操作记录（UUIDv7 主键按写入顺序递增）。
func readAudits(t *testing.T, d *basedata.Data) []auditRow {
	t.Helper()
	rows, err := d.Pool.Query(context.Background(),
		"SELECT object_id, scope, object_name, action, detail::text, operator_id::text FROM audit_event WHERE module = 'plugin' AND object_type = 'bundle' ORDER BY create_time, id")
	if err != nil {
		t.Fatalf("read audits: %v", err)
	}
	defer rows.Close()
	var out []auditRow
	for rows.Next() {
		var a auditRow
		if err := rows.Scan(&a.bundleID, &a.group, &a.name, &a.action, &a.detail, &a.operator); err != nil {
			t.Fatalf("scan audit: %v", err)
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read audits: %v", err)
	}
	return out
}

// usageStub 是 cmdb 分组的引用检查器桩。
type usageStub struct{ used []string }

func (usageStub) Group() string        { return pluginhost.GroupCMDB }
func (usageStub) Reserved(string) bool { return false }
func (u usageStub) InUse(_ context.Context, names []string) ([]string, error) {
	var out []string
	for _, name := range names {
		if slices.Contains(u.used, name) {
			out = append(out, name)
		}
	}
	return out, nil
}

func TestIntegration_DiscoveryAggregation(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	ctx := context.Background()

	shaA, shaB := digestOf("collector-a"), digestOf("collector-b")
	sig, otherSig := bytes.Repeat([]byte{1}, 64), bytes.Repeat([]byte{2}, 64)
	manifest := cmdbManifest("collector", "1.0.0", "huawei", "ucloud")
	// 与 manifest JSON 等价、键序与空白不同：jsonb 归一化后算同一份。
	reordered := `{ "plugins": [ {"models":["host"], "title":"采集器 huawei", "name":"huawei"}, {"name":"ucloud","title":"采集器 ucloud","models":["host"]} ],
	               "version":"1.0.0", "group":"cmdb", "bundle":"collector" }`

	for _, row := range []discoveryRow{
		// 同一文件同一摘要、两个在线实例：清单等价、签名相同且都验过。
		{instance: "cmdb@a", file: "collector", sha: shaA, manifest: manifest, signature: sig, signatureOK: true},
		{instance: "cmdb@b", file: "collector", sha: shaA, manifest: reordered, signature: sig, signatureOK: true},
		// 已下线实例的行（清单还不一样）：不参与聚合。
		{instance: "cmdb@old", file: "collector", sha: shaA, manifest: cmdbManifest("collector", "0.9.0", "huawei"), age: "3 minutes"},
		// 同名文件、另一份内容：单独一条。
		{instance: "cmdb@c", file: "collector", sha: shaB, manifest: cmdbManifest("collector", "2.0.0", "huawei")},
		// 各实例清单不一致。
		{instance: "cmdb@a", file: "differs", sha: digestOf("differs"), manifest: cmdbManifest("differs", "1", "x")},
		{instance: "cmdb@b", file: "differs", sha: digestOf("differs"), manifest: cmdbManifest("differs", "2", "x")},
		// 一个实例有清单、另一个读不到（带错误）。
		{instance: "cmdb@a", file: "partial", sha: digestOf("partial"), manifest: cmdbManifest("partial", "1", "y")},
		{instance: "cmdb@b", file: "partial", sha: digestOf("partial"), manifestError: "manifest file not found"},
		// 签名：内容不同 / 只有一个实例有 / 有一个没验过。
		{instance: "cmdb@a", file: "sig-differs", sha: digestOf("sig-differs"), manifest: cmdbManifest("sig_differs", "1", "s1"), signature: sig, signatureOK: true},
		{instance: "cmdb@b", file: "sig-differs", sha: digestOf("sig-differs"), manifest: cmdbManifest("sig_differs", "1", "s1"), signature: otherSig, signatureOK: true},
		{instance: "cmdb@a", file: "sig-half", sha: digestOf("sig-half"), manifest: cmdbManifest("sig_half", "1", "s2"), signature: sig, signatureOK: true},
		{instance: "cmdb@b", file: "sig-half", sha: digestOf("sig-half"), manifest: cmdbManifest("sig_half", "1", "s2")},
		{instance: "cmdb@a", file: "sig-unverified", sha: digestOf("sig-unverified"), manifest: cmdbManifest("sig_unverified", "1", "s3"), signature: sig, signatureOK: true},
		{instance: "cmdb@b", file: "sig-unverified", sha: digestOf("sig-unverified"), manifest: cmdbManifest("sig_unverified", "1", "s3"), signature: sig},
		// 没有清单也没有错误。
		{instance: "cmdb@a", file: "bare", sha: digestOf("bare")},
		// 只有已下线实例上报过：整条不出现。
		{instance: "cmdb@old", file: "ghost", sha: digestOf("ghost"), manifest: cmdbManifest("ghost", "1", "g"), age: "1 hour"},
		// 另一个分组；清单的分组与发现它的分组不符。
		{instance: "notify@a", file: "sms", group: pluginhost.GroupNotify, sha: digestOf("sms"), manifest: `{"bundle":"sms","group":"notify","version":"1","plugins":[{"name":"sms_acme"}]}`},
		{instance: "notify@a", file: "stray", group: pluginhost.GroupNotify, sha: digestOf("stray"), manifest: cmdbManifest("stray", "1", "z")},
	} {
		seedDiscovery(t, d, row)
	}
	seedHost(t, d, "cmdb@a", pluginhost.GroupCMDB, "cgroup", true, false, "5 seconds")
	seedHost(t, d, "cmdb@b", pluginhost.GroupCMDB, "watchdog", false, true, "119 seconds")
	seedHost(t, d, "cmdb@c", pluginhost.GroupCMDB, "cgroup", false, false, "30 seconds")
	seedHost(t, d, "cmdb@old", pluginhost.GroupCMDB, "cgroup", false, false, "3 minutes")
	seedHost(t, d, "notify@a", pluginhost.GroupNotify, "watchdog", false, false, "1 second")

	// 仓储：按分组、文件名、摘要升序；已下线的行不算。
	records, err := repo.ListDiscoveries(ctx, "")
	if err != nil {
		t.Fatalf("ListDiscoveries() error = %v", err)
	}
	keys := make([]string, 0, len(records))
	byKey := make(map[string]*biz.DiscoveryRecord, len(records))
	for _, rec := range records {
		key := rec.Group + "/" + rec.FileName
		if rec.FileName == "collector" {
			key += "/" + rec.SHA256[:4]
		}
		keys = append(keys, key)
		byKey[key] = rec
	}
	collectorKeys := []string{"cmdb/collector/" + shaA[:4], "cmdb/collector/" + shaB[:4]}
	slices.Sort(collectorKeys)
	wantKeys := []string{
		"cmdb/bare", collectorKeys[0], collectorKeys[1], "cmdb/differs", "cmdb/partial",
		"cmdb/sig-differs", "cmdb/sig-half", "cmdb/sig-unverified", "notify/sms", "notify/stray",
	}
	if !slices.Equal(keys, wantKeys) {
		t.Fatalf("ListDiscoveries() keys = %v, want %v", keys, wantKeys)
	}

	main := byKey["cmdb/collector/"+shaA[:4]]
	if main.SHA256 != shaA || main.SizeBytes != 4096 || !slices.Equal(main.InstanceIDs, []string{"cmdb@a", "cmdb@b"}) ||
		main.ManifestDiffers || main.ManifestError != "" || !main.Signed || !main.SignatureVerified || !bytes.Equal(main.Signature, sig) {
		t.Fatalf("aggregate of collector/A = %+v", main)
	}
	if m, err := pluginhost.DecodeManifest(main.Manifest); err != nil || m.Bundle != "collector" || m.Version != "1.0.0" || len(m.Plugins) != 2 {
		t.Fatalf("manifest of collector/A = %s, decode %+v, %v", main.Manifest, m, err)
	}
	if other := byKey["cmdb/collector/"+shaB[:4]]; other.SHA256 != shaB || !slices.Equal(other.InstanceIDs, []string{"cmdb@c"}) ||
		other.Signed || other.SignatureVerified || len(other.Manifest) == 0 {
		t.Fatalf("aggregate of collector/B = %+v", other)
	}
	if rec := byKey["cmdb/differs"]; !rec.ManifestDiffers || rec.Manifest != nil || rec.ManifestError != "" {
		t.Fatalf("aggregate of differs = %+v", rec)
	}
	if rec := byKey["cmdb/partial"]; rec.ManifestError != "manifest file not found" || rec.Manifest != nil || !rec.ManifestDiffers {
		t.Fatalf("aggregate of partial = %+v", rec)
	}
	if rec := byKey["cmdb/bare"]; rec.Manifest != nil || rec.ManifestDiffers || rec.ManifestError != "" || rec.Signed || rec.SignatureVerified {
		t.Fatalf("aggregate of bare = %+v", rec)
	}
	for file, want := range map[string][2]bool{ // signed, verified
		"sig-differs":    {false, true},
		"sig-half":       {false, false},
		"sig-unverified": {true, false},
	} {
		rec := byKey["cmdb/"+file]
		if rec.Signed != want[0] || rec.SignatureVerified != want[1] || (rec.Signed != (rec.Signature != nil)) {
			t.Errorf("signature flags of %s = signed %v verified %v (%d bytes), want %v", file, rec.Signed, rec.SignatureVerified, len(rec.Signature), want)
		}
	}

	// 分组过滤、精确查找、在线实例数。
	if got, err := repo.ListDiscoveries(ctx, pluginhost.GroupNotify); err != nil || len(got) != 2 || got[0].FileName != "sms" {
		t.Fatalf("ListDiscoveries(notify) = %+v, %v", got, err)
	}
	if rec, err := repo.GetDiscovery(ctx, pluginhost.GroupCMDB, "collector", shaA); err != nil || rec == nil || len(rec.InstanceIDs) != 2 || !rec.Signed {
		t.Fatalf("GetDiscovery(collector/A) = %+v, %v", rec, err)
	}
	for name, args := range map[string][3]string{
		"stale only":   {pluginhost.GroupCMDB, "ghost", digestOf("ghost")},
		"other digest": {pluginhost.GroupCMDB, "collector", digestOf("nope")},
		"other group":  {pluginhost.GroupNotify, "collector", shaA},
	} {
		if rec, err := repo.GetDiscovery(ctx, args[0], args[1], args[2]); err != nil || rec != nil {
			t.Fatalf("GetDiscovery(%s) = %+v, %v, want nil, nil", name, rec, err)
		}
	}
	totals, err := repo.LiveHostTotals(ctx)
	if err != nil || len(totals) != 2 || totals[pluginhost.GroupCMDB] != 3 || totals[pluginhost.GroupNotify] != 1 {
		t.Fatalf("LiveHostTotals() = %v, %v", totals, err)
	}

	// 用例层端到端：登记表里放一个登记了 A 的 collector，再看各条的状态与问题。
	registered := newBundleDO("018f3e1a-0304-7000-8000-0000000000a1", "collector", "huawei")
	registered.SHA256 = shaA
	if err := repo.CreateBundle(ctx, registered, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := repo.FindBundles(ctx, []string{shaA}, nil); err != nil || len(got) != 1 || got[0].ID != registered.ID {
		t.Fatalf("FindBundles(sha) = %+v, %v", got, err)
	}
	if got, err := repo.FindBundles(ctx, nil, []string{"collector", "absent"}); err != nil || len(got) != 1 || got[0].SHA256 != shaA {
		t.Fatalf("FindBundles(name) = %+v, %v", got, err)
	}
	if got, err := repo.FindBundles(ctx, nil, nil); err != nil || got != nil {
		t.Fatalf("FindBundles(nothing) = %+v, %v", got, err)
	}
	uc := biz.NewBundleUsecase(repo, nil)
	list, err := uc.ListDiscoveries(ctx, pluginhost.GroupCMDB)
	if err != nil || len(list) != 8 {
		t.Fatalf("usecase ListDiscoveries(cmdb) = %d items, %v", len(list), err)
	}
	for _, item := range list {
		if item.HostTotal != 3 {
			t.Errorf("%s: host_total = %d, want 3", item.FileName, item.HostTotal)
		}
		var (
			wantStatus  biz.DiscoveryStatus
			wantProblem string
		)
		switch {
		case item.FileName == "collector" && item.SHA256 == shaA:
			wantStatus = biz.DiscoveryRegistered
		case item.FileName == "collector":
			wantStatus = biz.DiscoveryUpgrade
		case item.FileName == "differs":
			wantStatus, wantProblem = biz.DiscoveryInvalid, "manifest differs between instances"
		case item.FileName == "partial":
			wantStatus, wantProblem = biz.DiscoveryInvalid, "manifest file not found"
		case item.FileName == "bare":
			wantStatus, wantProblem = biz.DiscoveryInvalid, "manifest is missing"
		default:
			wantStatus = biz.DiscoveryNew
		}
		if item.Status != wantStatus || item.Problem != wantProblem {
			t.Errorf("%s: status = %s problem = %q, want %s / %q", item.FileName, item.Status, item.Problem, wantStatus, wantProblem)
		}
		if linked := item.Status == biz.DiscoveryRegistered || item.Status == biz.DiscoveryUpgrade; linked !=
			(item.BundleID == registered.ID && item.CurrentVersion == "1.0.0" && item.CurrentSHA256 == shaA) {
			t.Errorf("%s: bundle link = %q / %q / %q", item.FileName, item.BundleID, item.CurrentVersion, item.CurrentSHA256)
		}
	}
	notify, err := uc.ListDiscoveries(ctx, pluginhost.GroupNotify)
	if err != nil || len(notify) != 2 || notify[0].Status != biz.DiscoveryNew || notify[0].HostTotal != 1 ||
		notify[1].Status != biz.DiscoveryInvalid || notify[1].Problem != "manifest is for group cmdb" {
		t.Fatalf("usecase ListDiscoveries(notify) = %+v / %+v, %v", notify[0], notify[1], err)
	}
}

func TestIntegration_RegisterDiscovery(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	uc := biz.NewBundleUsecase(repo, []biz.UsageChecker{usageStub{used: []string{"huawei"}}})
	ctx := operator.WithID(context.Background(), testOperatorID)

	sig, sig2 := bytes.Repeat([]byte{4}, 64), bytes.Repeat([]byte{5}, 64)
	sha1, sha2, sha2u, sha3 := digestOf("v1"), digestOf("v2"), digestOf("v2-unsigned"), digestOf("v3")
	for _, row := range []discoveryRow{
		{instance: "cmdb@a", file: "collector-v1", sha: sha1, manifest: cmdbManifest("collector", "1.0.0", "huawei", "ucloud"), signature: sig, signatureOK: true},
		{instance: "cmdb@b", file: "collector-v1", sha: sha1, manifest: cmdbManifest("collector", "1.0.0", "huawei", "ucloud"), signature: sig, signatureOK: true},
		{instance: "cmdb@a", file: "collector-v2", sha: sha2, manifest: cmdbManifest("collector", "2.0.0", "huawei", "qiniu"), signature: sig2, signatureOK: true},
		{instance: "cmdb@a", file: "collector-v2-unsigned", sha: sha2u, manifest: cmdbManifest("collector", "2.0.0", "huawei", "qiniu")},
		{instance: "cmdb@a", file: "collector-v3", sha: sha3, manifest: cmdbManifest("collector", "3.0.0", "qiniu"), signature: sig2, signatureOK: true},
		{instance: "cmdb@a", file: "broken", sha: digestOf("broken"), manifestError: "manifest file is not valid JSON"},
		{instance: "cmdb@a", file: "gone", sha: digestOf("gone"), manifest: cmdbManifest("gone", "1", "g"), age: "5 minutes"},
		// 清单自称 notify 分组、且与下面的 notify 包同名：分别用来验「分组不符」与「同名包在别的分组」。
		{instance: "cmdb@a", file: "shared", sha: digestOf("shared-cmdb"), manifest: cmdbManifest("shared", "1", "shared_ecs")},
		// 另一个包名、同一份内容（摘要与 v1 相同）。
		{instance: "cmdb@a", file: "copy", sha: sha1, manifest: cmdbManifest("copycat", "1", "copy_ecs")},
	} {
		seedDiscovery(t, d, row)
	}
	shared := newBundleDO("018f3e1a-0304-7000-8000-0000000000b1", "shared")
	shared.Group, shared.Items = pluginhost.GroupNotify, []biz.Item{{Name: "sms_acme"}}
	if err := repo.CreateBundle(ctx, shared, nil); err != nil {
		t.Fatal(err)
	}
	reg := func(file, sha string) biz.DiscoveryRegistration {
		return biz.DiscoveryRegistration{Group: pluginhost.GroupCMDB, FileName: file, SHA256: sha, Enabled: true}
	}

	// 找不到（含只有已下线实例上报过的）/ 不可登记 / 同名包在别的分组：什么都不写。
	if _, _, err := uc.RegisterDiscovery(ctx, reg("gone", digestOf("gone"))); !errors.Is(err, biz.ErrDiscoveryNotFound) {
		t.Fatalf("RegisterDiscovery(stale) error = %v, want ErrDiscoveryNotFound", err)
	}
	if _, _, err := uc.RegisterDiscovery(ctx, reg("collector-v1", sha2)); !errors.Is(err, biz.ErrDiscoveryNotFound) {
		t.Fatalf("RegisterDiscovery(wrong digest) error = %v, want ErrDiscoveryNotFound", err)
	}
	if _, _, err := uc.RegisterDiscovery(ctx, reg("broken", digestOf("broken"))); !errors.Is(err, biz.ErrBundleInvalid) || !strings.Contains(err.Error(), "not valid JSON") {
		t.Fatalf("RegisterDiscovery(broken) error = %v, want ErrBundleInvalid with the problem", err)
	}
	if _, _, err := uc.RegisterDiscovery(ctx, reg("shared", digestOf("shared-cmdb"))); !errors.Is(err, biz.ErrBundleNameExists) {
		t.Fatalf("RegisterDiscovery(name in other group) error = %v, want ErrBundleNameExists", err)
	}
	if audits := readAudits(t, d); len(audits) != 0 {
		t.Fatalf("refused registrations wrote audits: %+v", audits)
	}

	// 新建：登记信息取自清单，签名取自发现结果；摘要大写也认。
	in := reg("collector-v1", strings.ToUpper(sha1))
	in.Limits, in.Remark = pluginhost.Limits{MemoryMB: 128}, "首次登记"
	created, isNew, err := uc.RegisterDiscovery(ctx, in)
	if err != nil || !isNew {
		t.Fatalf("RegisterDiscovery(create) = created %v, %v", isNew, err)
	}
	if created.Name != "collector" || created.Group != pluginhost.GroupCMDB || created.Version != "1.0.0" || created.FileName != "collector-v1" ||
		created.SHA256 != sha1 || !bytes.Equal(created.Signature, sig) || created.Revision != 1 || !created.Enabled ||
		created.Limits.MemoryMB != 128 || created.Remark != "首次登记" || len(created.Items) != 2 ||
		created.Items[0].Name != "huawei" || created.Items[0].Title != "采集器 huawei" || !slices.Equal(created.Items[0].Meta.Models, []string{"host"}) {
		t.Fatalf("RegisterDiscovery(create) bundle = %+v", created)
	}

	// 同一份内容换个包名再登记：摘要唯一 409，整体回滚（不留半个包）。
	if _, _, err := uc.RegisterDiscovery(ctx, reg("copy", sha1)); !errors.Is(err, biz.ErrBundleDigestExists) {
		t.Fatalf("RegisterDiscovery(same digest, other name) error = %v, want ErrBundleDigestExists", err)
	}
	if item, err := repo.FindItem(ctx, pluginhost.GroupCMDB, "copy_ecs"); err != nil || item != nil {
		t.Fatalf("FindItem(rolled back) = %+v, %v", item, err)
	}

	// 再登记同一份：no-op，连 update_time 都不动。
	same, isNew, err := uc.RegisterDiscovery(ctx, reg("collector-v1", sha1))
	if err != nil || isNew || same.Revision != 1 || !same.UpdateTime.Equal(created.UpdateTime) {
		t.Fatalf("RegisterDiscovery(no-op) = %+v, created %v, %v", same, isNew, err)
	}

	// 已登记的包带签名：没有签名的升级文件不接受（不能悄悄把签名清掉）。
	if _, _, err := uc.RegisterDiscovery(ctx, reg("collector-v2-unsigned", sha2u)); !errors.Is(err, biz.ErrBundleInvalid) || !strings.Contains(err.Error(), "no signature") {
		t.Fatalf("RegisterDiscovery(unsigned upgrade of a signed bundle) error = %v, want ErrBundleInvalid", err)
	}
	// 升级到 v2（去掉未被引用的 ucloud、加上 qiniu）：revision +1、签名换新、限额与备注不动。
	upgraded, isNew, err := uc.RegisterDiscovery(ctx, reg("collector-v2", sha2))
	if err != nil || isNew {
		t.Fatalf("RegisterDiscovery(upgrade) = created %v, %v", isNew, err)
	}
	if upgraded.ID != created.ID || upgraded.Version != "2.0.0" || upgraded.FileName != "collector-v2" || upgraded.SHA256 != sha2 ||
		!bytes.Equal(upgraded.Signature, sig2) || upgraded.Revision != 2 || upgraded.Limits.MemoryMB != 128 || upgraded.Remark != "首次登记" ||
		len(upgraded.Items) != 2 || upgraded.Items[0].Name != "huawei" || upgraded.Items[1].Name != "qiniu" {
		t.Fatalf("RegisterDiscovery(upgrade) bundle = %+v", upgraded)
	}
	// 升级到 v3 会移除仍被引用的 huawei：409，登记表与操作记录都不变。
	if _, _, err := uc.RegisterDiscovery(ctx, reg("collector-v3", sha3)); !errors.Is(err, biz.ErrBundleInUse) || !strings.Contains(err.Error(), "huawei") {
		t.Fatalf("RegisterDiscovery(removes in-use plugin) error = %v, want ErrBundleInUse", err)
	}
	if after, err := repo.GetBundle(ctx, created.ID); err != nil || after.Version != "2.0.0" || after.Revision != 2 || len(after.Items) != 2 {
		t.Fatalf("bundle after refused upgrade = %+v, %v", after, err)
	}

	// 操作记录：恰好 create + upgrade 两条，带操作者与摘要。
	audits := readAudits(t, d)
	if len(audits) != 2 {
		t.Fatalf("audits = %+v, want create + upgrade", audits)
	}
	for i, want := range []struct{ action, detail string }{
		{biz.AuditCreate, `{"sha256": "` + sha1 + `", "plugins": ["huawei", "ucloud"], "version": "1.0.0", "file_name": "collector-v1"}`},
		{biz.AuditUpgrade, `{"sha256": "` + sha2 + `", "plugins": ["huawei", "qiniu"], "version": "2.0.0", "file_name": "collector-v2", ` +
			`"from_sha256": "` + sha1 + `", "from_version": "1.0.0", "from_file_name": "collector-v1"}`},
	} {
		a := audits[i]
		if a.action != want.action || a.bundleID != created.ID || a.group != pluginhost.GroupCMDB || a.name != "collector" ||
			a.operator == nil || *a.operator != testOperatorID {
			t.Fatalf("audit[%d] = %+v", i, a)
		}
		var equal bool
		if err := d.Pool.QueryRow(ctx, "SELECT $1::jsonb = $2::jsonb", a.detail, want.detail).Scan(&equal); err != nil || !equal {
			t.Fatalf("audit[%d] detail = %s, want %s (err %v)", i, a.detail, want.detail, err)
		}
	}
}

func TestIntegration_AuditAtomicity(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	ctx := operator.WithID(context.Background(), testOperatorID)
	entry := func(action string) *biz.AuditEntry { return &biz.AuditEntry{Action: action} }

	collector := newBundleDO("018f3e1a-0304-7000-8000-0000000000f1", "collector", "huawei")
	other := newBundleDO("018f3e1a-0304-7000-8000-0000000000f2", "other", "qiniu")
	if err := repo.CreateBundle(ctx, collector, &biz.AuditEntry{Action: biz.AuditCreate, Detail: biz.AuditDetail{Version: "1.0.0", Plugins: []string{"huawei"}}}); err != nil {
		t.Fatal(err)
	}
	// 内部任务（无操作者）：operator 落 NULL。
	if err := repo.CreateBundle(context.Background(), other, entry(biz.AuditCreate)); err != nil {
		t.Fatal(err)
	}
	audits := readAudits(t, d)
	if len(audits) != 2 || audits[0].detail != `{"plugins": ["huawei"], "version": "1.0.0"}` || audits[0].operator == nil ||
		audits[1].detail != `{}` || audits[1].operator != nil || audits[1].name != "other" {
		t.Fatalf("audits after creates = %+v", audits)
	}
	count := func() int { t.Helper(); return len(readAudits(t, d)) }

	// 摘要唯一：新建与更新都映射为 ErrBundleDigestExists，且不留操作记录、不留半个改动。
	dup := newBundleDO("018f3e1a-0304-7000-8000-0000000000f3", "dup", "ucloud")
	dup.SHA256 = collector.SHA256
	if err := repo.CreateBundle(ctx, dup, entry(biz.AuditCreate)); !errors.Is(err, biz.ErrBundleDigestExists) {
		t.Fatalf("CreateBundle(dup digest) error = %v, want ErrBundleDigestExists", err)
	}
	if err := repo.MutateBundle(ctx, other.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		next := *current
		next.SHA256, next.Version = collector.SHA256, "9.9.9"
		return &biz.BundleMutation{Next: &next, BumpRevision: true, Audit: entry(biz.AuditUpgrade)}, nil
	}); !errors.Is(err, biz.ErrBundleDigestExists) {
		t.Fatalf("MutateBundle(dup digest) error = %v, want ErrBundleDigestExists", err)
	}
	// 落库到一半失败（插件名被别的包占用）：包的改动、已清掉的插件、操作记录一起回滚。
	if err := repo.MutateBundle(ctx, other.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		next := *current
		next.Version = "8.8.8"
		next.Items = []biz.Item{{Name: "huawei", Meta: pluginhost.ItemMeta{Models: []string{"host"}}}}
		return &biz.BundleMutation{Next: &next, ReplaceItems: true, BumpRevision: true, Audit: entry(biz.AuditUpdate)}, nil
	}); !errors.Is(err, biz.ErrItemNameExists) {
		t.Fatalf("MutateBundle(item taken) error = %v, want ErrItemNameExists", err)
	}
	// 用例层拒绝：原样透传，不写。
	if err := repo.MutateBundle(ctx, other.ID, func(context.Context, *biz.Bundle) (*biz.BundleMutation, error) {
		return nil, biz.ErrBundleDisabled
	}); !errors.Is(err, biz.ErrBundleDisabled) {
		t.Fatalf("MutateBundle(refused) error = %v", err)
	}
	if err := repo.DeleteBundle(ctx, other.ID, func(context.Context, *biz.Bundle) (*biz.AuditEntry, error) {
		return entry(biz.AuditDelete), biz.ErrBundleInUse
	}); !errors.Is(err, biz.ErrBundleInUse) {
		t.Fatalf("DeleteBundle(refused) error = %v", err)
	}
	if got, err := repo.GetBundle(ctx, other.ID); err != nil || got.Version != "1.0.0" || got.Revision != 1 || got.SHA256 != other.SHA256 ||
		len(got.Items) != 1 || got.Items[0].Name != "qiniu" {
		t.Fatalf("bundle after failed mutations = %+v, %v", got, err)
	}
	if n := count(); n != 2 {
		t.Fatalf("failed mutations left %d audit rows, want 2", n)
	}

	// 改动没带操作记录（没有值得记的变化）：落库但不写记录；Skip：什么都不写。
	before, err := repo.GetBundle(ctx, other.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE plugin_bundle SET update_time = now() - interval '1 hour' WHERE id = $1", other.ID); err != nil {
		t.Fatal(err)
	}
	if err := repo.MutateBundle(ctx, other.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		next := *current
		next.Remark = "不该落库"
		return &biz.BundleMutation{Next: &next, BumpRevision: true, Audit: entry(biz.AuditUpdate), Skip: true}, nil
	}); err != nil {
		t.Fatalf("MutateBundle(skip) error = %v", err)
	}
	skipped, err := repo.GetBundle(ctx, other.ID)
	if err != nil || skipped.Remark != before.Remark || skipped.Revision != 1 || !skipped.UpdateTime.Before(before.UpdateTime) {
		t.Fatalf("bundle after skipped mutation = %+v, %v", skipped, err)
	}
	if err := repo.MutateBundle(ctx, other.ID, keep); err != nil {
		t.Fatalf("MutateBundle(keep) error = %v", err)
	}
	if kept, err := repo.GetBundle(ctx, other.ID); err != nil || !kept.UpdateTime.After(skipped.UpdateTime) {
		t.Fatalf("bundle after keep = %+v, %v", kept, err)
	}
	if n := count(); n != 2 {
		t.Fatalf("no-audit mutations left %d audit rows, want 2", n)
	}

	// 成功的改动与删除各写一条；包删除后记录保留。
	if err := repo.MutateBundle(ctx, other.ID, func(_ context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		next := *current
		next.Enabled = false
		return &biz.BundleMutation{Next: &next, Audit: entry(biz.AuditDisable)}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := repo.DeleteBundle(ctx, other.ID, func(context.Context, *biz.Bundle) (*biz.AuditEntry, error) {
		return entry(biz.AuditDelete), nil
	}); err != nil {
		t.Fatal(err)
	}
	audits = readAudits(t, d)
	if len(audits) != 4 || audits[2].action != biz.AuditDisable || audits[3].action != biz.AuditDelete ||
		audits[3].bundleID != other.ID || audits[3].name != "other" || audits[3].operator == nil {
		t.Fatalf("audits after disable + delete = %+v", audits)
	}
	// 删掉的包释放了摘要：同一摘要可重新登记。
	reuse := newBundleDO("018f3e1a-0304-7000-8000-0000000000f4", "reuse", "qiniu")
	reuse.SHA256 = other.SHA256
	if err := repo.CreateBundle(ctx, reuse, nil); err != nil {
		t.Fatalf("CreateBundle(reuse digest) error = %v", err)
	}
}

// 改动与删除在把当前行交给用例层之前就锁住了插件行：此时别的事务对插件行加共享锁
// （采集源创建时的做法）拿不到。
func TestIntegration_BundleLocksItemRows(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	ctx := context.Background()
	collector := newBundleDO("018f3e1a-0304-7000-8000-000000000091", "collector", "huawei", "ucloud")
	if err := repo.CreateBundle(ctx, collector, nil); err != nil {
		t.Fatal(err)
	}
	// probe 在另一条连接上尝试对插件行加共享锁（NOWAIT）：被占用返回 true。
	probe := func() bool {
		t.Helper()
		var one int
		err := d.Pool.QueryRow(ctx, "SELECT 1 FROM plugin_item WHERE name = 'ucloud' AND group_code = 'cmdb' FOR SHARE NOWAIT").Scan(&one)
		var pgErr *pgconn.PgError
		switch {
		case err == nil:
			return false
		case errors.As(err, &pgErr) && pgErr.Code == pgerrcode.LockNotAvailable:
			return true
		default:
			t.Fatalf("probe item lock: %v", err)
			return false
		}
	}
	if probe() {
		t.Fatal("item row locked before any mutation")
	}
	if err := repo.MutateBundle(ctx, collector.ID, func(ctx context.Context, current *biz.Bundle) (*biz.BundleMutation, error) {
		if len(current.Items) != 2 || current.Items[0].Name != "huawei" || current.Items[1].Name != "ucloud" ||
			!slices.Equal(current.Items[1].Meta.Models, []string{"host", "disk"}) {
			t.Errorf("mutate got items = %+v", current.Items)
		}
		if !probe() {
			t.Error("item rows are not locked while the mutation is being computed")
		}
		return keep(ctx, current)
	}); err != nil {
		t.Fatal(err)
	}
	if err := repo.DeleteBundle(ctx, collector.ID, func(context.Context, *biz.Bundle) (*biz.AuditEntry, error) {
		if !probe() {
			t.Error("item rows are not locked while the delete guard runs")
		}
		return nil, biz.ErrBundleInUse
	}); !errors.Is(err, biz.ErrBundleInUse) {
		t.Fatal(err)
	}
	if probe() {
		t.Fatal("item row still locked after the transactions ended")
	}
}

func TestIntegration_ListHosts(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	ctx := context.Background()
	seedHost(t, d, "notify@a", pluginhost.GroupNotify, "watchdog", false, false, "1 second")
	seedHost(t, d, "cmdb@b", pluginhost.GroupCMDB, "watchdog", false, true, "119 seconds")
	seedHost(t, d, "cmdb@a", pluginhost.GroupCMDB, "cgroup", true, false, "5 seconds")
	seedHost(t, d, "cmdb@old", pluginhost.GroupCMDB, "cgroup", false, false, "121 seconds")

	hosts, err := repo.ListHosts(ctx, "")
	if err != nil || len(hosts) != 4 {
		t.Fatalf("ListHosts() = %d hosts, %v", len(hosts), err)
	}
	ids := make([]string, 0, len(hosts))
	stale := make([]bool, 0, len(hosts))
	for _, h := range hosts {
		ids, stale = append(ids, h.InstanceID), append(stale, h.Stale)
	}
	// 按分组（字典序：cmdb 在 notify 前）、实例标识升序；只有超过 2 分钟的算下线。
	if !slices.Equal(ids, []string{"cmdb@a", "cmdb@b", "cmdb@old", "notify@a"}) || !slices.Equal(stale, []bool{false, false, true, false}) {
		t.Fatalf("ListHosts() order = %v stale = %v", ids, stale)
	}
	a, b := hosts[0], hosts[1]
	if a.Group != pluginhost.GroupCMDB || a.Isolation != "cgroup" || !a.SignatureRequired || a.Conflict ||
		time.Since(a.StartTime) < 23*time.Hour || time.Since(a.ReportTime) > time.Minute || !a.StartTime.Before(a.ReportTime) {
		t.Fatalf("ListHosts() a = %+v", a)
	}
	if b.Isolation != "watchdog" || b.SignatureRequired || !b.Conflict {
		t.Fatalf("ListHosts() b = %+v", b)
	}
	if got, err := repo.ListHosts(ctx, pluginhost.GroupNotify); err != nil || len(got) != 1 || got[0].InstanceID != "notify@a" {
		t.Fatalf("ListHosts(notify) = %+v, %v", got, err)
	}
}

func TestIntegration_ListAudits(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	ctx := context.Background()

	// 两个操作者：一个有昵称、一个只有登录名；第三个 ID 查不到用户。
	const named, plain, ghost = "018f3e1a-0000-7000-8000-0000000000a1", "018f3e1a-0000-7000-8000-0000000000a2", "018f3e1a-0000-7000-8000-0000000000a3"
	cleanup := func() {
		if _, err := d.Pool.Exec(context.Background(), `DELETE FROM "system_user" WHERE id = ANY($1::uuid[])`, []string{named, plain}); err != nil {
			t.Errorf("cleanup users: %v", err)
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	if _, err := d.Pool.Exec(ctx, `INSERT INTO "system_user" (id, username, password, nickname) VALUES
		($1, 'plugin_audit_it_named', 'x', '张三'), ($2, 'plugin_audit_it_plain', 'x', '')`, named, plain); err != nil {
		t.Fatalf("seed users: %v", err)
	}

	const bundleA, bundleB = "018f3e1a-0304-7000-8000-0000000000a1", "018f3e1a-0304-7000-8000-0000000000a2"
	seed := func(id, bundleID, name, action, detail string, operatorID any, age string) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO audit_event (id, module, object_type, object_id, scope, object_name, action, detail, operator_id, create_time)
			 VALUES ($1, 'plugin', 'bundle', $2, 'cmdb', $3, $4, $5::jsonb, $6, date_trunc('second', now()) - $7::interval)`,
			id, bundleID, name, action, detail, operatorID, age); err != nil {
			t.Fatalf("seed audit %s: %v", id, err)
		}
	}
	// 编号不按时间排，且有两条同一时刻：验证「时间倒序、同一时刻按记录标识倒序」。
	seed("018f3e1a-1111-7000-8000-000000000001", bundleA, "collector", "create", `{"version":"1.0.0","plugins":["huawei"]}`, named, "4 hours")
	seed("018f3e1a-1111-7000-8000-000000000005", bundleA, "collector", "update", `{"changed":["remark","limits"]}`, plain, "3 hours")
	seed("018f3e1a-1111-7000-8000-000000000002", bundleB, "other", "create", `{}`, ghost, "2 hours")
	seed("018f3e1a-1111-7000-8000-000000000003", bundleA, "collector", "disable", `{}`, nil, "1 hour")
	seed("018f3e1a-1111-7000-8000-000000000004", bundleA, "collector", "delete", `{}`, named, "1 hour")

	all, total, err := repo.ListAudits(ctx, biz.AuditFilter{}, 1, 10)
	if err != nil || total != 5 || len(all) != 5 {
		t.Fatalf("ListAudits() = %d of %d, %v", len(all), total, err)
	}
	actions := make([]string, 0, len(all))
	for _, a := range all {
		actions = append(actions, a.Action)
	}
	if !slices.Equal(actions, []string{"delete", "disable", "create", "update", "create"}) {
		t.Fatalf("ListAudits() order = %v", actions)
	}
	if a := all[0]; a.ID != "018f3e1a-1111-7000-8000-000000000004" || a.BundleID != bundleA || a.Group != pluginhost.GroupCMDB ||
		a.BundleName != "collector" || a.OperatorID != named || a.OperatorName != "张三" || len(a.Detail) != 0 || a.Detail == nil ||
		time.Since(a.CreateTime) < 59*time.Minute {
		t.Fatalf("ListAudits() first = %+v", a)
	}
	// 操作者为空 / 用户查不到 / 没有昵称（退回登录名）。
	if all[1].OperatorID != "" || all[1].OperatorName != "" {
		t.Fatalf("ListAudits() internal operator = %q / %q", all[1].OperatorID, all[1].OperatorName)
	}
	if all[2].OperatorID != ghost || all[2].OperatorName != "" || all[2].BundleName != "other" {
		t.Fatalf("ListAudits() unknown operator = %+v", all[2])
	}
	if all[3].OperatorName != "plugin_audit_it_plain" {
		t.Fatalf("ListAudits() operator without nickname = %q", all[3].OperatorName)
	}
	if changed, _ := all[3].Detail["changed"].([]any); len(changed) != 2 || changed[0] != "remark" || changed[1] != "limits" {
		t.Fatalf("ListAudits() detail = %v", all[3].Detail)
	}
	if plugins, _ := all[4].Detail["plugins"].([]any); all[4].Detail["version"] != "1.0.0" || len(plugins) != 1 || plugins[0] != "huawei" {
		t.Fatalf("ListAudits() create detail = %v", all[4].Detail)
	}

	// 分页与按插件包过滤。
	page2, total, err := repo.ListAudits(ctx, biz.AuditFilter{}, 2, 2)
	if err != nil || total != 5 || len(page2) != 2 || page2[0].Action != "create" || page2[1].Action != "update" {
		t.Fatalf("ListAudits(page 2) = %+v of %d, %v", page2, total, err)
	}
	onlyA, total, err := repo.ListAudits(ctx, biz.AuditFilter{BundleID: bundleA}, 1, 10)
	if err != nil || total != 4 || len(onlyA) != 4 || onlyA[2].Action != "update" {
		t.Fatalf("ListAudits(bundle A) = %d of %d, %v", len(onlyA), total, err)
	}
	onlyB, total, err := repo.ListAudits(ctx, biz.AuditFilter{BundleID: bundleB}, 1, 10)
	if err != nil || total != 1 || len(onlyB) != 1 || onlyB[0].BundleName != "other" {
		t.Fatalf("ListAudits(bundle B) = %+v of %d, %v", onlyB, total, err)
	}
	if none, total, err := repo.ListAudits(ctx, biz.AuditFilter{BundleID: missingBundleID}, 1, 10); err != nil || total != 0 || len(none) != 0 {
		t.Fatalf("ListAudits(no rows) = %d of %d, %v", len(none), total, err)
	}
}

// PreviousDigests：只取升级记录里的旧摘要，按插件包分开。
func TestIntegration_PreviousDigests(t *testing.T) {
	d := newIntegrationPluginData(t)
	repo := NewBundleRepo(d)
	ctx := context.Background()
	const a, b = "018f3e1a-0305-7000-8000-0000000000a1", "018f3e1a-0305-7000-8000-0000000000a2"
	for i, row := range []struct{ bundle, action, detail string }{
		{a, "create", `{"sha256":"s1"}`},
		{a, "upgrade", `{"sha256":"s2","from_sha256":"s1"}`},
		{a, "upgrade", `{"sha256":"s3","from_sha256":"s2"}`},
		{a, "upgrade", `{"sha256":"s2","from_sha256":"s3"}`},
		{a, "update", `{"changed":["limits"],"from_sha256":"not-an-upgrade"}`},
		{b, "upgrade", `{"sha256":"t2","from_sha256":"t1"}`},
	} {
		if _, err := d.Pool.Exec(ctx, `INSERT INTO audit_event (id, module, object_type, object_id, scope, object_name, action, detail)
			VALUES ($1::uuid, 'plugin', 'bundle', $2, 'cmdb', 'p', $3, $4::jsonb)`, fmt.Sprintf("018f3e1a-0305-7000-8000-%012d", i+1), row.bundle, row.action, row.detail); err != nil {
			t.Fatal(err)
		}
	}
	got, err := repo.PreviousDigests(ctx, []string{a, "018f3e1a-0305-7000-8000-0000000000ff"})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got[a])
	if len(got) != 1 || strings.Join(got[a], ",") != "s1,s2,s3" {
		t.Fatalf("PreviousDigests = %v", got)
	}
	if got, err := repo.PreviousDigests(ctx, nil); err != nil || len(got) != 0 {
		t.Fatalf("PreviousDigests(nil) = %v, %v", got, err)
	}
}
