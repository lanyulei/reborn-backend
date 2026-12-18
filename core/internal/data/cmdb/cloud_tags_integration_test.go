//go:build integration

package data

import (
	"context"
	"slices"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 云采集写进「云上标签」的栈标签，按它找带栈标签资源的查询要查得到：七个云资源模型都有同步可写的 cloud_tags 字段
// （迁移 0197；字段过得了校验），部分索引 idx_cmdb_ci_stack_tag 的表达式与查询逐字一致（写错的话查不到）。
func TestIntegration_CloudTagsFeedStackTagIndex(t *testing.T) {
	e := newBuiltinEnv(t)
	ctx := context.Background()
	e.exec(builtinSeed(t, "up"))
	// 内置模型的迁移（0098）早于 0197：把之后的内置内容一并重放，补上字段与索引。
	for _, seed := range builtinLaterSeeds(t) {
		e.exec(seed)
	}

	models := []string{
		cmdbcontract.ModelCloudHost, cmdbcontract.ModelCloudDatabase, cmdbcontract.ModelCloudDisk, cmdbcontract.ModelCloudVPC,
		cmdbcontract.ModelCloudSubnet, cmdbcontract.ModelCloudEIP, cmdbcontract.ModelCloudSecurityGroup,
	}
	for _, model := range models {
		fields, err := NewFieldRepo(e.d).ListByModel(ctx, model)
		i := slices.IndexFunc(fields, func(f *biz.Field) bool { return f.Code == cmdbcontract.AttrCloudTags })
		if err != nil || i < 0 || fields[i].Owner != biz.FieldOwnerSync || fields[i].Type != "json" {
			t.Fatalf("%s.cloud_tags must be a sync-owned json field: %v %+v", model, err, fields)
		}
	}

	stack, err := idgen.NewID()
	if err != nil {
		t.Fatal(err)
	}
	source, err := idgen.NewID()
	if err != nil {
		t.Fatal(err)
	}
	tagged := e.create(cmdbcontract.ModelCloudHost, "tagged", map[string]any{
		"provider": cmdbcontract.ProviderAliyun, "instance_id": "i-tagged",
		cmdbcontract.AttrCloudTags: map[string]any{"team": "platform", pc.TagStack: stack},
	})
	e.create(cmdbcontract.ModelCloudHost, "untagged", map[string]any{"provider": cmdbcontract.ProviderAliyun, "instance_id": "i-plain"})
	e.create(cmdbcontract.ModelCloudHost, "other stack", map[string]any{
		"provider": cmdbcontract.ProviderAliyun, "instance_id": "i-other",
		cmdbcontract.AttrCloudTags: map[string]any{pc.TagStack: "not-a-stack"},
	})
	// 当作这个采集源同步来的资源（同步资源的 source 是 sync:<采集源>）。
	e.exec(`UPDATE cmdb_ci SET source = $1, external_id = attrs ->> 'instance_id' WHERE model_code = $2 AND name LIKE 'tagged' OR name IN ('untagged', 'other stack')`,
		"sync:"+source, cmdbcontract.ModelCloudHost)

	// 没有栈标签的资源不在结果里；带栈标签的按采集源列出，栈标签的取值原样带出（是不是真的栈由调用方核对）。
	items, err := NewCIRepo(e.d).ListStackTagged(ctx, "sync:"+source, "", 100)
	if err != nil || len(items) != 2 {
		t.Fatalf("ListStackTagged: %+v %v", items, err)
	}
	byName := map[string]biz.TaggedCI{}
	for _, c := range items {
		byName[c.Name] = c
	}
	if c := byName["tagged"]; c.StackID != stack || c.ExternalID != "i-tagged" || c.ModelCode != cmdbcontract.ModelCloudHost || c.ID != tagged.ID {
		t.Fatalf("tagged: %+v", c)
	}
	if c := byName["untagged"]; c.ID != "" {
		t.Fatalf("a resource without the stack tag must not be listed: %+v", c)
	}
	if c := byName["other stack"]; c.StackID != "not-a-stack" {
		t.Fatalf("other stack: %+v", c)
	}
	// 退役的不算。
	e.exec(`UPDATE cmdb_ci SET status = 'retired' WHERE id = $1`, tagged.ID)
	if items, err := NewCIRepo(e.d).ListStackTagged(ctx, "sync:"+source, "", 100); err != nil || len(items) != 1 || items[0].StackID != "not-a-stack" {
		t.Fatalf("retired resources must be skipped: %+v %v", items, err)
	}
}
