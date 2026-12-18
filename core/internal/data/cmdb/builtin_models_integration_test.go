//go:build integration

package data

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// builtinModelCodes 迁移 0098 预置的内置模型。
var builtinModelCodes = []string{
	"physical_server", "virtual_machine",
	"switch", "router", "firewall", "load_balancer",
	"cloud_account", "cloud_host", "cloud_database", "cloud_lb", "cloud_disk", "cloud_bucket", "cloud_vpc", "cloud_subnet",
	"cloud_eip", "cloud_security_group", "cloud_cdn",
	"cpu", "memory", "disk", "gpu", "nic", "raid_card", "power_supply",
	"domain", "dns_record", "certificate",
}

// builtinSeed 迁移 0098 的原文。集成测试的夹具会清空模型表，验证内置内容时把这份迁移重新执行一遍——它本来就
// 可以重复执行。文件改名或改号时这里会直接报错。
func builtinSeed(t *testing.T, direction string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", "0098_cmdb_builtin_models."+direction+".sql"))
	if err != nil {
		t.Fatalf("read the built-in model migration: %v", err)
	}
	return string(raw)
}

// builtinLaterSeeds 内置模型的迁移（0098）之后又追加过内置内容的迁移原文：容器平台的两个模型（0179）、云资源模型
// 的「云上标签」字段（0197）。验证内置内容时接在 0098 后面重放一遍——它们本来就都可以重复执行。
func builtinLaterSeeds(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, file := range []string{"0179_cmdb_container_models.up.sql", "0197_provision_completion.up.sql"} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", file))
		if err != nil {
			t.Fatalf("read the built-in model migration %s: %v", file, err)
		}
		out = append(out, string(raw))
	}
	return out
}

type builtinEnv struct {
	t         *testing.T
	d         *basedata.Data
	models    *biz.ModelUsecase
	cis       *biz.CIUsecase
	relations *biz.RelationUsecase
}

func newBuiltinEnv(t *testing.T) *builtinEnv {
	t.Helper()
	d := newIntegrationCmdbData(t)
	// 夹具不清分组表：别的用例留下的同编码分组会让预置的分组被跳过，这里一并清掉。
	if _, err := d.Pool.Exec(context.Background(), "TRUNCATE TABLE cmdb_model_group, cmdb_model_favorite"); err != nil {
		t.Fatalf("truncate groups: %v", err)
	}
	models, fields, relTypes := NewModelRepo(d), NewFieldRepo(d), NewRelationTypeRepo(d)
	cis, relations := NewCIRepo(d), NewRelationRepo(d)
	relationUC := biz.NewRelationUsecase(relTypes, cis, relations, fields)
	return &builtinEnv{
		t: t, d: d,
		models: biz.NewModelUsecase(biz.ModelDeps{
			Models:      models,
			Fields:      fields,
			RelTypes:    relTypes,
			Relations:   relations,
			Views:       NewViewRepo(d),
			Indexer:     NewAttrIndexer(d),
			Groups:      NewGroupRepo(d),
			Audits:      NewSchemaAuditRepo(d),
			UniqueRules: NewUniqueRuleRepo(fields),
		}),
		cis: biz.NewCIUsecase(biz.CIDeps{
			Models:     models,
			Fields:     fields,
			RelTypes:   relTypes,
			Cis:        cis,
			Relations:  relations,
			History:    NewHistoryRepo(d),
			RelationUC: relationUC,
			Owners:     cis,
		}),
		relations: relationUC,
	}
}

func (e *builtinEnv) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.d.Pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatalf("exec: %v\n%.200s", err, sql)
	}
}

func (e *builtinEnv) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.d.Pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		e.t.Fatalf("count: %v\n%s", err, sql)
	}
	return n
}

func (e *builtinEnv) create(model, name string, attrs map[string]any) *biz.CI {
	e.t.Helper()
	ci, err := e.cis.Create(context.Background(), biz.Actor{}, biz.Scope{Unrestricted: true},
		&biz.CI{ModelCode: model, Name: name, Status: "active", Env: "prod", Attrs: attrs})
	if err != nil {
		e.t.Fatalf("create %s %q: %v", model, name, err)
	}
	return ci
}

func (e *builtinEnv) link(ci *biz.CI, relType, direction string, target *biz.CI) {
	e.t.Helper()
	if _, err := e.relations.Link(context.Background(), biz.Actor{}, ci.ID, relType, direction, []string{target.ID}); err != nil {
		e.t.Fatalf("link %s %s %s → %s: %v", relType, direction, ci.Name, target.Name, err)
	}
}

// 迁移 0098 预置的内置模型在当前代码下合法：每个字段、唯一规则、关系类型都过得了界面上新建时的校验，详情页布局
// 过得了保存时的校验且收录了全部字段；重复执行不产生任何变化。
func TestIntegration_BuiltinModelsAreValid(t *testing.T) {
	e := newBuiltinEnv(t)
	ctx := context.Background()
	seed := builtinSeed(t, "up")
	e.exec(seed)
	state := func() [6]int {
		return [6]int{
			e.count("SELECT count(*) FROM cmdb_model_group WHERE builtin"), e.count("SELECT count(*) FROM cmdb_model WHERE builtin"),
			e.count("SELECT count(*) FROM cmdb_model_field"), e.count("SELECT count(*) FROM cmdb_model_unique_rule"),
			e.count("SELECT count(*) FROM cmdb_relation_type"), e.count("SELECT count(*) FROM cmdb_model_view"),
		}
	}
	first := state()
	if first[0] != 5 || first[1] != len(builtinModelCodes) || first[4] != 23 || first[5] != len(builtinModelCodes) {
		t.Fatalf("seeded groups / models / fields / rules / relation types / views = %v", first)
	}
	e.exec(seed)
	if again := state(); again != first {
		t.Fatalf("re-applying the seed changed the data: %v → %v", first, again)
	}

	allTypes, err := e.models.ListRelationTypes(ctx, "")
	if err != nil {
		t.Fatalf("ListRelationTypes() error = %v", err)
	}
	for i, code := range builtinModelCodes {
		m, fields, _, err := e.models.GetModel(ctx, code)
		if err != nil {
			t.Fatalf("GetModel(%s) error = %v", code, err)
		}
		if !m.Builtin || m.Status != biz.ModelStatusEnabled || len(fields) == 0 {
			t.Fatalf("%s: builtin %v, status %d, %d fields; want a built-in, enabled model with fields", code, m.Builtin, m.Status, len(fields))
		}
		// 在一个副本模型上按同样的定义逐个新建：跑的是界面上新建模型 / 字段 / 唯一规则时的全部校验。
		clone := "zc_" + code
		if _, err := e.models.CreateModel(ctx, &biz.Model{Code: clone, Name: "副本" + m.Name, Category: m.Category, Icon: m.Icon}); err != nil {
			t.Fatalf("%s: the group %q is not usable: %v", code, m.Category, err)
		}
		listed := 0
		for _, f := range fields {
			if f.Deprecated || f.Indexed || f.Sensitive {
				t.Fatalf("%s.%s: deprecated %v, indexed %v, sensitive %v; built-in fields set none of these", code, f.Code, f.Deprecated, f.Indexed, f.Sensitive)
			}
			if f.ListVisible {
				listed++
			}
			if _, err := e.models.CreateField(ctx, &biz.Field{
				ModelCode: clone, Code: f.Code, Name: f.Name, Type: f.Type, Required: f.Required, EnumValues: f.EnumValues, EnumLabels: f.EnumLabels,
				RefModel: f.RefModel, Rule: f.Rule, Owner: f.Owner, ListVisible: f.ListVisible, Sort: f.Sort, Description: f.Description,
			}); err != nil {
				t.Fatalf("%s.%s does not pass the field validation: %v", code, f.Code, err)
			}
		}
		if listed < 3 || listed > 8 {
			t.Fatalf("%s: %d list columns; want 3-8", code, listed)
		}
		rules, err := e.models.ListUniqueRules(ctx, code)
		if err != nil {
			t.Fatalf("%s: ListUniqueRules() error = %v", code, err)
		}
		for _, r := range rules {
			if _, err := e.models.CreateUniqueRule(ctx, &biz.UniqueRule{ModelCode: clone, Name: r.Name, FieldCodes: r.FieldCodes}); err != nil {
				t.Fatalf("%s: unique rule %q %v does not pass the validation: %v", code, r.Name, r.FieldCodes, err)
			}
			for _, fc := range r.FieldCodes {
				if !slices.ContainsFunc(fields, func(f *biz.Field) bool { return f.Code == fc && f.Unique }) {
					t.Fatalf("%s.%s is in unique rule %q but not flagged unique", code, fc, r.Name)
				}
			}
		}
		// 详情页布局：原样保存一遍（保存时的全部校验），且每个字段都在某个分组里、没有标题为空的属性分组。
		sections, configured, err := e.models.GetView(ctx, code)
		if err != nil || !configured {
			t.Fatalf("%s: GetView() configured %v, err %v; want a seeded layout", code, configured, err)
		}
		if _, err := e.models.UpdateView(ctx, biz.Actor{}, code, sections); err != nil {
			t.Fatalf("%s: the seeded layout does not pass the validation: %v", code, err)
		}
		grouped := map[string]bool{}
		for _, s := range sections {
			if s.Type == biz.ViewSectionAttrs && s.Title == "" {
				t.Fatalf("%s: an attribute section has no title", code)
			}
			for _, fc := range s.Fields {
				grouped[fc] = true
			}
		}
		for _, f := range fields {
			if !grouped[f.Code] {
				t.Fatalf("%s.%s is not in any section of the seeded layout", code, f.Code)
			}
		}
		// 两端都是具体模型的关系类型，必须出现在两端模型的详情页里。
		for _, rt := range allTypes {
			for _, side := range []struct{ model, direction string }{{rt.SrcModel, biz.DirectionOutgoing}, {rt.DstModel, biz.DirectionIncoming}} {
				if side.model != code {
					continue
				}
				if !slices.ContainsFunc(sections, func(s biz.ViewSection) bool {
					return s.Type == biz.ViewSectionRelation && s.RelationType == rt.Code && s.Direction == side.direction
				}) {
					t.Fatalf("%s: relation %s (%s) is missing from the seeded layout", code, rt.Code, side.direction)
				}
			}
		}
		_ = i
	}
	for _, rt := range allTypes {
		if _, err := e.models.CreateRelationType(ctx, &biz.RelationType{
			Code: "zc_" + rt.Code, Name: rt.Name, ForwardName: rt.ForwardName, BackwardName: rt.BackwardName,
			SrcModel: rt.SrcModel, DstModel: rt.DstModel, Cardinality: rt.Cardinality, OnDelete: rt.OnDelete, Description: rt.Description,
		}); err != nil {
			t.Fatalf("relation type %s does not pass the validation: %v", rt.Code, err)
		}
	}
}

// 与代码的约定：采集器写入的各个模型与关系类型存在，采集器写的每个属性都有同步可写的字段且取值过得了校验；
// 监控拓扑缺省配置引用的 host_runs_vm / uplink 可用；唯一规则在资源写入时生效。
func TestIntegration_BuiltinModelsKeepTheContracts(t *testing.T) {
	e := newBuiltinEnv(t)
	ctx := context.Background()
	e.exec(builtinSeed(t, "up"))
	for _, seed := range builtinLaterSeeds(t) {
		e.exec(seed)
	}

	collected := map[string]map[string]any{
		cmdbcontract.ModelCloudHost: {
			"provider": cmdbcontract.ProviderAliyun, "instance_id": "i-bp1abc", "region": "cn-hangzhou", "zone": "cn-hangzhou-h",
			"instance_type": "ecs.g7.large", "cpu_cores": 2, "memory_gb": 8, "os": "Alibaba Cloud Linux 3", "power_state": "Running",
			"private_ip": "10.0.0.8", "public_ip": "47.96.1.2",
			"cloud_tags": map[string]any{"team": "platform", provisioncontract.TagStack: "01a28657-e158-7933-aded-0aed1f9ec964"},
		},
		cmdbcontract.ModelPhysicalServer: {
			"vendor": "Dell Inc.", "model": "PowerEdge R750", "serial_number": "SN0001", "cpu_cores": 64, "memory_gb": 512,
			"uuid": "4c4c4544-0042-3510-8054-b7c04f4a3333", "ip": "10.1.0.11",
		},
		cmdbcontract.ModelVirtualMachine: {
			"power_state": "On", "os": "Ubuntu Linux (64-bit)", "vcpu": 4, "memory_gb": 16, "ip": "10.1.1.21",
		},
		cmdbcontract.ModelCloudDatabase: {
			"provider": cmdbcontract.ProviderAliyun, "instance_id": "rm-1", "db_type": "mysql", "engine_version": "8.0",
		},
		cmdbcontract.ModelCloudDisk: {
			"provider": cmdbcontract.ProviderAliyun, "instance_id": "d-1", "disk_type": "data", "size_gb": 200,
			"encrypted": true, "delete_with_instance": false,
		},
		cmdbcontract.ModelCloudVPC: {
			"provider": cmdbcontract.ProviderAliyun, "instance_id": "vpc-1", "cidr": "10.0.0.0/16", "is_default": false,
		},
		cmdbcontract.ModelCloudSubnet: {
			"provider": cmdbcontract.ProviderAliyun, "instance_id": "vsw-1", "cidr": "10.0.0.0/24", "region": "cn-hangzhou", "is_default": false,
		},
		cmdbcontract.ModelCloudEIP: {
			"provider": cmdbcontract.ProviderAliyun, "instance_id": "eip-1", "ip_address": "47.96.1.2",
		},
		cmdbcontract.ModelCloudSecurityGroup: {
			"provider": cmdbcontract.ProviderAliyun, "instance_id": "sg-1", "region": "cn-hangzhou",
		},
		// 容器平台采集源（控制面按周期生成快照）。
		cmdbcontract.ModelContainerCluster: {
			"cluster_id": "c-1", "cluster_name": "prod", "node_total": 3, "node_ready": 3, "access_mode": "direct",
			"api_server": "https://10.2.0.1:6443", "k8s_version": "v1.31.4", "status": "online", "description": "生产集群",
		},
		cmdbcontract.ModelContainerNode: {
			"cluster_id": "c-1", "cluster_name": "prod", "node_name": "node-1", "internal_ip": "10.2.0.11", "roles": "control-plane",
			"status": "ready", "schedulable": false, "kubelet_version": "v1.31.4", "container_runtime": "containerd://1.7.22",
			"os": "Ubuntu 24.04", "kernel": "6.8.0-45", "arch": "arm64", "cpu_cores": 8, "memory_gb": 32, "pod_capacity": 110,
			"taints": "node-role.kubernetes.io/control-plane:NoSchedule", "created_at": "2026-12-01T08:00:00Z",
		},
	}
	created := map[string]*biz.CI{}
	for _, provider := range cmdbcontract.Providers() {
		for _, model := range cmdbcontract.ProviderModels(provider) {
			if _, ok := collected[model]; !ok {
				t.Fatalf("provider %s writes model %s, which this test does not cover", provider, model)
			}
		}
	}
	for model, attrs := range collected {
		_, fields, _, err := e.models.GetModel(ctx, model)
		if err != nil {
			t.Fatalf("GetModel(%s) error = %v", model, err)
		}
		for key := range attrs {
			i := slices.IndexFunc(fields, func(f *biz.Field) bool { return f.Code == key })
			if i < 0 || fields[i].Owner == biz.FieldOwnerManual {
				t.Fatalf("%s.%s: the collector writes it, but the built-in model has no field the sync may write", model, key)
			}
		}
		created[model] = e.create(model, "collected-"+model, attrs)
	}
	// 云厂商枚举须包含全部内置采集器的厂商。
	_, hostFields, _, _ := e.models.GetModel(ctx, cmdbcontract.ModelCloudHost)
	provider := hostFields[slices.IndexFunc(hostFields, func(f *biz.Field) bool { return f.Code == "provider" })]
	for _, p := range []string{cmdbcontract.ProviderAliyun, cmdbcontract.ProviderTencent, cmdbcontract.ProviderAWS} {
		if !slices.Contains(provider.EnumValues, p) {
			t.Fatalf("cloud_host.provider lacks %q", p)
		}
	}

	// 关系：物理机运行虚拟机（采集器写入）、上联交换机（监控拓扑缺省配置）、交换机经防火墙上联路由器、
	// 硬件负载均衡的后端、物理机上的各类配件。
	host, vm := created[cmdbcontract.ModelPhysicalServer], created[cmdbcontract.ModelVirtualMachine]
	sw := e.create("switch", "sw-01", map[string]any{"ip": "10.1.0.1", "role": "access", "port_count": 48})
	core := e.create("switch", "core-01", map[string]any{"ip": "10.1.0.2", "role": "core"})
	fw := e.create("firewall", "fw-01", map[string]any{"ip": "10.1.0.3", "fw_type": "ngfw", "ha_mode": "active_standby"})
	router := e.create("router", "rt-01", map[string]any{"ip": "10.1.0.4", "role": "edge", "wan_bandwidth": "1G"})
	f5 := e.create("load_balancer", "f5-01", map[string]any{"ip": "10.1.0.5", "lb_type": "hardware", "vips": []any{"10.1.9.9"}})
	e.link(host, cmdbcontract.RelationHostRunsVM, biz.DirectionOutgoing, vm)
	e.link(vm, "uplink", biz.DirectionOutgoing, sw)
	e.link(host, "uplink", biz.DirectionOutgoing, sw)
	e.link(sw, "uplink", biz.DirectionOutgoing, core)
	e.link(core, "uplink_firewall", biz.DirectionOutgoing, fw)
	e.link(fw, "uplink_router", biz.DirectionOutgoing, router)
	e.link(f5, "load_balancer_backend", biz.DirectionOutgoing, host)
	for model, attrs := range map[string]map[string]any{
		"cpu":          {"vendor": "Intel", "model": "Xeon Gold 6348", "cores": 28, "threads": 56, "frequency_ghz": 2.6},
		"memory":       {"capacity_gb": 64, "mem_type": "ddr4", "speed_mhz": 3200, "ecc": true, "serial_number": "MEM0001"},
		"disk":         {"disk_type": "nvme", "capacity_gb": 1920, "interface": "nvme", "serial_number": "DSK0001"},
		"gpu":          {"model": "NVIDIA A100", "vram_gb": 80, "serial_number": "GPU0001"},
		"nic":          {"speed": "25GE", "port_count": 2, "port_type": "fiber", "serial_number": "NIC0001"},
		"raid_card":    {"raid_levels": "0、1、5、10", "cache_mb": 2048, "bbu": true, "serial_number": "RAID0001"},
		"power_supply": {"power_watt": 800, "input_type": "ac", "hot_swap": true, "serial_number": "PSU0001"},
	} {
		e.link(host, "installed_"+model, biz.DirectionOutgoing, e.create(model, model+"-01", attrs))
	}

	// 域名 → 解析记录 → 云负载均衡 → 云主机；证书保护域名并部署在云负载均衡上；云主机挂云硬盘、绑弹性公网 IP、在子网里。
	cloudHost := created[cmdbcontract.ModelCloudHost]
	lb := e.create("cloud_lb", "lb-web", map[string]any{"provider": "aliyun", "instance_id": "lb-1", "lb_type": "alb", "network_type": "internet", "address": "47.96.9.9"})
	domain := e.create("domain", "example.com", map[string]any{"registrar": "阿里云", "expire_at": "2027-12-01T00:00:00Z"})
	record := e.create("dns_record", "www.example.com", map[string]any{"rr": "www", "record_type": "A", "value": "47.96.9.9", "fqdn": "www.example.com"})
	cert := e.create("certificate", "*.example.com", map[string]any{"common_name": "*.example.com", "valid_to": "2027-06-01T00:00:00Z", "fingerprint": "AB:CD"})
	vpc, subnet := created[cmdbcontract.ModelCloudVPC], created[cmdbcontract.ModelCloudSubnet]
	cloudDisk, eip := created[cmdbcontract.ModelCloudDisk], created[cmdbcontract.ModelCloudEIP]
	sg := created[cmdbcontract.ModelCloudSecurityGroup]
	e.link(domain, "domain_has_record", biz.DirectionOutgoing, record)
	e.link(record, "record_resolves_to", biz.DirectionOutgoing, lb)
	e.link(lb, "lb_backend", biz.DirectionOutgoing, cloudHost)
	e.link(cert, "certificate_covers_domain", biz.DirectionOutgoing, domain)
	e.link(cert, "certificate_deployed_on", biz.DirectionOutgoing, lb)
	e.link(vpc, "vpc_has_subnet", biz.DirectionOutgoing, subnet)
	e.link(subnet, "subnet_has_host", biz.DirectionOutgoing, cloudHost)
	e.link(cloudHost, "host_attaches_disk", biz.DirectionOutgoing, cloudDisk)
	e.link(cloudHost, "host_binds_eip", biz.DirectionOutgoing, eip)
	e.link(sg, "security_group_applies", biz.DirectionOutgoing, cloudHost)

	// 唯一规则在写入时生效：同一云厂商下实例 ID 不能重复，换一个云厂商可以。
	dup := map[string]any{"provider": "aliyun", "instance_id": "i-bp1abc"}
	if _, err := e.cis.Create(ctx, biz.Actor{}, biz.Scope{Unrestricted: true}, &biz.CI{ModelCode: "cloud_host", Name: "dup", Status: "active", Attrs: dup}); !errors.Is(err, biz.ErrCIDuplicate) {
		t.Fatalf("a duplicate (provider, instance_id) error = %v, want ErrCIDuplicate", err)
	}
	e.create("cloud_host", "same-id-other-cloud", map[string]any{"provider": "tencent", "instance_id": "i-bp1abc"})
	// 必填字段缺失被拒绝。
	if _, err := e.cis.Create(ctx, biz.Actor{}, biz.Scope{Unrestricted: true}, &biz.CI{ModelCode: "dns_record", Name: "no-value", Status: "active", Attrs: map[string]any{"rr": "www"}}); err == nil {
		t.Fatal("a DNS record without type and value was accepted")
	}
}

// 存量库：同编码的模型此前就存在时，旧的内置模型只补字段（非必填、不进列表，不建唯一规则与布局），用户自建的整个
// 不动，端点落在用户自建模型上的关系类型不建；旧的内置枚举没被改过才扩充；这份预置里没有的旧内置模型保持原样。
func TestIntegration_BuiltinModelsLeaveExistingDataAlone(t *testing.T) {
	e := newBuiltinEnv(t)
	e.exec(`INSERT INTO cmdb_model_group (code, name, sort) VALUES ('compute', '我的计算', 5)`)
	e.exec(`INSERT INTO cmdb_model (code, name, category, builtin) VALUES
		('physical_server', '旧物理机', 'compute', true), ('cloud_host', '旧云主机', 'compute', true), ('cloud_account', '旧云账号', 'compute', true),
		('network_device', '旧网络设备', 'compute', true), ('component', '旧配件', 'compute', true),
		('domain', '我的域名', 'compute', false)`)
	e.exec(`INSERT INTO cmdb_model (code, name, category, builtin, delete_time) VALUES ('nic', '已删除的网卡', 'compute', true, now())`)
	e.exec(`INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, list_visible, sort) VALUES
		(gen_random_uuid(), 'physical_server', 'ip', '老的管理 IP', 'ip', true, NULL, true, 10),
		(gen_random_uuid(), 'cloud_host', 'provider', '云厂商', 'enum', true, '["aliyun","tencent","aws","huawei","other"]', true, 10),
		(gen_random_uuid(), 'cloud_account', 'provider', '云厂商', 'enum', true, '["aliyun","mine"]', true, 10),
		(gen_random_uuid(), 'network_device', 'device_type', '设备类型', 'enum', true, '["switch","router","firewall","load_balancer"]', true, 20),
		(gen_random_uuid(), 'domain', 'whois', 'WHOIS', 'string', false, NULL, true, 10)`)
	e.exec(`INSERT INTO cmdb_relation_type (code, name, forward_name, backward_name, src_model, dst_model, cardinality, on_delete) VALUES
		('uplink', '上联网络设备', '上联网络设备', '下联设备', '*', 'network_device', 'many_to_many', 'restrict'),
		('installed_component', '安装配件', '安装的配件', '安装于', '*', 'component', 'one_to_many', 'cascade_retire')`)
	e.exec(builtinSeed(t, "up"))

	if n := e.count(`SELECT count(*) FROM cmdb_model_group WHERE code = 'compute' AND name = '我的计算' AND NOT builtin`); n != 1 {
		t.Fatal("an existing group was overwritten")
	}
	if n := e.count(`SELECT count(*) FROM cmdb_model WHERE (code = 'physical_server' AND name = '旧物理机') OR (code = 'domain' AND name = '我的域名' AND NOT builtin)`); n != 2 {
		t.Fatal("an existing model was overwritten")
	}
	// 旧的内置模型：原字段不动，补上的字段非必填、不进列表；没有唯一规则与布局。
	if n := e.count(`SELECT count(*) FROM cmdb_model_field WHERE model_code = 'physical_server' AND code = 'ip' AND name = '老的管理 IP' AND required AND list_visible`); n != 1 {
		t.Fatal("an existing field was overwritten")
	}
	if added := e.count(`SELECT count(*) FROM cmdb_model_field WHERE model_code = 'physical_server' AND code <> 'ip'`); added < 20 {
		t.Fatalf("only %d fields were added to the existing built-in model", added)
	}
	if n := e.count(`SELECT count(*) FROM cmdb_model_field WHERE model_code IN ('physical_server', 'cloud_host', 'cloud_account') AND code NOT IN ('ip', 'provider') AND (required OR list_visible OR "unique")`); n != 0 {
		t.Fatalf("%d fields added to existing models are required / listed / unique", n)
	}
	if n := e.count(`SELECT (SELECT count(*) FROM cmdb_model_unique_rule WHERE model_code IN ('physical_server', 'cloud_host', 'cloud_account', 'domain', 'nic', 'network_device', 'component'))
		+ (SELECT count(*) FROM cmdb_model_view WHERE model_code IN ('physical_server', 'cloud_host', 'cloud_account', 'domain', 'nic', 'network_device', 'component'))`); n != 0 {
		t.Fatalf("%d unique rules / layouts were written for models that already existed", n)
	}
	// 用户自建的同编码模型、已删除的同编码模型、这份预置里没有的旧内置模型：不加字段。
	if n := e.count(`SELECT count(*) FROM cmdb_model_field WHERE model_code IN ('domain', 'nic', 'network_device', 'component')`); n != 2 {
		t.Fatalf("models the seed does not own have %d fields, want only the 2 that were there", n)
	}
	// 端点落在它们上面的关系类型不建；已存在的同编码关系类型不覆盖；其余照常。
	if n := e.count(`SELECT count(*) FROM cmdb_relation_type WHERE code IN ('domain_has_record', 'certificate_covers_domain', 'installed_nic')`); n != 0 {
		t.Fatalf("%d relation types were created on models the seed does not own", n)
	}
	if n := e.count(`SELECT count(*) FROM cmdb_relation_type WHERE (code = 'uplink' AND dst_model = 'network_device') OR (code = 'installed_component' AND dst_model = 'component')`); n != 2 {
		t.Fatal("an existing relation type was overwritten or removed")
	}
	if n := e.count(`SELECT count(*) FROM cmdb_relation_type WHERE code IN ('host_runs_vm', 'uplink_router', 'installed_gpu', 'record_resolves_to')`); n != 4 {
		t.Fatalf("%d of the 4 relation types on built-in models were created", n)
	}
	// 新建模型的布局不引用没建出来的关系类型，也不引用端点对不上的同编码旧关系类型。
	if n := e.count(`SELECT count(*) FROM cmdb_model_view v, jsonb_array_elements(v.sections) s
		WHERE s ->> 'type' = 'relation' AND NOT EXISTS (SELECT 1 FROM cmdb_relation_type t WHERE t.code = s ->> 'relationType')`); n != 0 {
		t.Fatalf("%d relation panels reference relation types that do not exist", n)
	}
	models := e.models
	for _, code := range []string{"switch", "router", "firewall", "virtual_machine", "gpu", "dns_record"} {
		sections, configured, err := models.GetView(context.Background(), code)
		if err != nil || !configured {
			t.Fatalf("%s: GetView() configured %v, err %v", code, configured, err)
		}
		if _, err := models.UpdateView(context.Background(), biz.Actor{}, code, sections); err != nil {
			t.Fatalf("%s: the seeded layout is not valid on an existing installation: %v", code, err)
		}
	}
	// 旧枚举：没改过的扩充并带上展示值，管理员改过的不动。
	if n := e.count(`SELECT count(*) FROM cmdb_model_field WHERE model_code = 'cloud_host' AND code = 'provider'
		AND enum_values ? 'azure' AND enum_values ? 'aliyun' AND enum_labels ->> 'aliyun' = '阿里云'`); n != 1 {
		t.Fatal("the untouched old enum was not extended")
	}
	if n := e.count(`SELECT count(*) FROM cmdb_model_field WHERE model_code = 'cloud_account' AND code = 'provider' AND enum_values = '["aliyun","mine"]'::jsonb`); n != 1 {
		t.Fatal("an enum the administrator had edited was changed")
	}
}

// 回退：没被使用的内置内容全部删除；有资源的模型、有关系实例的关系类型及其两端模型保留。回退后可以重新升级。
func TestIntegration_BuiltinModelsDown(t *testing.T) {
	e := newBuiltinEnv(t)
	up, down := builtinSeed(t, "up"), builtinSeed(t, "down")
	e.exec(up)
	host := e.create("physical_server", "host-01", map[string]any{"ip": "10.1.0.11"})
	vm := e.create("virtual_machine", "vm-01", map[string]any{"ip": "10.1.1.21"})
	e.link(host, "host_runs_vm", biz.DirectionOutgoing, vm)
	e.exec(down)
	if n := e.count(`SELECT count(*) FROM cmdb_model`); n != 2 {
		t.Fatalf("%d models left after down, want the 2 in use", n)
	}
	if n := e.count(`SELECT count(*) FROM cmdb_relation_type`); n != 1 {
		t.Fatalf("%d relation types left after down, want the 1 in use", n)
	}
	if n := e.count(`SELECT count(*) FROM cmdb_model_group`); n != 1 {
		t.Fatalf("%d groups left after down, want the 1 in use", n)
	}
	if n := e.count(`SELECT count(*) FROM cmdb_model_field WHERE model_code NOT IN ('physical_server', 'virtual_machine')`); n != 0 {
		t.Fatalf("%d orphan fields left after down", n)
	}
	// 清掉资源后再回退：什么都不剩；随后重新升级得到完整的内置内容（留给后面的用例一个带内置模型的库）。
	e.exec(`TRUNCATE TABLE cmdb_relation, cmdb_ci CASCADE`)
	e.exec(down)
	if n := e.count(`SELECT (SELECT count(*) FROM cmdb_model) + (SELECT count(*) FROM cmdb_model_field) + (SELECT count(*) FROM cmdb_relation_type)
		+ (SELECT count(*) FROM cmdb_model_unique_rule) + (SELECT count(*) FROM cmdb_model_view) + (SELECT count(*) FROM cmdb_model_group)`); n != 0 {
		t.Fatalf("%d rows left after a full down", n)
	}
	e.exec(up)
	if n := e.count(`SELECT count(*) FROM cmdb_model WHERE builtin`); n != len(builtinModelCodes) {
		t.Fatalf("%d built-in models after re-applying, want %d", n, len(builtinModelCodes))
	}
}
