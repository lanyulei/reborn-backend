-- 0098 资源管理的内置模型：分组、模型、字段、唯一规则、关系类型与详情页布局（开箱即用）。
--
-- 5 个分组、27 个模型：
--   计算：物理机、虚拟机
--   网络：交换机、路由器、防火墙、负载均衡
--   云资源：云账号、云主机、云数据库、云负载均衡、云硬盘、对象存储桶、专有网络、子网、弹性公网 IP、安全组、CDN 加速域名
--   配件：CPU、内存、硬盘、GPU、网卡、RAID 卡、电源
--   域名与证书：域名、解析记录、证书
--
-- 与代码的约定（改这里之前先核对）：
--   * 采集器固定写入 cloud_host / physical_server / virtual_machine 和关系 host_runs_vm（kit/cmdbcontract）；它们写的
--     属性在这里都有同名、同类型、同步可写（owner = both）的字段。
--   * 监控的拓扑缺省配置引用关系类型 host_runs_vm 与 uplink（上联交换机）。
--   * 告警关联资源缺省只匹配名为 ip 的属性：只有设备类模型（物理机、虚拟机、交换机、路由器、防火墙、负载均衡）用 ip 这个字段编码，
--     其它模型的地址类字段另起名字。
--   * 编码不带内置前缀：上面这些编码是跨模块约定，为保持一致全部模型都不加；内置与否看 builtin 列。
--
-- 只增不改，可重复执行，不影响已有数据：
--   * 分组、模型、关系类型按编码判断，已存在（含已删除的同编码）就不建、不覆盖。
--   * 字段只加到「内置且未删除」的模型上，同编码字段已存在就不加。同编码的模型是用户自建的：整个跳过。
--   * 模型此前就存在的（旧版本预置的物理机、虚拟机、云主机）：只补缺少的字段，一律非必填、不进列表；不建唯一规则、不写详情页布局
--     ——存量资源可能不满足新的必填 / 唯一要求，列表与详情的现有布局也不该被改动。
--   * 关系类型两端的模型须是内置且未删除的（通配一端除外），否则不建。
--   * 旧版本预置的 network_device / component 两个模型与 installed_component 关系类型不在这份预置里：存量库里的保持原样。
--   * 不预置任何资源、采集源或视图。

INSERT INTO cmdb_model_group (code, name, sort, builtin) VALUES
    ('compute', '计算', 10, true),
    ('network', '网络', 20, true),
    ('cloud', '云资源', 40, true),
    ('component', '配件', 50, true),
    ('domain', '域名与证书', 60, true)
ON CONFLICT (code) DO NOTHING;

-- 本次新建的模型：必填、进列表、唯一规则与详情页布局只对它们生效。
CREATE TEMP TABLE cmdb_seed_new_model (code varchar(64) PRIMARY KEY) ON COMMIT DROP;

WITH created AS (
    INSERT INTO cmdb_model (code, name, category, icon, description, builtin) VALUES
        ('physical_server', '物理机', 'compute', 'server', '机房里的物理服务器', true),
        ('virtual_machine', '虚拟机', 'compute', 'vm', '运行在物理机或虚拟化平台上的虚拟机', true),
        ('switch', '交换机', 'network', 'switch', '二层 / 三层交换机', true),
        ('router', '路由器', 'network', 'router', '路由器', true),
        ('firewall', '防火墙', 'network', 'firewall', '防火墙与其他网络安全设备', true),
        ('load_balancer', '负载均衡', 'network', 'balancer', '硬件或自建的负载均衡设备（云厂商的用「云负载均衡」）', true),
        ('cpu', 'CPU', 'component', 'chip', '安装在物理机上的 CPU', true),
        ('memory', '内存', 'component', 'chip', '安装在物理机上的内存条', true),
        ('disk', '硬盘', 'component', 'storage', '安装在物理机上的硬盘', true),
        ('gpu', 'GPU', 'component', 'chip', '安装在物理机上的 GPU / 加速卡', true),
        ('nic', '网卡', 'component', 'network', '安装在物理机上的网卡', true),
        ('raid_card', 'RAID 卡', 'component', 'chip', '安装在物理机上的 RAID 卡 / 阵列卡', true),
        ('power_supply', '电源', 'component', 'chip', '安装在物理机或网络设备上的电源模块', true),
        ('cloud_account', '云账号', 'cloud', 'key', '云厂商的账号：只登记账号本身，不保存访问密钥', true),
        ('cloud_host', '云主机', 'cloud', 'cloud-server', '云厂商的弹性计算实例', true),
        ('cloud_database', '云数据库', 'cloud', 'database', '云厂商托管的数据库与缓存实例（RDS、Redis、MongoDB 等）', true),
        ('cloud_lb', '云负载均衡', 'cloud', 'balancer', '云厂商的负载均衡实例', true),
        ('cloud_disk', '云硬盘', 'cloud', 'storage', '云厂商的块存储', true),
        ('cloud_bucket', '对象存储桶', 'cloud', 'cube', '云厂商的对象存储桶（OSS、COS、S3 等）', true),
        ('cloud_vpc', '专有网络', 'cloud', 'network', '云厂商的专有网络（VPC）', true),
        ('cloud_subnet', '子网', 'cloud', 'network', '专有网络下的子网（交换机）', true),
        ('cloud_eip', '弹性公网 IP', 'cloud', 'domain', '云厂商的弹性公网 IP', true),
        ('cloud_security_group', '安全组', 'cloud', 'firewall', '云厂商的安全组', true),
        ('cloud_cdn', 'CDN 加速域名', 'cloud', 'rocket', '云厂商的内容分发加速域名', true),
        ('domain', '域名', 'domain', 'domain', '注册的域名：资源名称填域名本身，如 example.com', true),
        ('dns_record', '解析记录', 'domain', 'tag', '域名下的一条 DNS 解析记录', true),
        ('certificate', '证书', 'domain', 'certificate', 'SSL / TLS 证书：只登记证书信息，不保存私钥', true)
    ON CONFLICT (code) DO NOTHING
    RETURNING code
)
INSERT INTO cmdb_seed_new_model (code) SELECT code FROM created;

-- 字段。required / list_visible 两列只对本次新建的模型按下表取值。
-- 物理机（physical_server）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('ip', '管理 IP', 'ip', false, NULL, NULL, NULL, 'both', true, 10, ''),
    ('hostname', '主机名', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 40, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 50, ''),
    ('uuid', '硬件 UUID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 60, ''),
    ('purpose', '用途', 'string', false, NULL, NULL, '{"maxLen":128}', 'manual', false, 70, ''),
    ('cpu_model', 'CPU 型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 80, ''),
    ('cpu_count', 'CPU 颗数', 'int', false, NULL, NULL, '{"min":1,"max":64}', 'both', false, 90, ''),
    ('cpu_cores', 'CPU 核数', 'int', false, NULL, NULL, '{"min":1,"max":1024}', 'both', true, 100, ''),
    ('memory_gb', '内存（GB）', 'int', false, NULL, NULL, '{"min":1}', 'both', true, 110, ''),
    ('disk_gb', '磁盘总容量（GB）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 120, ''),
    ('gpu_count', 'GPU 数量', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 130, ''),
    ('arch', 'CPU 架构', 'enum', false, '["x86_64","arm64","other"]', '{"arm64":"ARM64","other":"其他"}', NULL, 'both', false, 140, ''),
    ('form_factor', '机箱规格', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 150, '如 2U、4U、刀片'),
    ('os', '操作系统', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 160, ''),
    ('kernel', '内核版本', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 170, ''),
    ('bmc_ip', '带外管理 IP', 'ip', false, NULL, NULL, NULL, 'manual', false, 180, ''),
    ('mac', 'MAC 地址', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 190, ''),
    ('asset_no', '资产编号', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 200, ''),
    ('supplier', '供应商', 'string', false, NULL, NULL, '{"maxLen":128}', 'manual', false, 210, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 220, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 230, ''),
    ('idc', '机房', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 240, ''),
    ('rack', '机柜', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 250, ''),
    ('rack_unit', '机位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 260, '在机柜中的位置，如 12-13U'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 270, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'physical_server' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 虚拟机（virtual_machine）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('ip', 'IP', 'ip', false, NULL, NULL, NULL, 'both', true, 10, ''),
    ('hostname', '主机名', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 20, ''),
    ('os', '操作系统', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 30, ''),
    ('power_state', '电源状态', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', true, 40, 'on / off / suspended'),
    ('purpose', '用途', 'string', false, NULL, NULL, '{"maxLen":128}', 'manual', false, 50, ''),
    ('vcpu', 'vCPU', 'int', false, NULL, NULL, '{"min":1}', 'both', true, 60, ''),
    ('memory_gb', '内存（GB）', 'int', false, NULL, NULL, '{"min":1}', 'both', true, 70, ''),
    ('disk_gb', '磁盘总容量（GB）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 80, ''),
    ('platform', '虚拟化平台', 'enum', false, '["vmware","kvm","hyperv","xen","proxmox","openstack","other"]', '{"vmware":"VMware","kvm":"KVM","hyperv":"Hyper-V","xen":"Xen","proxmox":"Proxmox","openstack":"OpenStack","other":"其他"}', NULL, 'both', false, 90, ''),
    ('cluster', '所在集群', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 100, ''),
    ('instance_uuid', '实例 UUID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 110, ''),
    ('mac', 'MAC 地址', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 120, ''),
    ('template', '模板 / 镜像', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 130, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 140, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'virtual_machine' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 交换机（switch）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('ip', '管理 IP', 'ip', false, NULL, NULL, NULL, 'both', true, 10, ''),
    ('hostname', '设备名', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 40, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 50, ''),
    ('role', '网络层级', 'enum', false, '["core","aggregation","access","management","other"]', '{"core":"核心","aggregation":"汇聚","access":"接入","management":"管理","other":"其他"}', NULL, 'both', true, 60, ''),
    ('layer', '交换层级', 'enum', false, '["l2","l3"]', '{"l2":"二层","l3":"三层"}', NULL, 'both', false, 70, ''),
    ('port_count', '端口数', 'int', false, NULL, NULL, '{"min":0}', 'both', true, 80, ''),
    ('port_speed', '端口速率', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 90, '如 1G、10G、25G'),
    ('uplink_speed', '上联速率', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 100, '如 10G、40G、100G'),
    ('poe', '支持 PoE', 'bool', false, NULL, NULL, NULL, 'both', false, 110, ''),
    ('ha_mode', '高可用方式', 'enum', false, '["standalone","active_standby","active_active","stack","cluster","other"]', '{"standalone":"单机","active_standby":"主备","active_active":"双活","stack":"堆叠","cluster":"集群","other":"其他"}', NULL, 'both', false, 120, ''),
    ('os_version', '系统版本', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 130, ''),
    ('asset_no', '资产编号', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 140, ''),
    ('supplier', '供应商', 'string', false, NULL, NULL, '{"maxLen":128}', 'manual', false, 150, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 160, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 170, ''),
    ('idc', '机房', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 180, ''),
    ('rack', '机柜', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 190, ''),
    ('rack_unit', '机位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 200, '在机柜中的位置，如 12-13U'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 210, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'switch' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 路由器（router）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('ip', '管理 IP', 'ip', false, NULL, NULL, NULL, 'both', true, 10, ''),
    ('hostname', '设备名', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 40, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 50, ''),
    ('role', '用途', 'enum', false, '["core","edge","branch","other"]', '{"core":"核心","edge":"出口","branch":"分支","other":"其他"}', NULL, 'both', true, 60, ''),
    ('port_count', '端口数', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 70, ''),
    ('wan_bandwidth', '出口带宽', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', true, 80, '如 1G、500M'),
    ('isp', '接入线路', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 90, '如 电信、联通、BGP'),
    ('routing_protocols', '路由协议', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 100, '如 OSPF、BGP、静态'),
    ('ha_mode', '高可用方式', 'enum', false, '["standalone","active_standby","active_active","stack","cluster","other"]', '{"standalone":"单机","active_standby":"主备","active_active":"双活","stack":"堆叠","cluster":"集群","other":"其他"}', NULL, 'both', false, 110, ''),
    ('os_version', '系统版本', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 120, ''),
    ('asset_no', '资产编号', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 130, ''),
    ('supplier', '供应商', 'string', false, NULL, NULL, '{"maxLen":128}', 'manual', false, 140, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 150, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 160, ''),
    ('idc', '机房', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 170, ''),
    ('rack', '机柜', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 180, ''),
    ('rack_unit', '机位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 190, '在机柜中的位置，如 12-13U'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 200, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'router' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 防火墙（firewall）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('ip', '管理 IP', 'ip', false, NULL, NULL, NULL, 'both', true, 10, ''),
    ('hostname', '设备名', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 40, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 50, ''),
    ('fw_type', '设备类型', 'enum', false, '["firewall","ngfw","waf","ips","vpn","other"]', '{"firewall":"防火墙","ngfw":"下一代防火墙","waf":"Web 应用防火墙","ips":"入侵防御","vpn":"VPN 网关","other":"其他"}', NULL, 'both', true, 60, ''),
    ('port_count', '端口数', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 70, ''),
    ('throughput', '吞吐量', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', true, 80, '如 10Gbps'),
    ('max_sessions', '最大并发连接数', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 90, ''),
    ('ha_mode', '高可用方式', 'enum', false, '["standalone","active_standby","active_active","stack","cluster","other"]', '{"standalone":"单机","active_standby":"主备","active_active":"双活","stack":"堆叠","cluster":"集群","other":"其他"}', NULL, 'both', false, 100, ''),
    ('os_version', '系统版本', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 110, ''),
    ('signature_version', '特征库版本', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 120, ''),
    ('license_expire_at', '授权到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 130, ''),
    ('asset_no', '资产编号', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 140, ''),
    ('supplier', '供应商', 'string', false, NULL, NULL, '{"maxLen":128}', 'manual', false, 150, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 160, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 170, ''),
    ('idc', '机房', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 180, ''),
    ('rack', '机柜', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 190, ''),
    ('rack_unit', '机位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 200, '在机柜中的位置，如 12-13U'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 210, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'firewall' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 负载均衡（load_balancer）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('ip', '管理 IP', 'ip', false, NULL, NULL, NULL, 'both', true, 10, ''),
    ('hostname', '设备名', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 40, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 50, ''),
    ('lb_type', '类型', 'enum', false, '["hardware","software"]', '{"hardware":"硬件","software":"软件"}', NULL, 'both', true, 60, ''),
    ('vips', '虚拟服务地址', 'json', false, NULL, NULL, NULL, 'both', false, 70, '对外提供服务的 VIP 列表'),
    ('port_count', '端口数', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 80, ''),
    ('throughput', '吞吐量', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', true, 90, '如 10Gbps'),
    ('max_connections', '最大并发连接数', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 100, ''),
    ('ha_mode', '高可用方式', 'enum', false, '["standalone","active_standby","active_active","stack","cluster","other"]', '{"standalone":"单机","active_standby":"主备","active_active":"双活","stack":"堆叠","cluster":"集群","other":"其他"}', NULL, 'both', false, 110, ''),
    ('os_version', '系统版本', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 120, ''),
    ('license_expire_at', '授权到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 130, ''),
    ('asset_no', '资产编号', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 140, ''),
    ('supplier', '供应商', 'string', false, NULL, NULL, '{"maxLen":128}', 'manual', false, 150, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 160, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 170, ''),
    ('idc', '机房', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 180, ''),
    ('rack', '机柜', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 190, ''),
    ('rack_unit', '机位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 200, '在机柜中的位置，如 12-13U'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 210, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'load_balancer' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- CPU（cpu）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 10, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('part_no', '部件号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 30, ''),
    ('arch', 'CPU 架构', 'enum', false, '["x86_64","arm64","other"]', '{"arm64":"ARM64","other":"其他"}', NULL, 'both', false, 40, ''),
    ('cores', '核数', 'int', false, NULL, NULL, '{"min":1,"max":1024}', 'both', true, 50, ''),
    ('threads', '线程数', 'int', false, NULL, NULL, '{"min":1,"max":2048}', 'both', true, 60, ''),
    ('frequency_ghz', '主频（GHz）', 'float', false, NULL, NULL, '{"min":0}', 'both', false, 70, ''),
    ('cache_mb', '三级缓存（MB）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 80, ''),
    ('tdp_watt', '功耗（W）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 90, ''),
    ('slot', '槽位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 100, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 110, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 120, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 130, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cpu' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 内存（memory）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 10, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('part_no', '部件号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 40, ''),
    ('capacity_gb', '容量（GB）', 'int', false, NULL, NULL, '{"min":1}', 'both', true, 50, ''),
    ('mem_type', '内存类型', 'enum', false, '["ddr3","ddr4","ddr5","other"]', '{"ddr3":"DDR3","ddr4":"DDR4","ddr5":"DDR5","other":"其他"}', NULL, 'both', true, 60, ''),
    ('speed_mhz', '频率（MHz）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 70, ''),
    ('ecc', '支持 ECC', 'bool', false, NULL, NULL, NULL, 'both', false, 80, ''),
    ('slot', '槽位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 90, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 100, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 110, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 120, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'memory' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 硬盘（disk）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 10, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('part_no', '部件号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 40, ''),
    ('disk_type', '硬盘类型', 'enum', false, '["hdd","ssd","nvme","other"]', '{"hdd":"机械硬盘","ssd":"固态硬盘","nvme":"NVMe 固态硬盘","other":"其他"}', NULL, 'both', true, 50, ''),
    ('capacity_gb', '容量（GB）', 'int', false, NULL, NULL, '{"min":1}', 'both', true, 60, ''),
    ('interface', '接口类型', 'enum', false, '["sata","sas","nvme","other"]', '{"sata":"SATA","sas":"SAS","nvme":"NVMe","other":"其他"}', NULL, 'both', false, 70, ''),
    ('form_factor', '尺寸规格', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 80, '如 2.5 寸、3.5 寸、M.2、U.2'),
    ('rpm', '转速（RPM）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 90, '机械硬盘填写'),
    ('firmware', '固件版本', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 100, ''),
    ('slot', '槽位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 110, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 120, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 130, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 140, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'disk' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- GPU（gpu）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 10, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('part_no', '部件号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 40, ''),
    ('vram_gb', '显存（GB）', 'int', false, NULL, NULL, '{"min":1}', 'both', true, 50, ''),
    ('gpu_uuid', 'GPU UUID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 60, ''),
    ('interface', '接口类型', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 70, '如 PCIe 4.0 x16'),
    ('power_watt', '功耗（W）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 80, ''),
    ('firmware', '固件版本', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 90, ''),
    ('driver_version', '驱动版本', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 100, ''),
    ('slot', '槽位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 110, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 120, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 130, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 140, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'gpu' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 网卡（nic）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 10, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('part_no', '部件号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 40, ''),
    ('speed', '速率', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', true, 50, '如 1GE、10GE、25GE、100GE'),
    ('port_count', '端口数', 'int', false, NULL, NULL, '{"min":1}', 'both', true, 60, ''),
    ('port_type', '端口类型', 'enum', false, '["copper","fiber","other"]', '{"copper":"电口","fiber":"光口","other":"其他"}', NULL, 'both', false, 70, ''),
    ('mac', 'MAC 地址', 'string', false, NULL, NULL, '{"maxLen":255}', 'both', false, 80, '多个端口用逗号分隔'),
    ('firmware', '固件版本', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 90, ''),
    ('slot', '槽位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 100, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 110, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 120, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 130, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'nic' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- RAID 卡（raid_card）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 10, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('part_no', '部件号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 40, ''),
    ('raid_levels', '支持的 RAID 级别', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 50, '如 0、1、5、6、10'),
    ('cache_mb', '缓存（MB）', 'int', false, NULL, NULL, '{"min":0}', 'both', true, 60, ''),
    ('bbu', '带电池 / 电容保护', 'bool', false, NULL, NULL, NULL, 'both', false, 70, ''),
    ('port_count', '端口数', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 80, ''),
    ('interface', '接口类型', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 90, '如 SAS 12G'),
    ('firmware', '固件版本', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 100, ''),
    ('slot', '槽位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 110, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 120, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 130, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 140, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'raid_card' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 电源（power_supply）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('vendor', '厂商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 10, ''),
    ('model', '型号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('serial_number', '序列号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 30, ''),
    ('part_no', '部件号', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 40, ''),
    ('power_watt', '额定功率（W）', 'int', false, NULL, NULL, '{"min":1}', 'both', true, 50, ''),
    ('input_type', '输入类型', 'enum', false, '["ac","dc","hvdc"]', '{"ac":"交流","dc":"直流","hvdc":"高压直流"}', NULL, 'both', false, 60, ''),
    ('efficiency', '能效等级', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 70, '如 80 PLUS 铂金'),
    ('hot_swap', '支持热插拔', 'bool', false, NULL, NULL, NULL, 'both', false, 80, ''),
    ('slot', '槽位', 'string', false, NULL, NULL, '{"maxLen":32}', 'manual', false, 90, ''),
    ('purchase_at', '购买日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 100, ''),
    ('warranty_expire_at', '维保到期日期', 'datetime', false, NULL, NULL, NULL, 'manual', false, 110, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 120, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'power_supply' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 云账号（cloud_account）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('account_id', '账号 ID', 'string', true, NULL, NULL, '{"maxLen":128}', 'both', true, 20, ''),
    ('account_type', '账号类型', 'enum', false, '["master","member","sub","other"]', '{"master":"主账号","member":"成员账号","sub":"子账号","other":"其他"}', NULL, 'both', true, 30, ''),
    ('purpose', '用途', 'string', false, NULL, NULL, '{"maxLen":128}', 'manual', true, 40, ''),
    ('contact', '联系人', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 50, ''),
    ('cost_center', '成本中心', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', false, 60, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 70, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_account' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 云主机（cloud_host）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('instance_id', '实例 ID', 'string', true, NULL, NULL, '{"maxLen":128}', 'both', true, 20, '云厂商侧的资源标识'),
    ('account_id', '云账号 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 30, '资源所属的云账号'),
    ('region', '地域', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 40, ''),
    ('zone', '可用区', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 50, ''),
    ('hostname', '主机名', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 60, ''),
    ('power_state', '电源状态', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', true, 70, '云厂商返回的实例状态原文'),
    ('instance_type', '实例规格', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 80, ''),
    ('cpu_cores', 'CPU 核数', 'int', false, NULL, NULL, '{"min":1,"max":1024}', 'both', false, 90, ''),
    ('memory_gb', '内存（GB）', 'int', false, NULL, NULL, '{"min":1}', 'both', false, 100, ''),
    ('disk_gb', '磁盘总容量（GB）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 110, ''),
    ('gpu_spec', 'GPU 规格', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 120, ''),
    ('gpu_count', 'GPU 数量', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 130, ''),
    ('arch', 'CPU 架构', 'enum', false, '["x86_64","arm64","other"]', '{"arm64":"ARM64","other":"其他"}', NULL, 'both', false, 140, ''),
    ('os', '操作系统', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 150, ''),
    ('image', '镜像', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 160, ''),
    ('private_ip', '内网 IP', 'ip', false, NULL, NULL, NULL, 'both', true, 170, ''),
    ('public_ip', '公网 IP', 'ip', false, NULL, NULL, NULL, 'both', true, 180, ''),
    ('vpc_id', '专有网络 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 190, ''),
    ('subnet_id', '子网 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 200, ''),
    ('security_group_ids', '安全组 ID', 'string', false, NULL, NULL, '{"maxLen":512}', 'both', false, 210, '多个用逗号分隔'),
    ('bandwidth_mbps', '公网带宽（Mbps）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 220, ''),
    ('charge_type', '付费方式', 'enum', false, '["prepaid","postpaid","spot","other"]', '{"prepaid":"包年包月","postpaid":"按量付费","spot":"抢占式","other":"其他"}', NULL, 'both', false, 230, ''),
    ('created_at', '创建时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 240, ''),
    ('expire_at', '到期时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 250, ''),
    ('project', '所属项目', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 260, '云厂商侧的项目 / 资源组'),
    ('vendor_attrs', '厂商扩展属性', 'json', false, NULL, NULL, NULL, 'both', false, 270, '各云厂商专有的属性，原样保存'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 280, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_host' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 云数据库（cloud_database）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('instance_id', '实例 ID', 'string', true, NULL, NULL, '{"maxLen":128}', 'both', true, 20, '云厂商侧的资源标识'),
    ('account_id', '云账号 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 30, '资源所属的云账号'),
    ('region', '地域', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 40, ''),
    ('zone', '可用区', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 50, ''),
    ('db_type', '数据库类型', 'enum', true, '["mysql","postgresql","sqlserver","mariadb","oracle","mongodb","redis","elasticsearch","clickhouse","other"]', '{"mysql":"MySQL","postgresql":"PostgreSQL","sqlserver":"SQL Server","mariadb":"MariaDB","oracle":"Oracle","mongodb":"MongoDB","redis":"Redis","elasticsearch":"Elasticsearch","clickhouse":"ClickHouse","other":"其他"}', NULL, 'both', true, 60, ''),
    ('engine_version', '版本', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', true, 70, ''),
    ('run_state', '运行状态', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', true, 80, '云厂商返回的实例状态原文'),
    ('arch_type', '部署架构', 'enum', false, '["standalone","ha","cluster","readonly","serverless","other"]', '{"standalone":"单节点","ha":"高可用","cluster":"集群","readonly":"只读实例","serverless":"Serverless","other":"其他"}', NULL, 'both', false, 90, ''),
    ('instance_type', '实例规格', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 100, ''),
    ('cpu_cores', 'CPU 核数', 'int', false, NULL, NULL, '{"min":1,"max":1024}', 'both', false, 110, ''),
    ('memory_gb', '内存（GB）', 'int', false, NULL, NULL, '{"min":1}', 'both', false, 120, ''),
    ('storage_gb', '存储空间（GB）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 130, ''),
    ('storage_type', '存储类型', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 140, ''),
    ('max_connections', '最大连接数', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 150, ''),
    ('iops', 'IOPS', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 160, ''),
    ('endpoint', '内网连接地址', 'string', false, NULL, NULL, '{"maxLen":255}', 'both', true, 170, ''),
    ('port', '端口', 'int', false, NULL, NULL, '{"min":1,"max":65535}', 'both', false, 180, ''),
    ('public_endpoint', '外网连接地址', 'string', false, NULL, NULL, '{"maxLen":255}', 'both', false, 190, ''),
    ('vpc_id', '专有网络 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 200, ''),
    ('subnet_id', '子网 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 210, ''),
    ('backup_retention_days', '备份保留天数', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 220, ''),
    ('charge_type', '付费方式', 'enum', false, '["prepaid","postpaid","spot","other"]', '{"prepaid":"包年包月","postpaid":"按量付费","spot":"抢占式","other":"其他"}', NULL, 'both', false, 230, ''),
    ('created_at', '创建时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 240, ''),
    ('expire_at', '到期时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 250, ''),
    ('project', '所属项目', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 260, '云厂商侧的项目 / 资源组'),
    ('vendor_attrs', '厂商扩展属性', 'json', false, NULL, NULL, NULL, 'both', false, 270, '各云厂商专有的属性，原样保存'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 280, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_database' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 云负载均衡（cloud_lb）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('instance_id', '实例 ID', 'string', true, NULL, NULL, '{"maxLen":128}', 'both', true, 20, '云厂商侧的资源标识'),
    ('account_id', '云账号 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 30, '资源所属的云账号'),
    ('region', '地域', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 40, ''),
    ('zone', '可用区', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 50, ''),
    ('lb_type', '类型', 'enum', false, '["clb","alb","nlb","gwlb","other"]', '{"clb":"传统型","alb":"应用型","nlb":"网络型","gwlb":"网关型","other":"其他"}', NULL, 'both', true, 60, ''),
    ('network_type', '网络类型', 'enum', false, '["internet","intranet"]', '{"internet":"公网","intranet":"内网"}', NULL, 'both', true, 70, ''),
    ('run_state', '运行状态', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 80, '云厂商返回的实例状态原文'),
    ('address', '服务地址', 'string', false, NULL, NULL, '{"maxLen":255}', 'both', true, 90, 'IP 或域名'),
    ('spec', '规格', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 100, ''),
    ('bandwidth_mbps', '带宽（Mbps）', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 110, ''),
    ('vpc_id', '专有网络 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 120, ''),
    ('subnet_id', '子网 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 130, ''),
    ('listeners', '监听', 'json', false, NULL, NULL, NULL, 'both', false, 140, '协议、端口与转发规则'),
    ('charge_type', '付费方式', 'enum', false, '["prepaid","postpaid","spot","other"]', '{"prepaid":"包年包月","postpaid":"按量付费","spot":"抢占式","other":"其他"}', NULL, 'both', false, 150, ''),
    ('created_at', '创建时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 160, ''),
    ('expire_at', '到期时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 170, ''),
    ('project', '所属项目', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 180, '云厂商侧的项目 / 资源组'),
    ('vendor_attrs', '厂商扩展属性', 'json', false, NULL, NULL, NULL, 'both', false, 190, '各云厂商专有的属性，原样保存'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 200, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_lb' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 云硬盘（cloud_disk）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('instance_id', '实例 ID', 'string', true, NULL, NULL, '{"maxLen":128}', 'both', true, 20, '云厂商侧的资源标识'),
    ('account_id', '云账号 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 30, '资源所属的云账号'),
    ('region', '地域', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 40, ''),
    ('zone', '可用区', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 50, ''),
    ('disk_type', '用途', 'enum', false, '["system","data"]', '{"system":"系统盘","data":"数据盘"}', NULL, 'both', true, 60, ''),
    ('category', '云盘类型', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 70, '如 ESSD、SSD、高效云盘'),
    ('size_gb', '容量（GB）', 'int', false, NULL, NULL, '{"min":0}', 'both', true, 80, ''),
    ('run_state', '状态', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 90, '云厂商返回的状态原文'),
    ('attached_instance_id', '挂载的实例 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 100, ''),
    ('device', '设备名', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 110, ''),
    ('iops', 'IOPS', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 120, ''),
    ('encrypted', '是否加密', 'bool', false, NULL, NULL, NULL, 'both', false, 130, ''),
    ('delete_with_instance', '随实例释放', 'bool', false, NULL, NULL, NULL, 'both', false, 140, ''),
    ('charge_type', '付费方式', 'enum', false, '["prepaid","postpaid","spot","other"]', '{"prepaid":"包年包月","postpaid":"按量付费","spot":"抢占式","other":"其他"}', NULL, 'both', false, 150, ''),
    ('created_at', '创建时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 160, ''),
    ('expire_at', '到期时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 170, ''),
    ('project', '所属项目', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 180, '云厂商侧的项目 / 资源组'),
    ('vendor_attrs', '厂商扩展属性', 'json', false, NULL, NULL, NULL, 'both', false, 190, '各云厂商专有的属性，原样保存'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 200, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_disk' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 对象存储桶（cloud_bucket）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('instance_id', '桶名称', 'string', true, NULL, NULL, '{"maxLen":128}', 'both', true, 20, '云厂商侧的资源标识'),
    ('account_id', '云账号 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 30, '资源所属的云账号'),
    ('region', '地域', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 40, ''),
    ('storage_class', '存储类型', 'enum', false, '["standard","ia","archive","cold_archive","other"]', '{"standard":"标准","ia":"低频","archive":"归档","cold_archive":"深度归档","other":"其他"}', NULL, 'both', true, 50, ''),
    ('acl', '读写权限', 'enum', false, '["private","public_read","public_read_write"]', '{"private":"私有","public_read":"公共读","public_read_write":"公共读写"}', NULL, 'both', true, 60, ''),
    ('endpoint', '内网访问域名', 'string', false, NULL, NULL, '{"maxLen":255}', 'both', false, 70, ''),
    ('public_endpoint', '外网访问域名', 'string', false, NULL, NULL, '{"maxLen":255}', 'both', false, 80, ''),
    ('versioning', '版本控制', 'bool', false, NULL, NULL, NULL, 'both', false, 90, ''),
    ('encrypted', '服务端加密', 'bool', false, NULL, NULL, NULL, 'both', false, 100, ''),
    ('size_gb', '已用容量（GB）', 'float', false, NULL, NULL, '{"min":0}', 'both', true, 110, ''),
    ('object_count', '对象数量', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 120, ''),
    ('created_at', '创建时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 130, ''),
    ('project', '所属项目', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 140, '云厂商侧的项目 / 资源组'),
    ('vendor_attrs', '厂商扩展属性', 'json', false, NULL, NULL, NULL, 'both', false, 150, '各云厂商专有的属性，原样保存'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 160, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_bucket' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 专有网络（cloud_vpc）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('instance_id', '实例 ID', 'string', true, NULL, NULL, '{"maxLen":128}', 'both', true, 20, '云厂商侧的资源标识'),
    ('account_id', '云账号 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 30, '资源所属的云账号'),
    ('region', '地域', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 40, ''),
    ('cidr', 'IPv4 网段', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 50, ''),
    ('ipv6_cidr', 'IPv6 网段', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 60, ''),
    ('is_default', '默认网络', 'bool', false, NULL, NULL, NULL, 'both', false, 70, ''),
    ('run_state', '状态', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 80, '云厂商返回的状态原文'),
    ('created_at', '创建时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 90, ''),
    ('project', '所属项目', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 100, '云厂商侧的项目 / 资源组'),
    ('vendor_attrs', '厂商扩展属性', 'json', false, NULL, NULL, NULL, 'both', false, 110, '各云厂商专有的属性，原样保存'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 120, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_vpc' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 子网（cloud_subnet）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('instance_id', '实例 ID', 'string', true, NULL, NULL, '{"maxLen":128}', 'both', true, 20, '云厂商侧的资源标识'),
    ('account_id', '云账号 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 30, '资源所属的云账号'),
    ('region', '地域', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 40, ''),
    ('zone', '可用区', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 50, ''),
    ('vpc_id', '专有网络 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 60, ''),
    ('cidr', 'IPv4 网段', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 70, ''),
    ('ipv6_cidr', 'IPv6 网段', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 80, ''),
    ('available_ips', '可用 IP 数', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 90, ''),
    ('is_default', '默认子网', 'bool', false, NULL, NULL, NULL, 'both', false, 100, ''),
    ('created_at', '创建时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 110, ''),
    ('project', '所属项目', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 120, '云厂商侧的项目 / 资源组'),
    ('vendor_attrs', '厂商扩展属性', 'json', false, NULL, NULL, NULL, 'both', false, 130, '各云厂商专有的属性，原样保存'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 140, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_subnet' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 弹性公网 IP（cloud_eip）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('instance_id', '实例 ID', 'string', true, NULL, NULL, '{"maxLen":128}', 'both', false, 20, '云厂商侧的资源标识'),
    ('account_id', '云账号 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 30, '资源所属的云账号'),
    ('region', '地域', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 40, ''),
    ('ip_address', 'IP 地址', 'ip', false, NULL, NULL, NULL, 'both', true, 50, ''),
    ('bandwidth_mbps', '带宽（Mbps）', 'int', false, NULL, NULL, '{"min":0}', 'both', true, 60, ''),
    ('isp', '线路', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 70, '如 BGP、电信、联通'),
    ('internet_charge_type', '流量计费方式', 'enum', false, '["bandwidth","traffic","other"]', '{"bandwidth":"按带宽","traffic":"按流量","other":"其他"}', NULL, 'both', false, 80, ''),
    ('bound_instance_type', '绑定的资源类型', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 90, ''),
    ('bound_instance_id', '绑定的资源 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 100, ''),
    ('run_state', '状态', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 110, '云厂商返回的状态原文'),
    ('charge_type', '付费方式', 'enum', false, '["prepaid","postpaid","spot","other"]', '{"prepaid":"包年包月","postpaid":"按量付费","spot":"抢占式","other":"其他"}', NULL, 'both', false, 120, ''),
    ('created_at', '创建时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 130, ''),
    ('expire_at', '到期时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 140, ''),
    ('project', '所属项目', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 150, '云厂商侧的项目 / 资源组'),
    ('vendor_attrs', '厂商扩展属性', 'json', false, NULL, NULL, NULL, 'both', false, 160, '各云厂商专有的属性，原样保存'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 170, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_eip' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 安全组（cloud_security_group）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('instance_id', '实例 ID', 'string', true, NULL, NULL, '{"maxLen":128}', 'both', true, 20, '云厂商侧的资源标识'),
    ('account_id', '云账号 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 30, '资源所属的云账号'),
    ('region', '地域', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 40, ''),
    ('vpc_id', '专有网络 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 50, ''),
    ('rule_count', '规则数', 'int', false, NULL, NULL, '{"min":0}', 'both', true, 60, ''),
    ('ingress_rules', '入方向规则', 'json', false, NULL, NULL, NULL, 'both', false, 70, ''),
    ('egress_rules', '出方向规则', 'json', false, NULL, NULL, NULL, 'both', false, 80, ''),
    ('created_at', '创建时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 90, ''),
    ('project', '所属项目', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 100, '云厂商侧的项目 / 资源组'),
    ('vendor_attrs', '厂商扩展属性', 'json', false, NULL, NULL, NULL, 'both', false, 110, '各云厂商专有的属性，原样保存'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 120, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_security_group' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- CDN 加速域名（cloud_cdn）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('provider', '云厂商', 'enum', true, '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]', '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}', NULL, 'both', true, 10, ''),
    ('instance_id', '加速域名', 'string', true, NULL, NULL, '{"maxLen":255}', 'both', true, 20, '云厂商侧的资源标识，即加速域名本身'),
    ('account_id', '云账号 ID', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 30, '资源所属的云账号'),
    ('cname', 'CNAME', 'string', false, NULL, NULL, '{"maxLen":255}', 'both', true, 40, ''),
    ('business_type', '业务类型', 'enum', false, '["web","download","video","live","dynamic","other"]', '{"web":"网页小文件","download":"大文件下载","video":"音视频点播","live":"直播","dynamic":"全站加速","other":"其他"}', NULL, 'both', true, 50, ''),
    ('area', '加速区域', 'enum', false, '["mainland","overseas","global"]', '{"mainland":"中国内地","overseas":"海外","global":"全球"}', NULL, 'both', false, 60, ''),
    ('run_state', '状态', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', false, 70, '云厂商返回的状态原文'),
    ('origin_type', '源站类型', 'enum', false, '["ip","domain","bucket","other"]', '{"ip":"IP","domain":"域名","bucket":"对象存储","other":"其他"}', NULL, 'both', false, 80, ''),
    ('origin', '源站地址', 'string', false, NULL, NULL, '{"maxLen":512}', 'both', true, 90, '多个用逗号分隔'),
    ('https_enabled', '已开启 HTTPS', 'bool', false, NULL, NULL, NULL, 'both', false, 100, ''),
    ('charge_type', '付费方式', 'enum', false, '["prepaid","postpaid","spot","other"]', '{"prepaid":"包年包月","postpaid":"按量付费","spot":"抢占式","other":"其他"}', NULL, 'both', false, 110, ''),
    ('created_at', '创建时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 120, ''),
    ('project', '所属项目', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 130, '云厂商侧的项目 / 资源组'),
    ('vendor_attrs', '厂商扩展属性', 'json', false, NULL, NULL, NULL, 'both', false, 140, '各云厂商专有的属性，原样保存'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 150, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'cloud_cdn' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 域名（domain）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('registrar', '注册商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 10, ''),
    ('registrant', '持有者', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 20, '域名注册主体'),
    ('registered_at', '注册时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 30, ''),
    ('expire_at', '到期时间', 'datetime', false, NULL, NULL, NULL, 'both', true, 40, ''),
    ('auto_renew', '自动续费', 'bool', false, NULL, NULL, NULL, 'both', false, 50, ''),
    ('dns_provider', 'DNS 服务商', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 60, ''),
    ('name_servers', 'DNS 服务器', 'json', false, NULL, NULL, NULL, 'both', false, 70, ''),
    ('icp_no', '备案号', 'string', false, NULL, NULL, '{"maxLen":64}', 'manual', true, 80, ''),
    ('icp_status', '备案状态', 'enum', false, '["none","pending","done","not_required"]', '{"none":"未备案","pending":"备案中","done":"已备案","not_required":"无需备案"}', NULL, 'manual', true, 90, ''),
    ('purpose', '用途', 'string', false, NULL, NULL, '{"maxLen":128}', 'manual', false, 100, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 110, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'domain' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 解析记录（dns_record）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('fqdn', '完整域名', 'string', false, NULL, NULL, '{"maxLen":255}', 'both', true, 10, '如 www.example.com'),
    ('rr', '主机记录', 'string', true, NULL, NULL, '{"maxLen":255}', 'both', true, 20, '如 www、@、*'),
    ('record_type', '记录类型', 'enum', true, '["A","AAAA","CNAME","MX","TXT","NS","SRV","CAA","other"]', '{"other":"其他"}', NULL, 'both', true, 30, ''),
    ('value', '记录值', 'string', true, NULL, NULL, '{"maxLen":1024}', 'both', true, 40, ''),
    ('line', '解析线路', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 50, '如 默认、电信、境外'),
    ('ttl', 'TTL（秒）', 'int', false, NULL, NULL, '{"min":1}', 'both', false, 60, ''),
    ('priority', 'MX 优先级', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 70, ''),
    ('enabled', '已启用', 'bool', false, NULL, NULL, NULL, 'both', false, 80, ''),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 90, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'dns_record' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 证书（certificate）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('common_name', '通用名称', 'string', true, NULL, NULL, '{"maxLen":255}', 'both', true, 10, '证书的 CN，如 *.example.com'),
    ('sans', '备用名称', 'json', false, NULL, NULL, NULL, 'both', false, 20, '证书的 SAN 列表'),
    ('cert_type', '证书类型', 'enum', false, '["dv","ov","ev","self_signed","internal_ca","other"]', '{"dv":"DV","ov":"OV","ev":"EV","self_signed":"自签名","internal_ca":"内部 CA","other":"其他"}', NULL, 'both', true, 30, ''),
    ('issuer', '颁发机构', 'string', false, NULL, NULL, '{"maxLen":255}', 'both', true, 40, ''),
    ('algorithm', '密钥算法', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 50, '如 RSA 2048、ECC 256'),
    ('wildcard', '通配符证书', 'bool', false, NULL, NULL, NULL, 'both', false, 60, ''),
    ('valid_from', '生效时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 70, ''),
    ('valid_to', '到期时间', 'datetime', false, NULL, NULL, NULL, 'both', true, 80, ''),
    ('auto_renew', '自动续期', 'bool', false, NULL, NULL, NULL, 'both', false, 90, ''),
    ('serial_number', '证书序列号', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 100, ''),
    ('fingerprint', 'SHA-256 指纹', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 110, ''),
    ('issue_platform', '签发 / 托管平台', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 120, '如 阿里云、Let''s Encrypt'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 130, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'certificate' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 旧版本预置的云厂商枚举：仍是当初预置的取值（管理员没有改过）时扩充为新的取值；展示值只在没有配置过时写入。
UPDATE cmdb_model_field SET enum_values = '["aliyun","tencent","huawei","aws","azure","gcp","volcengine","baidu","ucloud","other"]'::jsonb, enum_labels = COALESCE(enum_labels, '{"aliyun":"阿里云","tencent":"腾讯云","huawei":"华为云","aws":"AWS","azure":"Azure","gcp":"Google Cloud","volcengine":"火山引擎","baidu":"百度智能云","ucloud":"UCloud","other":"其他"}'::jsonb), update_time = now()
 WHERE model_code = 'cloud_host' AND code = 'provider' AND type = 'enum' AND NOT deprecated AND enum_values = '["aliyun","tencent","aws","huawei","other"]'::jsonb;

-- 唯一规则（只给本次新建的模型；它们还没有资源，不需要补算唯一键）。任一字段为空的资源不受规则约束。
INSERT INTO cmdb_model_unique_rule (id, model_code, name, field_codes)
SELECT gen_random_uuid(), n.code, v.name, v.field_codes
  FROM (VALUES
    ('physical_server', '管理 IP', ARRAY['ip']::text[]),
    ('physical_server', '序列号', ARRAY['serial_number']::text[]),
    ('switch', '管理 IP', ARRAY['ip']::text[]),
    ('switch', '序列号', ARRAY['serial_number']::text[]),
    ('router', '管理 IP', ARRAY['ip']::text[]),
    ('router', '序列号', ARRAY['serial_number']::text[]),
    ('firewall', '管理 IP', ARRAY['ip']::text[]),
    ('firewall', '序列号', ARRAY['serial_number']::text[]),
    ('load_balancer', '管理 IP', ARRAY['ip']::text[]),
    ('load_balancer', '序列号', ARRAY['serial_number']::text[]),
    ('memory', '序列号', ARRAY['serial_number']::text[]),
    ('disk', '序列号', ARRAY['serial_number']::text[]),
    ('gpu', '序列号', ARRAY['serial_number']::text[]),
    ('nic', '序列号', ARRAY['serial_number']::text[]),
    ('raid_card', '序列号', ARRAY['serial_number']::text[]),
    ('power_supply', '序列号', ARRAY['serial_number']::text[]),
    ('cloud_account', '云厂商 + 账号 ID', ARRAY['account_id', 'provider']::text[]),
    ('cloud_host', '云厂商 + 实例 ID', ARRAY['instance_id', 'provider']::text[]),
    ('cloud_database', '云厂商 + 实例 ID', ARRAY['instance_id', 'provider']::text[]),
    ('cloud_lb', '云厂商 + 实例 ID', ARRAY['instance_id', 'provider']::text[]),
    ('cloud_disk', '云厂商 + 实例 ID', ARRAY['instance_id', 'provider']::text[]),
    ('cloud_bucket', '云厂商 + 桶名称', ARRAY['instance_id', 'provider']::text[]),
    ('cloud_vpc', '云厂商 + 实例 ID', ARRAY['instance_id', 'provider']::text[]),
    ('cloud_subnet', '云厂商 + 实例 ID', ARRAY['instance_id', 'provider']::text[]),
    ('cloud_eip', '云厂商 + 实例 ID', ARRAY['instance_id', 'provider']::text[]),
    ('cloud_security_group', '云厂商 + 实例 ID', ARRAY['instance_id', 'provider']::text[]),
    ('cloud_cdn', '云厂商 + 加速域名', ARRAY['instance_id', 'provider']::text[]),
    ('certificate', 'SHA-256 指纹', ARRAY['fingerprint']::text[])
  ) AS v(model_code, name, field_codes)
  JOIN cmdb_seed_new_model n ON n.code = v.model_code;

-- 字段上的 unique 是派生标记（= 被任一唯一规则引用）。
UPDATE cmdb_model_field f SET "unique" = true
  FROM cmdb_model_unique_rule r
  JOIN cmdb_seed_new_model n ON n.code = r.model_code
 WHERE f.model_code = r.model_code AND f.code = ANY (r.field_codes) AND NOT f."unique";

-- 关系类型（有向 src → dst；* 表示任意模型）。
INSERT INTO cmdb_relation_type (code, name, forward_name, backward_name, src_model, dst_model, cardinality, on_delete, description)
SELECT v.code, v.name, v.forward_name, v.backward_name, v.src_model, v.dst_model, v.cardinality, v.on_delete, v.description
  FROM (VALUES
    ('host_runs_vm', '物理机运行虚拟机', '运行的虚拟机', '所在物理机', 'physical_server', 'virtual_machine', 'one_to_many', 'restrict', '一台物理机运行多台虚拟机'),
    ('uplink', '上联交换机', '上联交换机', '下联设备', '*', 'switch', 'many_to_many', 'restrict', '主机或网络设备接入的交换机'),
    ('uplink_router', '上联路由器', '上联路由器', '下联设备', '*', 'router', 'many_to_many', 'restrict', '交换机、防火墙等设备上联的路由器'),
    ('uplink_firewall', '上联防火墙', '上联防火墙', '下联设备', '*', 'firewall', 'many_to_many', 'restrict', '交换机、路由器、负载均衡等设备上联的防火墙'),
    ('load_balancer_backend', '负载均衡后端', '后端主机', '所属负载均衡', 'load_balancer', '*', 'many_to_many', 'restrict', '负载均衡设备转发到的后端主机'),
    ('installed_cpu', '安装 CPU', '安装的 CPU', '安装于', '*', 'cpu', 'one_to_many', 'cascade_retire', 'CPU 安装在设备上；设备退役时随之退役'),
    ('installed_memory', '安装内存', '安装的内存', '安装于', '*', 'memory', 'one_to_many', 'cascade_retire', '内存安装在设备上；设备退役时随之退役'),
    ('installed_disk', '安装硬盘', '安装的硬盘', '安装于', '*', 'disk', 'one_to_many', 'cascade_retire', '硬盘安装在设备上；设备退役时随之退役'),
    ('installed_gpu', '安装 GPU', '安装的 GPU', '安装于', '*', 'gpu', 'one_to_many', 'cascade_retire', 'GPU 安装在设备上；设备退役时随之退役'),
    ('installed_nic', '安装网卡', '安装的网卡', '安装于', '*', 'nic', 'one_to_many', 'cascade_retire', '网卡安装在设备上；设备退役时随之退役'),
    ('installed_raid_card', '安装 RAID 卡', '安装的 RAID 卡', '安装于', '*', 'raid_card', 'one_to_many', 'cascade_retire', 'RAID 卡安装在设备上；设备退役时随之退役'),
    ('installed_power_supply', '安装电源', '安装的电源', '安装于', '*', 'power_supply', 'one_to_many', 'cascade_retire', '电源安装在设备上；设备退役时随之退役'),
    ('vpc_has_subnet', '专有网络包含子网', '子网', '所属专有网络', 'cloud_vpc', 'cloud_subnet', 'one_to_many', 'restrict', '一个专有网络下有多个子网'),
    ('subnet_has_host', '子网内的云主机', '云主机', '所在子网', 'cloud_subnet', 'cloud_host', 'many_to_many', 'restrict', '云主机的网卡所在的子网'),
    ('host_attaches_disk', '云主机挂载云硬盘', '挂载的云硬盘', '挂载到', 'cloud_host', 'cloud_disk', 'one_to_many', 'restrict', '一块云硬盘同一时间只挂载到一台云主机'),
    ('host_binds_eip', '云主机绑定弹性公网 IP', '绑定的弹性公网 IP', '绑定到云主机', 'cloud_host', 'cloud_eip', 'one_to_many', 'restrict', '一个弹性公网 IP 同一时间只绑定一台云主机'),
    ('lb_binds_eip', '云负载均衡绑定弹性公网 IP', '绑定的弹性公网 IP', '绑定到云负载均衡', 'cloud_lb', 'cloud_eip', 'one_to_many', 'restrict', '一个弹性公网 IP 同一时间只绑定一个云负载均衡'),
    ('security_group_applies', '安全组关联云主机', '关联的云主机', '安全组', 'cloud_security_group', 'cloud_host', 'many_to_many', 'restrict', '安全组与云主机多对多关联'),
    ('lb_backend', '云负载均衡后端', '后端云主机', '所属云负载均衡', 'cloud_lb', 'cloud_host', 'many_to_many', 'restrict', '云负载均衡转发到的后端云主机'),
    ('domain_has_record', '域名包含解析记录', '解析记录', '所属域名', 'domain', 'dns_record', 'one_to_many', 'cascade_retire', '域名下的解析记录；域名退役时解析记录随之退役'),
    ('record_resolves_to', '解析到', '解析到', '指向它的解析记录', 'dns_record', '*', 'many_to_many', 'restrict', '解析记录指向的负载均衡、主机、弹性公网 IP、CDN 等'),
    ('certificate_covers_domain', '证书保护域名', '保护的域名', '使用的证书', 'certificate', 'domain', 'many_to_many', 'restrict', '证书覆盖的域名'),
    ('certificate_deployed_on', '证书部署位置', '部署在', '部署的证书', 'certificate', '*', 'many_to_many', 'restrict', '证书部署在负载均衡、CDN 或主机上')
  ) AS v(code, name, forward_name, backward_name, src_model, dst_model, cardinality, on_delete, description)
 WHERE (v.src_model = '*' OR EXISTS (SELECT 1 FROM cmdb_model m WHERE m.code = v.src_model AND m.builtin AND m.delete_time IS NULL))
   AND (v.dst_model = '*' OR EXISTS (SELECT 1 FROM cmdb_model m WHERE m.code = v.dst_model AND m.builtin AND m.delete_time IS NULL))
ON CONFLICT (code) DO NOTHING;

-- 详情页布局（只给本次新建的模型）：属性按小标题分组；关联面板只列与该模型相关的关系方向，且关系类型此刻确实存在、
-- 这一端确实适用于该模型（存量库里可能有同编码、两端不同的旧关系类型）。
-- 之后新建的关系类型不会自动出现在这些模型的详情页里，需要在「详情布局」里加上（与任何配置过布局的模型一样）。
INSERT INTO cmdb_model_view (model_code, sections)
SELECT n.code, (SELECT COALESCE(jsonb_agg(s.item ORDER BY s.ord), '[]'::jsonb)
                  FROM jsonb_array_elements(v.sections::jsonb) WITH ORDINALITY AS s(item, ord)
                 WHERE s.item ->> 'type' <> 'relation'
                    OR EXISTS (SELECT 1 FROM cmdb_relation_type t WHERE t.code = s.item ->> 'relationType' AND t.delete_time IS NULL
                                  AND CASE s.item ->> 'direction' WHEN 'outgoing' THEN t.src_model ELSE t.dst_model END IN ('*', n.code)))
  FROM (VALUES
    ('physical_server', '[{"type":"attrs","title":"基本信息","fields":["ip","hostname","serial_number","vendor","model","uuid","purpose"]},{"type":"attrs","title":"硬件规格","fields":["cpu_model","cpu_count","cpu_cores","memory_gb","disk_gb","gpu_count","arch","form_factor"]},{"type":"attrs","title":"系统与网络","fields":["os","kernel","bmc_ip","mac"]},{"type":"attrs","title":"资产信息","fields":["asset_no","supplier","purchase_at","warranty_expire_at","idc","rack","rack_unit","remark"]},{"type":"relation","relationType":"host_runs_vm","direction":"outgoing"},{"type":"relation","relationType":"uplink","direction":"outgoing"},{"type":"relation","relationType":"load_balancer_backend","direction":"incoming"},{"type":"relation","relationType":"installed_cpu","direction":"outgoing"},{"type":"relation","relationType":"installed_memory","direction":"outgoing"},{"type":"relation","relationType":"installed_disk","direction":"outgoing"},{"type":"relation","relationType":"installed_gpu","direction":"outgoing"},{"type":"relation","relationType":"installed_nic","direction":"outgoing"},{"type":"relation","relationType":"installed_raid_card","direction":"outgoing"},{"type":"relation","relationType":"installed_power_supply","direction":"outgoing"},{"type":"relation","relationType":"record_resolves_to","direction":"incoming"},{"type":"relation","relationType":"certificate_deployed_on","direction":"incoming"}]'),
    ('virtual_machine', '[{"type":"attrs","title":"基本信息","fields":["ip","hostname","os","power_state","purpose"]},{"type":"attrs","title":"规格","fields":["vcpu","memory_gb","disk_gb"]},{"type":"attrs","title":"虚拟化","fields":["platform","cluster","instance_uuid","mac","template","remark"]},{"type":"relation","relationType":"host_runs_vm","direction":"incoming"},{"type":"relation","relationType":"uplink","direction":"outgoing"},{"type":"relation","relationType":"load_balancer_backend","direction":"incoming"},{"type":"relation","relationType":"record_resolves_to","direction":"incoming"},{"type":"relation","relationType":"certificate_deployed_on","direction":"incoming"}]'),
    ('switch', '[{"type":"attrs","title":"基本信息","fields":["ip","hostname","vendor","model","serial_number","role"]},{"type":"attrs","title":"规格与系统","fields":["layer","port_count","port_speed","uplink_speed","poe","ha_mode","os_version"]},{"type":"attrs","title":"资产信息","fields":["asset_no","supplier","purchase_at","warranty_expire_at","idc","rack","rack_unit","remark"]},{"type":"relation","relationType":"uplink","direction":"outgoing"},{"type":"relation","relationType":"uplink","direction":"incoming"},{"type":"relation","relationType":"uplink_router","direction":"outgoing"},{"type":"relation","relationType":"uplink_firewall","direction":"outgoing"},{"type":"relation","relationType":"installed_power_supply","direction":"outgoing"}]'),
    ('router', '[{"type":"attrs","title":"基本信息","fields":["ip","hostname","vendor","model","serial_number","role"]},{"type":"attrs","title":"规格与系统","fields":["port_count","wan_bandwidth","isp","routing_protocols","ha_mode","os_version"]},{"type":"attrs","title":"资产信息","fields":["asset_no","supplier","purchase_at","warranty_expire_at","idc","rack","rack_unit","remark"]},{"type":"relation","relationType":"uplink","direction":"outgoing"},{"type":"relation","relationType":"uplink_router","direction":"incoming"},{"type":"relation","relationType":"uplink_firewall","direction":"outgoing"},{"type":"relation","relationType":"installed_power_supply","direction":"outgoing"}]'),
    ('firewall', '[{"type":"attrs","title":"基本信息","fields":["ip","hostname","vendor","model","serial_number","fw_type"]},{"type":"attrs","title":"规格与系统","fields":["port_count","throughput","max_sessions","ha_mode","os_version","signature_version","license_expire_at"]},{"type":"attrs","title":"资产信息","fields":["asset_no","supplier","purchase_at","warranty_expire_at","idc","rack","rack_unit","remark"]},{"type":"relation","relationType":"uplink","direction":"outgoing"},{"type":"relation","relationType":"uplink_router","direction":"outgoing"},{"type":"relation","relationType":"uplink_firewall","direction":"incoming"},{"type":"relation","relationType":"installed_power_supply","direction":"outgoing"}]'),
    ('load_balancer', '[{"type":"attrs","title":"基本信息","fields":["ip","hostname","vendor","model","serial_number","lb_type"]},{"type":"attrs","title":"规格与系统","fields":["vips","port_count","throughput","max_connections","ha_mode","os_version","license_expire_at"]},{"type":"attrs","title":"资产信息","fields":["asset_no","supplier","purchase_at","warranty_expire_at","idc","rack","rack_unit","remark"]},{"type":"relation","relationType":"uplink","direction":"outgoing"},{"type":"relation","relationType":"uplink_router","direction":"outgoing"},{"type":"relation","relationType":"uplink_firewall","direction":"outgoing"},{"type":"relation","relationType":"load_balancer_backend","direction":"outgoing"},{"type":"relation","relationType":"installed_power_supply","direction":"outgoing"},{"type":"relation","relationType":"record_resolves_to","direction":"incoming"},{"type":"relation","relationType":"certificate_deployed_on","direction":"incoming"}]'),
    ('cpu', '[{"type":"attrs","title":"基本信息","fields":["vendor","model","part_no","arch","cores","threads","frequency_ghz","cache_mb","tdp_watt"]},{"type":"attrs","title":"资产信息","fields":["slot","purchase_at","warranty_expire_at","remark"]},{"type":"relation","relationType":"installed_cpu","direction":"incoming"}]'),
    ('memory', '[{"type":"attrs","title":"基本信息","fields":["vendor","model","serial_number","part_no","capacity_gb","mem_type","speed_mhz","ecc"]},{"type":"attrs","title":"资产信息","fields":["slot","purchase_at","warranty_expire_at","remark"]},{"type":"relation","relationType":"installed_memory","direction":"incoming"}]'),
    ('disk', '[{"type":"attrs","title":"基本信息","fields":["vendor","model","serial_number","part_no","disk_type","capacity_gb","interface","form_factor","rpm","firmware"]},{"type":"attrs","title":"资产信息","fields":["slot","purchase_at","warranty_expire_at","remark"]},{"type":"relation","relationType":"installed_disk","direction":"incoming"}]'),
    ('gpu', '[{"type":"attrs","title":"基本信息","fields":["vendor","model","serial_number","part_no","vram_gb","gpu_uuid","interface","power_watt","firmware","driver_version"]},{"type":"attrs","title":"资产信息","fields":["slot","purchase_at","warranty_expire_at","remark"]},{"type":"relation","relationType":"installed_gpu","direction":"incoming"}]'),
    ('nic', '[{"type":"attrs","title":"基本信息","fields":["vendor","model","serial_number","part_no","speed","port_count","port_type","mac","firmware"]},{"type":"attrs","title":"资产信息","fields":["slot","purchase_at","warranty_expire_at","remark"]},{"type":"relation","relationType":"installed_nic","direction":"incoming"}]'),
    ('raid_card', '[{"type":"attrs","title":"基本信息","fields":["vendor","model","serial_number","part_no","raid_levels","cache_mb","bbu","port_count","interface","firmware"]},{"type":"attrs","title":"资产信息","fields":["slot","purchase_at","warranty_expire_at","remark"]},{"type":"relation","relationType":"installed_raid_card","direction":"incoming"}]'),
    ('power_supply', '[{"type":"attrs","title":"基本信息","fields":["vendor","model","serial_number","part_no","power_watt","input_type","efficiency","hot_swap"]},{"type":"attrs","title":"资产信息","fields":["slot","purchase_at","warranty_expire_at","remark"]},{"type":"relation","relationType":"installed_power_supply","direction":"incoming"}]'),
    ('cloud_account', '[{"type":"attrs","title":"基本信息","fields":["provider","account_id","account_type","purpose","contact","cost_center","remark"]}]'),
    ('cloud_host', '[{"type":"attrs","title":"基本信息","fields":["provider","instance_id","account_id","region","zone","hostname","power_state"]},{"type":"attrs","title":"规格","fields":["instance_type","cpu_cores","memory_gb","disk_gb","gpu_spec","gpu_count","arch","os","image"]},{"type":"attrs","title":"网络","fields":["private_ip","public_ip","vpc_id","subnet_id","security_group_ids","bandwidth_mbps"]},{"type":"attrs","title":"计费与其他","fields":["charge_type","created_at","expire_at","project","vendor_attrs","remark"]},{"type":"relation","relationType":"subnet_has_host","direction":"incoming"},{"type":"relation","relationType":"host_attaches_disk","direction":"outgoing"},{"type":"relation","relationType":"host_binds_eip","direction":"outgoing"},{"type":"relation","relationType":"security_group_applies","direction":"incoming"},{"type":"relation","relationType":"lb_backend","direction":"incoming"},{"type":"relation","relationType":"record_resolves_to","direction":"incoming"},{"type":"relation","relationType":"certificate_deployed_on","direction":"incoming"}]'),
    ('cloud_database', '[{"type":"attrs","title":"基本信息","fields":["provider","instance_id","account_id","region","zone","db_type","engine_version","run_state"]},{"type":"attrs","title":"规格","fields":["arch_type","instance_type","cpu_cores","memory_gb","storage_gb","storage_type","max_connections","iops"]},{"type":"attrs","title":"连接与网络","fields":["endpoint","port","public_endpoint","vpc_id","subnet_id","backup_retention_days"]},{"type":"attrs","title":"计费与其他","fields":["charge_type","created_at","expire_at","project","vendor_attrs","remark"]}]'),
    ('cloud_lb', '[{"type":"attrs","title":"基本信息","fields":["provider","instance_id","account_id","region","zone","lb_type","network_type","run_state"]},{"type":"attrs","title":"规格与网络","fields":["address","spec","bandwidth_mbps","vpc_id","subnet_id","listeners"]},{"type":"attrs","title":"计费与其他","fields":["charge_type","created_at","expire_at","project","vendor_attrs","remark"]},{"type":"relation","relationType":"lb_binds_eip","direction":"outgoing"},{"type":"relation","relationType":"lb_backend","direction":"outgoing"},{"type":"relation","relationType":"record_resolves_to","direction":"incoming"},{"type":"relation","relationType":"certificate_deployed_on","direction":"incoming"}]'),
    ('cloud_disk', '[{"type":"attrs","title":"基本信息","fields":["provider","instance_id","account_id","region","zone","disk_type","category","size_gb","run_state"]},{"type":"attrs","title":"挂载与性能","fields":["attached_instance_id","device","iops","encrypted","delete_with_instance"]},{"type":"attrs","title":"计费与其他","fields":["charge_type","created_at","expire_at","project","vendor_attrs","remark"]},{"type":"relation","relationType":"host_attaches_disk","direction":"incoming"}]'),
    ('cloud_bucket', '[{"type":"attrs","title":"基本信息","fields":["provider","instance_id","account_id","region","storage_class","acl"]},{"type":"attrs","title":"访问与用量","fields":["endpoint","public_endpoint","versioning","encrypted","size_gb","object_count"]},{"type":"attrs","title":"计费与其他","fields":["created_at","project","vendor_attrs","remark"]},{"type":"relation","relationType":"record_resolves_to","direction":"incoming"}]'),
    ('cloud_vpc', '[{"type":"attrs","title":"基本信息","fields":["provider","instance_id","account_id","region","cidr","ipv6_cidr","is_default","run_state"]},{"type":"attrs","title":"计费与其他","fields":["created_at","project","vendor_attrs","remark"]},{"type":"relation","relationType":"vpc_has_subnet","direction":"outgoing"}]'),
    ('cloud_subnet', '[{"type":"attrs","title":"基本信息","fields":["provider","instance_id","account_id","region","zone","vpc_id","cidr","ipv6_cidr","available_ips","is_default"]},{"type":"attrs","title":"计费与其他","fields":["created_at","project","vendor_attrs","remark"]},{"type":"relation","relationType":"vpc_has_subnet","direction":"incoming"},{"type":"relation","relationType":"subnet_has_host","direction":"outgoing"}]'),
    ('cloud_eip', '[{"type":"attrs","title":"基本信息","fields":["provider","instance_id","account_id","region","ip_address","bandwidth_mbps","isp","internet_charge_type","bound_instance_type","bound_instance_id","run_state"]},{"type":"attrs","title":"计费与其他","fields":["charge_type","created_at","expire_at","project","vendor_attrs","remark"]},{"type":"relation","relationType":"host_binds_eip","direction":"incoming"},{"type":"relation","relationType":"lb_binds_eip","direction":"incoming"},{"type":"relation","relationType":"record_resolves_to","direction":"incoming"}]'),
    ('cloud_security_group', '[{"type":"attrs","title":"基本信息","fields":["provider","instance_id","account_id","region","vpc_id","rule_count"]},{"type":"attrs","title":"规则","fields":["ingress_rules","egress_rules"]},{"type":"attrs","title":"计费与其他","fields":["created_at","project","vendor_attrs","remark"]},{"type":"relation","relationType":"security_group_applies","direction":"outgoing"}]'),
    ('cloud_cdn', '[{"type":"attrs","title":"基本信息","fields":["provider","instance_id","account_id","cname","business_type","area","run_state"]},{"type":"attrs","title":"源站与安全","fields":["origin_type","origin","https_enabled"]},{"type":"attrs","title":"计费与其他","fields":["charge_type","created_at","project","vendor_attrs","remark"]},{"type":"relation","relationType":"record_resolves_to","direction":"incoming"},{"type":"relation","relationType":"certificate_deployed_on","direction":"incoming"}]'),
    ('domain', '[{"type":"attrs","title":"注册信息","fields":["registrar","registrant","registered_at","expire_at","auto_renew"]},{"type":"attrs","title":"解析与备案","fields":["dns_provider","name_servers","icp_no","icp_status","purpose","remark"]},{"type":"relation","relationType":"domain_has_record","direction":"outgoing"},{"type":"relation","relationType":"certificate_covers_domain","direction":"incoming"}]'),
    ('dns_record', '[{"type":"attrs","title":"记录","fields":["fqdn","rr","record_type","value","line","ttl","priority","enabled","remark"]},{"type":"relation","relationType":"domain_has_record","direction":"incoming"},{"type":"relation","relationType":"record_resolves_to","direction":"outgoing"}]'),
    ('certificate', '[{"type":"attrs","title":"证书信息","fields":["common_name","sans","cert_type","issuer","algorithm","wildcard"]},{"type":"attrs","title":"有效期与标识","fields":["valid_from","valid_to","auto_renew","serial_number","fingerprint","issue_platform","remark"]},{"type":"relation","relationType":"certificate_covers_domain","direction":"outgoing"},{"type":"relation","relationType":"certificate_deployed_on","direction":"outgoing"}]')
  ) AS v(model_code, sections)
  JOIN cmdb_seed_new_model n ON n.code = v.model_code
ON CONFLICT (model_code) DO NOTHING;
