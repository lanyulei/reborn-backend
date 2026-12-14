-- 0179 容器平台接入 CMDB：分组「容器平台」、模型 container_cluster（容器集群）/ container_node（容器节点）、
-- 关系类型 cluster_has_node（集群 → 节点，集群退役时节点级联退役）与两张详情布局。
--
-- 数据来自提供方为 container 的采集源：控制面（core）每个同步周期把容器管理里登记的集群与各集群的节点列表做成
-- 一份快照写入 cmdb_sync_push，同步服务按推送型采集源的路径消费（kit/cmdbcontract.ProviderContainer）。
-- 与 0098 同一套口径：已存在的同编码分组 / 模型 / 字段 / 关系类型一律不动；必填、进列表、唯一规则与布局只对
-- 本次新建的模型生效。

INSERT INTO cmdb_model_group (code, name, sort, builtin) VALUES ('container', '容器平台', 45, true)
ON CONFLICT (code) DO NOTHING;

CREATE TEMP TABLE cmdb_seed_new_model (code varchar(64) PRIMARY KEY) ON COMMIT DROP;

WITH created AS (
    INSERT INTO cmdb_model (code, name, category, icon, description, builtin) VALUES
        ('container_cluster', '容器集群', 'container', 'cube', '容器管理里登记的 Kubernetes 集群', true),
        ('container_node', '容器节点', 'container', 'server', 'Kubernetes 集群的节点', true)
    ON CONFLICT (code) DO NOTHING
    RETURNING code
)
INSERT INTO cmdb_seed_new_model (code) SELECT code FROM created;

-- 容器集群（container_cluster）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('cluster_id', '集群 ID', 'string', true, NULL, NULL, '{"maxLen":64}', 'both', false, 10, '容器管理里的集群 ID'),
    ('cluster_name', '集群标识', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 20, '容器管理里的集群名称（指标标签 cluster 的取值）'),
    ('access_mode', '接入方式', 'enum', false, '["agent","direct"]', '{"agent":"Agent","direct":"直连"}', NULL, 'both', true, 30, ''),
    ('api_server', 'API Server 地址', 'string', false, NULL, NULL, '{"maxLen":512}', 'both', false, 40, '直连方式才有'),
    ('k8s_version', 'Kubernetes 版本', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', true, 50, ''),
    ('status', '连接状态', 'enum', false, '["online","offline","unknown"]', '{"online":"在线","offline":"不可达","unknown":"未知"}', NULL, 'both', true, 60, '最近一次同步时容器管理探测到的状态'),
    ('node_total', '节点数', 'int', false, NULL, NULL, '{"min":0}', 'both', true, 70, ''),
    ('node_ready', '就绪节点数', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 80, ''),
    ('description', '说明', 'string', false, NULL, NULL, '{"maxLen":255}', 'both', false, 90, '容器管理里填写的集群说明'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 100, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'container_cluster' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 容器节点（container_node）
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, v.code, v.name, v.type, v.required AND n.code IS NOT NULL, v.enum_values::jsonb, v.enum_labels::jsonb, v.rule::jsonb,
       v.owner, v.list_visible AND n.code IS NOT NULL, v.sort, v.description
  FROM (VALUES
    ('cluster_id', '集群 ID', 'string', true, NULL, NULL, '{"maxLen":64}', 'both', false, 10, '容器管理里的集群 ID'),
    ('cluster_name', '集群标识', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', true, 20, ''),
    ('node_name', '节点名', 'string', true, NULL, NULL, '{"maxLen":253}', 'both', false, 30, 'Kubernetes 里的节点名'),
    ('internal_ip', '内网 IP', 'ip', false, NULL, NULL, NULL, 'both', true, 40, '节点的第一个内网地址；资源管理按它对应主机'),
    ('roles', '角色', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', true, 50, 'node-role.kubernetes.io 标签，多个用逗号分隔'),
    ('status', '状态', 'enum', false, '["ready","not_ready","unknown"]', '{"ready":"就绪","not_ready":"未就绪","unknown":"未知"}', NULL, 'both', true, 60, ''),
    ('schedulable', '可调度', 'bool', false, NULL, NULL, NULL, 'both', false, 70, '未被 cordon'),
    ('kubelet_version', 'kubelet 版本', 'string', false, NULL, NULL, '{"maxLen":32}', 'both', true, 80, ''),
    ('container_runtime', '容器运行时', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 90, ''),
    ('os', '操作系统', 'string', false, NULL, NULL, '{"maxLen":128}', 'both', false, 100, ''),
    ('kernel', '内核版本', 'string', false, NULL, NULL, '{"maxLen":64}', 'both', false, 110, ''),
    ('arch', 'CPU 架构', 'enum', false, '["x86_64","arm64","other"]', '{"arm64":"ARM64","other":"其他"}', NULL, 'both', false, 120, ''),
    ('cpu_cores', 'CPU 核数', 'int', false, NULL, NULL, '{"min":0}', 'both', true, 130, '可分配量，不足一核按一核计'),
    ('memory_gb', '内存（GB）', 'int', false, NULL, NULL, '{"min":0}', 'both', true, 140, '可分配量'),
    ('pod_capacity', 'Pod 容量', 'int', false, NULL, NULL, '{"min":0}', 'both', false, 150, '可分配的 Pod 数'),
    ('taints', '污点', 'string', false, NULL, NULL, '{"maxLen":512}', 'both', false, 160, '多个用逗号分隔'),
    ('created_at', '加入时间', 'datetime', false, NULL, NULL, NULL, 'both', false, 170, '节点对象的创建时间'),
    ('remark', '备注', 'string', false, NULL, NULL, '{"maxLen":512}', 'manual', false, 180, '')
  ) AS v(code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
  JOIN cmdb_model m ON m.code = 'container_node' AND m.builtin AND m.delete_time IS NULL
  LEFT JOIN cmdb_seed_new_model n ON n.code = m.code
 WHERE NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = v.code);

-- 唯一规则（只给本次新建的模型）。
INSERT INTO cmdb_model_unique_rule (id, model_code, name, field_codes)
SELECT gen_random_uuid(), n.code, v.name, v.field_codes
  FROM (VALUES
    ('container_cluster', '集群 ID', ARRAY['cluster_id']::text[]),
    ('container_node', '集群 + 节点名', ARRAY['cluster_id', 'node_name']::text[])
  ) AS v(model_code, name, field_codes)
  JOIN cmdb_seed_new_model n ON n.code = v.model_code;

UPDATE cmdb_model_field f SET "unique" = true
  FROM cmdb_model_unique_rule r
  JOIN cmdb_seed_new_model n ON n.code = r.model_code
 WHERE f.model_code = r.model_code AND f.code = ANY (r.field_codes) AND NOT f."unique";

-- 关系类型：集群 → 节点；集群退役时节点随之退役。
INSERT INTO cmdb_relation_type (code, name, forward_name, backward_name, src_model, dst_model, cardinality, on_delete, description)
SELECT 'cluster_has_node', '容器集群包含节点', '节点', '所属集群', 'container_cluster', 'container_node', 'one_to_many', 'cascade_retire', '集群下的节点；集群退役时节点随之退役'
 WHERE EXISTS (SELECT 1 FROM cmdb_model m WHERE m.code = 'container_cluster' AND m.builtin AND m.delete_time IS NULL)
   AND EXISTS (SELECT 1 FROM cmdb_model m WHERE m.code = 'container_node' AND m.builtin AND m.delete_time IS NULL)
ON CONFLICT (code) DO NOTHING;

-- 详情布局（只给本次新建的模型；关联面板只在关系类型此刻确实存在时保留）。
INSERT INTO cmdb_model_view (model_code, sections)
SELECT n.code, (SELECT COALESCE(jsonb_agg(s.item ORDER BY s.ord), '[]'::jsonb)
                  FROM jsonb_array_elements(v.sections::jsonb) WITH ORDINALITY AS s(item, ord)
                 WHERE s.item ->> 'type' <> 'relation'
                    OR EXISTS (SELECT 1 FROM cmdb_relation_type t WHERE t.code = s.item ->> 'relationType' AND t.delete_time IS NULL
                                  AND CASE s.item ->> 'direction' WHEN 'outgoing' THEN t.src_model ELSE t.dst_model END IN ('*', n.code)))
  FROM (VALUES
    ('container_cluster', '[{"type":"attrs","title":"基本信息","fields":["cluster_id","cluster_name","access_mode","api_server","k8s_version","status"]},{"type":"attrs","title":"规模","fields":["node_total","node_ready"]},{"type":"attrs","title":"其他","fields":["description","remark"]},{"type":"relation","relationType":"cluster_has_node","direction":"outgoing"}]'),
    ('container_node', '[{"type":"attrs","title":"基本信息","fields":["cluster_name","cluster_id","node_name","internal_ip","roles","status","schedulable"]},{"type":"attrs","title":"系统","fields":["kubelet_version","container_runtime","os","kernel","arch"]},{"type":"attrs","title":"资源","fields":["cpu_cores","memory_gb","pod_capacity","taints"]},{"type":"attrs","title":"其他","fields":["created_at","remark"]},{"type":"relation","relationType":"cluster_has_node","direction":"incoming"}]')
  ) AS v(model_code, sections)
  JOIN cmdb_seed_new_model n ON n.code = v.model_code
ON CONFLICT (model_code) DO NOTHING;
