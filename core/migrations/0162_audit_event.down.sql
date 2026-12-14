-- 0162 回退：菜单码改回去，摘掉触发器，把新版本写进 audit_event 的四类记录搬回旧表，再删掉 audit_event。
-- 有损：旧表没有对应位置的内容（登录名快照、来源 IP；值班 / 插件 / 账号绑定记录的请求 ID）与其它模块
-- （如 system：用户、角色、授权变更）的记录随表一起删除。

UPDATE system_grant g
SET resource_code = 'telemetry.audit'
WHERE g.resource_type = 'menu'
  AND g.resource_code = 'audit.telemetry'
  AND NOT EXISTS (
      SELECT 1 FROM system_grant x
      WHERE x.role_id = g.role_id AND x.resource_type = 'menu' AND x.resource_code = 'telemetry.audit'
  );
DELETE FROM system_grant WHERE resource_type = 'menu' AND resource_code = 'audit.telemetry';

DROP TRIGGER IF EXISTS trg_audit_event_forward ON cmdb_schema_audit;
DROP TRIGGER IF EXISTS trg_audit_event_forward ON plugin_audit;
DROP TRIGGER IF EXISTS trg_audit_event_forward ON oncall_change_log;
DROP TRIGGER IF EXISTS trg_audit_event_forward ON cicd_identity_log;
DROP FUNCTION IF EXISTS audit_event_forward();
DROP FUNCTION IF EXISTS audit_event_from_cmdb_schema_audit(cmdb_schema_audit);
DROP FUNCTION IF EXISTS audit_event_from_plugin_audit(plugin_audit);
DROP FUNCTION IF EXISTS audit_event_from_oncall_change_log(oncall_change_log);
DROP FUNCTION IF EXISTS audit_event_from_cicd_identity_log(cicd_identity_log);

-- 搬回旧表：只搬旧表里没有的（按主键），格式不符合旧表约束的行跳过（WHERE 里逐项把关）。
INSERT INTO cmdb_schema_audit (id, target_type, target_code, target_name, model_code, action, diff, operator, request_id, create_time)
SELECT e.id, left(e.object_type, 16), left(e.object_id, 160), left(e.object_name, 128), left(e.scope, 64), left(e.action, 16),
       e.detail, coalesce(e.operator_id::text, e.operator_name), e.request_id, e.create_time
FROM audit_event e
WHERE e.module = 'cmdb'
ON CONFLICT (id) DO NOTHING;

INSERT INTO plugin_audit (id, bundle_id, group_code, bundle_name, action, detail, operator, create_time)
SELECT e.id, e.object_id::uuid, left(e.scope, 32), left(e.object_name, 64), e.action, e.detail, e.operator_id, e.create_time
FROM audit_event e
WHERE e.module = 'plugin'
  AND e.object_id ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
  AND e.action IN ('create', 'upgrade', 'update', 'enable', 'disable', 'restart', 'delete')
ON CONFLICT (id) DO NOTHING;

INSERT INTO oncall_change_log (id, group_id, schedule_id, action, summary, detail, create_time, create_user)
SELECT e.id, e.scope::uuid, CASE WHEN e.object_type = 'schedule' THEN e.object_id::uuid END, left(e.action, 32),
       left(e.summary, 255), e.detail, e.create_time, e.operator_id
FROM audit_event e
WHERE e.module = 'oncall'
  AND e.scope ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
  AND e.object_id ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
ON CONFLICT (id) DO NOTHING;

INSERT INTO cicd_identity_log (id, source_id, login, external_id, action, user_id, prev_user_id, actor, create_time)
SELECT e.id, e.scope::uuid, e.object_id, left(e.detail ->> 'external_id', 64), e.action,
       (e.detail ->> 'user_id')::uuid, (e.detail ->> 'prev_user_id')::uuid, e.operator_id, e.create_time
FROM audit_event e
WHERE e.module = 'cicd'
  AND e.object_type = 'identity'
  AND e.scope ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
  AND e.action IN ('bind', 'verify', 'takeover', 'unbind', 'release')
ON CONFLICT (id) DO NOTHING;

COMMENT ON TABLE cmdb_schema_audit IS 'CMDB 模型变更审计：分组 / 模型 / 字段 / 关系类型的增删改，append-only';
COMMENT ON TABLE plugin_audit IS '插件包操作审计（只增不改）：谁在什么时候对哪个包做了什么';
COMMENT ON TABLE oncall_change_log IS '值班变更记录（append-only 审计）：成员、值班表、替班、公共地址的变更';
COMMENT ON TABLE cicd_identity_log IS '代码平台账号绑定的变更记录（只增）';

DROP TABLE IF EXISTS audit_event;
