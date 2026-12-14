-- 0162 统一的变更记录表 audit_event：各模块「谁在什么时候对哪个对象做了什么、改了哪些内容」落到同一张表，
-- 由审计中心的「变更记录」页统一检索。此前每个模块各建各的留痕表（资源模型变更 cmdb_schema_audit、插件
-- plugin_audit、值班 oncall_change_log、代码平台账号绑定 cicd_identity_log），列名、操作人的存法、是否带
-- 请求 ID 各不相同，新模块要留痕就得再建一张表、再写一套查询与清理。写入口是 kit/auditevent。
--
-- 量很大或结构专用的记录不并进来，仍用各自的表：接口操作日志、登录日志、资源实例变更历史、容器操作审计、
-- 日志链路查询审计。
--
-- 这次迁移做四件事：
--   1) 建表；
--   2) 把四张旧表里已有的记录复制进来（记录 ID 不变，可重复执行）；
--   3) 给四张旧表挂「写入即转写」的触发器：发布顺序是先迁移、后更新 core，迁移完成到 core 换成新版本之间
--      （以及程序回退到旧版本之后）旧版本仍往旧表写，这些记录由触发器同步进 audit_event，不会漏。
--      新版本只读写 audit_event，不再碰旧表；旧表本次不删，留到以后的版本清理；
--   4) 「查询审计」页面归到审计中心：菜单码 telemetry.audit 改为 audit.telemetry，已有角色授权原样改写
--      （接口权限码不变）。
--
-- 幂等：建表 / 建索引带 IF NOT EXISTS，复制按主键跳过已存在的行，函数与触发器先删后建。

-- 1) 建表 ------------------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS audit_event (
    id            uuid         PRIMARY KEY,
    create_time   timestamptz  NOT NULL DEFAULT now(),
    module        varchar(32)  NOT NULL,
    object_type   varchar(32)  NOT NULL,
    object_id     varchar(255) NOT NULL,
    object_name   varchar(255) NOT NULL DEFAULT '',
    scope         varchar(255) NOT NULL DEFAULT '',
    action        varchar(64)  NOT NULL,
    summary       varchar(500) NOT NULL DEFAULT '',
    detail        jsonb        NOT NULL DEFAULT '{}',
    operator_id   uuid         NULL,
    operator_name varchar(64)  NOT NULL DEFAULT '',
    client_ip     varchar(64)  NOT NULL DEFAULT '',
    request_id    varchar(64)  NOT NULL DEFAULT ''
);

COMMENT ON TABLE audit_event IS '变更记录（只增不改）：各模块对配置类对象的增删改，由 kit/auditevent 写入，审计中心统一检索；保留期见 data.audit_retention.config_change';
COMMENT ON COLUMN audit_event.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN audit_event.create_time IS '发生时间（数据库时钟）';
COMMENT ON COLUMN audit_event.module IS '模块码，如 system / cmdb / plugin / oncall / cicd（清单见 core/internal/biz/audit_modules.go）';
COMMENT ON COLUMN audit_event.object_type IS '对象类型码，由模块声明，如 user / role / model / bundle';
COMMENT ON COLUMN audit_event.object_id IS '对象标识：主键或业务编码';
COMMENT ON COLUMN audit_event.object_name IS '对象名称（当时的快照，对象删除后仍可读）';
COMMENT ON COLUMN audit_event.scope IS '对象所属的上一级，用于按范围筛选：如值班记录所属的值班组 ID、模型字段所属的模型编码、插件所属的分组';
COMMENT ON COLUMN audit_event.action IS '动作码，由模块声明，如 create / update / delete / grant';
COMMENT ON COLUMN audit_event.summary IS '一句话描述';
COMMENT ON COLUMN audit_event.detail IS '变更明细（JSON 对象）：改动前后的内容通常是 {"before": {...}, "after": {...}}，只含变化的键；凭据类字段已打码';
COMMENT ON COLUMN audit_event.operator_id IS '操作人用户 ID；后台任务为 NULL';
COMMENT ON COLUMN audit_event.operator_name IS '操作人登录名（当时的快照）';
COMMENT ON COLUMN audit_event.client_ip IS '来源 IP';
COMMENT ON COLUMN audit_event.request_id IS '请求 ID：等于那次调用在 system_operation_log 里的日志 ID；后台任务为空或任务标识';

CREATE INDEX IF NOT EXISTS ix_audit_event_time ON audit_event (create_time DESC, id DESC);
CREATE INDEX IF NOT EXISTS ix_audit_event_module_time ON audit_event (module, create_time DESC, id DESC);
CREATE INDEX IF NOT EXISTS ix_audit_event_object ON audit_event (module, object_id, create_time DESC);
CREATE INDEX IF NOT EXISTS ix_audit_event_scope ON audit_event (module, scope, create_time DESC) WHERE scope <> '';
CREATE INDEX IF NOT EXISTS ix_audit_event_operator ON audit_event (operator_id, create_time DESC) WHERE operator_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_audit_event_request ON audit_event (request_id) WHERE request_id <> '';

-- 与旧表的授权口径一致：cmdb_schema_audit 原先授给 cmdb_core_role，cicd_identity_log 授给 cicd_core_role。
GRANT SELECT, INSERT, DELETE ON audit_event TO cmdb_core_role;
GRANT SELECT, INSERT ON audit_event TO cicd_core_role;

-- 2) + 3) 旧表 → audit_event 的转写函数（复制存量与触发器共用同一份映射）-------------------------------

-- 资源模型变更：operator 列存的是用户 ID 的文本（个别环境可能是别的字符串），能转成 UUID 的才进 operator_id。
CREATE OR REPLACE FUNCTION audit_event_from_cmdb_schema_audit(r cmdb_schema_audit) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    uid   uuid;
    uname text;
BEGIN
    IF r.operator ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' THEN
        uid := r.operator::uuid;
        SELECT u.username INTO uname FROM "system_user" u WHERE u.id = uid;
    ELSE
        uname := r.operator;
    END IF;
    INSERT INTO audit_event (id, create_time, module, object_type, object_id, object_name, scope, action, detail,
                             operator_id, operator_name, request_id)
    VALUES (r.id, r.create_time, 'cmdb', r.target_type, r.target_code, r.target_name, r.model_code, r.action, r.diff,
            uid, left(coalesce(uname, ''), 64), r.request_id)
    ON CONFLICT (id) DO NOTHING;
END
$$;

CREATE OR REPLACE FUNCTION audit_event_from_plugin_audit(r plugin_audit) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO audit_event (id, create_time, module, object_type, object_id, object_name, scope, action, detail,
                             operator_id, operator_name)
    VALUES (r.id, r.create_time, 'plugin', 'bundle', r.bundle_id::text, r.bundle_name, r.group_code, r.action, r.detail,
            r.operator, coalesce((SELECT u.username FROM "system_user" u WHERE u.id = r.operator), ''))
    ON CONFLICT (id) DO NOTHING;
END
$$;

-- 值班变更：针对某张值班表的记录对象是值班表，其余（成员、公共地址等）对象是值班组；scope 恒为值班组。
CREATE OR REPLACE FUNCTION audit_event_from_oncall_change_log(r oncall_change_log) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO audit_event (id, create_time, module, object_type, object_id, scope, action, summary, detail,
                             operator_id, operator_name)
    VALUES (r.id, r.create_time, 'oncall',
            CASE WHEN r.schedule_id IS NULL THEN 'group' ELSE 'schedule' END,
            coalesce(r.schedule_id, r.group_id)::text, r.group_id::text, r.action, r.summary, r.detail,
            r.create_user, coalesce((SELECT u.username FROM "system_user" u WHERE u.id = r.create_user), ''))
    ON CONFLICT (id) DO NOTHING;
END
$$;

-- 代码平台账号绑定：对象是「某个代码源上的某个账号」，标识取账号名，scope 是代码源 ID；其余列进明细。
CREATE OR REPLACE FUNCTION audit_event_from_cicd_identity_log(r cicd_identity_log) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO audit_event (id, create_time, module, object_type, object_id, object_name, scope, action, detail,
                             operator_id, operator_name)
    VALUES (r.id, r.create_time, 'cicd', 'identity', r.login, r.login, r.source_id::text, r.action,
            jsonb_strip_nulls(jsonb_build_object('external_id', r.external_id, 'user_id', r.user_id, 'prev_user_id', r.prev_user_id)),
            r.actor, coalesce((SELECT u.username FROM "system_user" u WHERE u.id = r.actor), ''))
    ON CONFLICT (id) DO NOTHING;
END
$$;

-- 2) 复制存量。
SELECT audit_event_from_cmdb_schema_audit(a) FROM cmdb_schema_audit a;
SELECT audit_event_from_plugin_audit(a) FROM plugin_audit a;
SELECT audit_event_from_oncall_change_log(a) FROM oncall_change_log a;
SELECT audit_event_from_cicd_identity_log(a) FROM cicd_identity_log a;

-- 3) 触发器：旧版本往旧表写的每一行同步进 audit_event（同一事务）。
CREATE OR REPLACE FUNCTION audit_event_forward() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    CASE TG_TABLE_NAME
        WHEN 'cmdb_schema_audit' THEN PERFORM audit_event_from_cmdb_schema_audit(NEW);
        WHEN 'plugin_audit' THEN PERFORM audit_event_from_plugin_audit(NEW);
        WHEN 'oncall_change_log' THEN PERFORM audit_event_from_oncall_change_log(NEW);
        WHEN 'cicd_identity_log' THEN PERFORM audit_event_from_cicd_identity_log(NEW);
    END CASE;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS trg_audit_event_forward ON cmdb_schema_audit;
CREATE TRIGGER trg_audit_event_forward AFTER INSERT ON cmdb_schema_audit FOR EACH ROW EXECUTE FUNCTION audit_event_forward();
DROP TRIGGER IF EXISTS trg_audit_event_forward ON plugin_audit;
CREATE TRIGGER trg_audit_event_forward AFTER INSERT ON plugin_audit FOR EACH ROW EXECUTE FUNCTION audit_event_forward();
DROP TRIGGER IF EXISTS trg_audit_event_forward ON oncall_change_log;
CREATE TRIGGER trg_audit_event_forward AFTER INSERT ON oncall_change_log FOR EACH ROW EXECUTE FUNCTION audit_event_forward();
DROP TRIGGER IF EXISTS trg_audit_event_forward ON cicd_identity_log;
CREATE TRIGGER trg_audit_event_forward AFTER INSERT ON cicd_identity_log FOR EACH ROW EXECUTE FUNCTION audit_event_forward();

COMMENT ON TABLE cmdb_schema_audit IS '已停用（迁移 0162）：记录并入 audit_event（module = cmdb）。保留到旧版本全部下线，由以后的迁移删除';
COMMENT ON TABLE plugin_audit IS '已停用（迁移 0162）：记录并入 audit_event（module = plugin）。保留到旧版本全部下线，由以后的迁移删除';
COMMENT ON TABLE oncall_change_log IS '已停用（迁移 0162）：记录并入 audit_event（module = oncall）。保留到旧版本全部下线，由以后的迁移删除';
COMMENT ON TABLE cicd_identity_log IS '已停用（迁移 0162）：记录并入 audit_event（module = cicd）。保留到旧版本全部下线，由以后的迁移删除';

-- 4) 「查询审计」页面的菜单码归到审计中心名下（写法同 0147）-------------------------------------------

UPDATE system_grant g
SET resource_code = 'audit.telemetry'
WHERE g.resource_type = 'menu'
  AND g.resource_code = 'telemetry.audit'
  AND NOT EXISTS (
      SELECT 1 FROM system_grant x
      WHERE x.role_id = g.role_id AND x.resource_type = 'menu' AND x.resource_code = 'audit.telemetry'
  );

-- 兜底：同一角色新旧两个码都在时（不应出现），上面跳过了旧码那一行，这里把它删掉。
DELETE FROM system_grant WHERE resource_type = 'menu' AND resource_code = 'telemetry.audit';
