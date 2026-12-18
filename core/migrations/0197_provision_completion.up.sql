-- 0197 资源编排一二期收尾：采纳写回变量、资源依赖拓扑、推送型采集源兜底、按标签发现疑似孤儿、
-- 资源管理同步变化上事件总线。
--
-- 向后兼容：只加表、加列，新列都有缺省值；旧版本的 core / 引擎不读这些列，行为不变。

-- ---------------------------------------------------------------------------
-- 资源依赖（栈详情的依赖拓扑）：引擎采纳状态时随资源清单一起写入
-- ---------------------------------------------------------------------------
ALTER TABLE provision_stack_resource
    ADD COLUMN IF NOT EXISTS depends_on text[] NOT NULL DEFAULT '{}';
COMMENT ON COLUMN provision_stack_resource.depends_on IS '状态里记下的依赖（不带下标的资源地址，升序去重，至多 64 条）；只供栈详情画依赖拓扑，不参与任何判定';

-- ---------------------------------------------------------------------------
-- 采纳 = 把实际值写回变量生成新修订 + 状态跟随实际（设计 7.4）
-- ---------------------------------------------------------------------------
ALTER TABLE provision_drift
    ADD COLUMN IF NOT EXISTS adopt_values  jsonb        NOT NULL DEFAULT '{}',
    ADD COLUMN IF NOT EXISTS adopt_blocker varchar(255) NOT NULL DEFAULT '';
COMMENT ON COLUMN provision_drift.adopt_values IS '属性差异项：采纳时要写回的变量取值（变量名 → JSON 值；模板里整个取自一个变量的被改属性）。空对象 = 只需更新状态';
COMMENT ON COLUMN provision_drift.adopt_blocker IS '属性差异项：为什么不能采纳（被带外删除、属性在模板里写死、变量敏感 / 不可修改、资源在子模块里、取值不合变量类型）；空 = 可以采纳';

ALTER TABLE provision_drift_resolution
    ADD COLUMN IF NOT EXISTS variables   jsonb NOT NULL DEFAULT '{}',
    ADD COLUMN IF NOT EXISTS revision_id uuid  NULL;
COMMENT ON COLUMN provision_drift_resolution.variables IS '采纳申请：批准后随「状态跟随实际」成功一起写回的变量取值（变量名 → JSON 值）';
COMMENT ON COLUMN provision_drift_resolution.revision_id IS '采纳完成时生成的新修订 provision_revision.id；没有写回变量（只更新了状态）或尚未完成为 NULL';

-- ---------------------------------------------------------------------------
-- 云账号：没有关联云采集源时用自己的推送型采集源兜底；按标签发现疑似孤儿的扫描水位
-- ---------------------------------------------------------------------------
ALTER TABLE provision_account
    ADD COLUMN IF NOT EXISTS managed_source_id uuid        NULL,
    ADD COLUMN IF NOT EXISTS orphan_scan_time  timestamptz NULL;
COMMENT ON COLUMN provision_account.managed_source_id IS '云账号没有关联云采集源时，资源编排自己建的推送型采集源（cmdb_sync_source，provider = provision）：执行成功后把栈资源以增量合并模式写进去。之后关联了云采集源即不再写；NULL = 尚未建';
ALTER TABLE provision_account ADD COLUMN IF NOT EXISTS inventory_dirty_time timestamptz NULL;
COMMENT ON COLUMN provision_account.inventory_dirty_time IS '没有关联云采集源的云账号：它的栈有执行改动过云上资源、清单还没写进推送型采集源的最早时间；写完置 NULL';
CREATE INDEX IF NOT EXISTS idx_provision_account_inventory_dirty
    ON provision_account (inventory_dirty_time) WHERE inventory_dirty_time IS NOT NULL AND delete_time IS NULL;
COMMENT ON COLUMN provision_account.orphan_scan_time IS '最近一次按栈标签在关联的云采集源里扫描疑似孤儿资源的时间；只对关联了云采集源的账号扫描';
CREATE INDEX IF NOT EXISTS idx_provision_account_orphan_scan
    ON provision_account (COALESCE(orphan_scan_time, create_time)) WHERE delete_time IS NULL AND cmdb_source_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- 资源管理：云厂商侧的标签落为云资源模型的 cloud_tags 字段（同步只读；按标签发现疑似孤儿与成本归属都从它读）
-- ---------------------------------------------------------------------------
INSERT INTO cmdb_model_field (id, model_code, code, name, type, required, enum_values, enum_labels, rule, owner, list_visible, sort, description)
SELECT gen_random_uuid(), m.code, 'cloud_tags', '云上标签', 'json', false, NULL, NULL, NULL, 'sync', false, 990,
       '云厂商侧的资源标签（键 → 值），由云采集写入'
  FROM cmdb_model m
 WHERE m.code IN ('cloud_host', 'cloud_database', 'cloud_disk', 'cloud_vpc', 'cloud_subnet', 'cloud_eip', 'cloud_security_group')
   AND m.delete_time IS NULL
   AND NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.model_code = m.code AND f.code = 'cloud_tags');
-- 按栈标签找资源：资源编排给每个支持标签的资源打 reborn_stack = 栈标识。
CREATE INDEX IF NOT EXISTS idx_cmdb_ci_stack_tag
    ON cmdb_ci (source, id)
    WHERE delete_time IS NULL AND (attrs -> 'cloud_tags' ->> 'reborn_stack') IS NOT NULL;

-- ---------------------------------------------------------------------------
-- 资源管理数据面的发件箱：云采集对账改了同步资源的属性时写 cmdb.ci.synced，由 core 的 relay 代发（数据面不连
-- 事件总线），资源编排据此请求一次只读核对（设计 7.4 / 7.8）。cmdb_sync_role 只写入；领取、发布、清理都在 core。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cmdb_event_outbox (
    id           uuid         PRIMARY KEY,
    producer     varchar(32)  NOT NULL,
    topic        varchar(128) NOT NULL,
    key          varchar(128) NOT NULL DEFAULT '',
    trace_id     varchar(64)  NOT NULL DEFAULT '',
    payload      jsonb        NOT NULL DEFAULT '{}',
    event_time   timestamptz  NOT NULL DEFAULT now(),
    status       smallint     NOT NULL DEFAULT 1,
    attempts     integer      NOT NULL DEFAULT 0,
    next_time    timestamptz  NOT NULL DEFAULT now(),
    last_error   varchar(512) NOT NULL DEFAULT '',
    publish_time timestamptz  NULL,
    CONSTRAINT ck_cmdb_event_outbox_status CHECK (status IN (1, 2, 3))
);
COMMENT ON TABLE cmdb_event_outbox IS '事件发件箱（资源管理数据面写入、core 代发）：对账语句里为属性有变化的同步资源各写一行 cmdb.ci.synced；core 的 relay 发到 NATS 后置已发布；status 1 待发布 2 已发布 3 已放弃';
CREATE INDEX IF NOT EXISTS idx_cmdb_event_outbox_pending ON cmdb_event_outbox (next_time) WHERE status = 1;
CREATE INDEX IF NOT EXISTS idx_cmdb_event_outbox_published ON cmdb_event_outbox (publish_time) WHERE status <> 1;
GRANT INSERT ON cmdb_event_outbox TO cmdb_sync_role;
