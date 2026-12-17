-- 0194 资源编排二期：带外变更（漂移）的发现与处理。
--
-- 一期只有「栈进入漂移待处理」这一个状态，差异在运行记录里。二期把每一处带外变更落成一条漂移项，来源有三个：
--   只读核对读到的差异（人工、定时、事件触发、计划前、执行前）；云操作审计日志里受管资源上非平台身份的写操作；
--   孤儿资源（云上存在、与栈有关、不在状态里）。
-- 处理方式：采纳（状态跟随实际）、回滚（生成并执行一份让实际回到声明的计划）、豁免（把属性登记为允许带外修改）、
-- 关闭（外部写操作与孤儿资源由人在平台之外处理后确认）。采纳、豁免、关闭走「申请 → 另一人批准」；回滚走计划审批。
--
-- 向后兼容：只加表、加列，新列都有缺省值；旧版本的 core / 引擎不读这些列，行为不变。

-- ---------------------------------------------------------------------------
-- 运行、计划、栈、云账号上的新列
-- ---------------------------------------------------------------------------
ALTER TABLE provision_run
    ADD COLUMN IF NOT EXISTS revert  boolean     NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS trigger varchar(16) NOT NULL DEFAULT 'manual';
COMMENT ON COLUMN provision_run.revert IS '计划类：回滚带外变更。实际与状态有差异时照常生成计划（让实际回到声明），读到的差异记在 drift';
COMMENT ON COLUMN provision_run.trigger IS '触发来源：manual=人提交 schedule=定时核对 event=事件触发的核对 resolution=漂移处理引出 launch=已批准的计划派发出的执行';

ALTER TABLE provision_plan
    ADD COLUMN IF NOT EXISTS revert       boolean  NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS drift_digest char(64) NULL,
    ADD COLUMN IF NOT EXISTS drift        jsonb    NULL;
COMMENT ON COLUMN provision_plan.revert IS '是否回滚计划：栈处于漂移待处理时也可以执行';
COMMENT ON COLUMN provision_plan.drift_digest IS '回滚计划生成时读到的差异的摘要；执行前核对读到的差异须与它一致。普通计划为 NULL';
COMMENT ON COLUMN provision_plan.drift IS '回滚计划要覆盖的带外改动（中性变更集，已打码）：审批页展示。普通计划为 NULL';

ALTER TABLE provision_stack
    ADD COLUMN IF NOT EXISTS check_attempt_time  timestamptz NULL,
    ADD COLUMN IF NOT EXISTS check_request_time  timestamptz NULL,
    ADD COLUMN IF NOT EXISTS check_request_cause varchar(32) NOT NULL DEFAULT '';
COMMENT ON COLUMN provision_stack.check_attempt_time IS '定时核对循环最近一次尝试为这个栈提交核对的时间（无论是否提交成功）：到期顺序按它与 last_check_time 中较晚的算，提交不了的栈不会一直排在最前面';
COMMENT ON COLUMN provision_stack.check_request_time IS '事件请求核对的时间（云采集发现受管资源变化、审计日志里自动化身份的写操作、漂移项关闭之后）；核对提交后清空';
COMMENT ON COLUMN provision_stack.check_request_cause IS '请求核对的起因：cmdb / audit / drift_closed';
-- 定时核对按到期时间取栈：只看还会被核对的状态。
CREATE INDEX IF NOT EXISTS idx_provision_stack_check_due
    ON provision_stack ((GREATEST(COALESCE(last_check_time, create_time), COALESCE(check_attempt_time, create_time))))
    WHERE delete_time IS NULL AND active_run_id IS NULL AND status IN ('synced', 'partial', 'drifted');
CREATE INDEX IF NOT EXISTS idx_provision_stack_check_request
    ON provision_stack (check_request_time) WHERE check_request_time IS NOT NULL AND delete_time IS NULL;

ALTER TABLE provision_account
    ADD COLUMN IF NOT EXISTS audit_enabled    boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS audit_identities jsonb   NOT NULL DEFAULT '[]',
    ADD COLUMN IF NOT EXISTS cmdb_source_id   uuid    NULL;
COMMENT ON COLUMN provision_account.audit_enabled IS '是否拉取这个云账号的操作审计日志（用只读凭据）；缺省关闭';
COMMENT ON COLUMN provision_account.audit_identities IS '登记的自动化身份（备份、弹性伸缩、运维平台）：它们对受管资源的写操作只触发一次只读核对，不直接生成漂移项。结构见 kit/provisioncontract.AuditIdentity';
COMMENT ON COLUMN provision_account.cmdb_source_id IS '对应的资源管理云采集源：执行完成后触发它同步一次，让新资源尽快出现在资源管理里。NULL = 不触发';

-- ---------------------------------------------------------------------------
-- 漂移项
-- ---------------------------------------------------------------------------
CREATE TABLE provision_drift (
    id            uuid          PRIMARY KEY,
    stack_id      uuid          NOT NULL REFERENCES provision_stack (id),
    kind          varchar(16)   NOT NULL,
    source        varchar(16)   NOT NULL,
    certainty     varchar(16)   NOT NULL DEFAULT 'confirmed',
    status        varchar(16)   NOT NULL DEFAULT 'open',
    fingerprint   varchar(700)  NOT NULL,
    address       varchar(512)  NOT NULL DEFAULT '',
    resource_type varchar(128)  NOT NULL DEFAULT '',
    external_id   varchar(255)  NOT NULL DEFAULT '',
    action        varchar(16)   NOT NULL DEFAULT '',
    attributes    text[]        NOT NULL DEFAULT '{}',
    detail        jsonb         NOT NULL DEFAULT '{}',
    run_id        uuid          NULL,
    seen_count    integer       NOT NULL DEFAULT 1,
    first_time    timestamptz   NOT NULL DEFAULT now(),
    last_time     timestamptz   NOT NULL DEFAULT now(),
    resolution    varchar(16)   NOT NULL DEFAULT '',
    resolution_id uuid          NULL,
    resolve_user  uuid          NULL,
    resolve_note  varchar(512)  NOT NULL DEFAULT '',
    resolve_time  timestamptz   NULL,
    CONSTRAINT ck_provision_drift_kind CHECK (kind IN ('attribute', 'external_write', 'orphan')),
    CONSTRAINT ck_provision_drift_source CHECK (source IN ('check', 'audit', 'cmdb')),
    CONSTRAINT ck_provision_drift_certainty CHECK (certainty IN ('confirmed', 'suspected')),
    CONSTRAINT ck_provision_drift_status CHECK (status IN ('open', 'resolved', 'waived', 'closed', 'cleared'))
);
COMMENT ON TABLE provision_drift IS '漂移项：一处带外变更（核对读到的属性差异、审计日志里的外部写操作、孤儿资源），逐条处理';
COMMENT ON COLUMN provision_drift.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_drift.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_drift.kind IS '种类：attribute=核对读到的差异 external_write=受管资源上非平台身份的写操作 orphan=孤儿资源';
COMMENT ON COLUMN provision_drift.source IS '发现来源：check=只读核对 audit=云操作审计日志 cmdb=资源管理的云采集';
COMMENT ON COLUMN provision_drift.certainty IS '确定程度：confirmed=确认（未处理时栈保持漂移待处理） suspected=疑似（只凭标签发现，只提示）';
COMMENT ON COLUMN provision_drift.status IS '状态：open=待处理 resolved=已处理（采纳或回滚） waived=已豁免 closed=已关闭（人确认已在平台之外处理） cleared=已消失（之后的核对不再读到）';
COMMENT ON COLUMN provision_drift.fingerprint IS '去重键：attr:<资源地址> / write:<云上标识> / orphan:<资源类型>:<云上标识>。一个栈上同一个键至多一条待处理';
COMMENT ON COLUMN provision_drift.address IS '资源实例的地址；孤儿资源与无法对应到地址的外部写操作为空';
COMMENT ON COLUMN provision_drift.resource_type IS '资源类型（provider 的类型名，或审计事件里的资源类型）';
COMMENT ON COLUMN provision_drift.external_id IS '云上的资源标识';
COMMENT ON COLUMN provision_drift.action IS '属性差异的动作：update=属性被改 delete=资源被带外删除 create / replace 极少见；其它种类为空';
COMMENT ON COLUMN provision_drift.attributes IS '被改动的顶层属性名（属性差异且 action=update 时）';
COMMENT ON COLUMN provision_drift.detail IS '补充信息：外部写操作与孤儿资源是审计事件的摘要（事件名、身份、时间、来源地址、次数），不含凭据';
COMMENT ON COLUMN provision_drift.run_id IS '最近一次读到这条差异的运行；审计与云采集来源的为 NULL 或关联的执行类运行';
COMMENT ON COLUMN provision_drift.seen_count IS '被发现的次数（同一个待处理项再次被读到时加一）';
COMMENT ON COLUMN provision_drift.first_time IS '首次发现时间';
COMMENT ON COLUMN provision_drift.last_time IS '最近一次发现时间';
COMMENT ON COLUMN provision_drift.resolution IS '处理方式：adopt / revert / waive / close；未处理或自行消失为空';
COMMENT ON COLUMN provision_drift.resolution_id IS '处理它的申请 provision_drift_resolution.id';
COMMENT ON COLUMN provision_drift.resolve_user IS '处理人（批准人；直接关闭疑似项时是操作人）';
COMMENT ON COLUMN provision_drift.resolve_note IS '处理说明';
COMMENT ON COLUMN provision_drift.resolve_time IS '处理完成或消失的时间';
-- 一个栈上同一处带外变更至多一条待处理：并发的两次发现由它收口（第二次改为更新）。
CREATE UNIQUE INDEX uk_provision_drift_open ON provision_drift (stack_id, fingerprint) WHERE status = 'open';
CREATE INDEX idx_provision_drift_stack ON provision_drift (stack_id, last_time DESC);
CREATE INDEX idx_provision_drift_open ON provision_drift (last_time DESC) WHERE status = 'open';

-- ---------------------------------------------------------------------------
-- 处理申请
-- ---------------------------------------------------------------------------
CREATE TABLE provision_drift_resolution (
    id           uuid         PRIMARY KEY,
    stack_id     uuid         NOT NULL REFERENCES provision_stack (id),
    kind         varchar(16)  NOT NULL,
    status       varchar(16)  NOT NULL DEFAULT 'pending',
    drift_ids    uuid[]       NOT NULL DEFAULT '{}',
    waivers      jsonb        NOT NULL DEFAULT '[]',
    reason       varchar(512) NOT NULL,
    fail_reason  varchar(512) NOT NULL DEFAULT '',
    request_user uuid         NOT NULL,
    review_user  uuid         NULL,
    review_note  varchar(512) NOT NULL DEFAULT '',
    review_time  timestamptz  NULL,
    run_id       uuid         NULL,
    plan_id      uuid         NULL,
    create_time  timestamptz  NOT NULL DEFAULT now(),
    done_time    timestamptz  NULL,
    CONSTRAINT ck_provision_drift_resolution_kind CHECK (kind IN ('adopt', 'revert', 'waive', 'close')),
    CONSTRAINT ck_provision_drift_resolution_status CHECK (status IN ('pending', 'approved', 'running', 'done', 'failed', 'rejected'))
);
COMMENT ON TABLE provision_drift_resolution IS '漂移的处理申请：采纳 / 豁免 / 关闭须另一人批准后执行；回滚直接引出一份计划，走计划审批';
COMMENT ON COLUMN provision_drift_resolution.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_drift_resolution.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_drift_resolution.kind IS '处理方式：adopt=采纳（状态跟随实际） revert=回滚 waive=豁免 close=关闭';
COMMENT ON COLUMN provision_drift_resolution.status IS '状态：pending=待审批 approved=已批准 running=执行中（等运行或计划结束） done=已完成 failed=执行失败 rejected=已驳回或取消';
COMMENT ON COLUMN provision_drift_resolution.drift_ids IS '申请处理的漂移项（豁免、关闭逐条指定；采纳、回滚针对栈当前全部属性差异，记下申请时的那些）';
COMMENT ON COLUMN provision_drift_resolution.waivers IS '豁免申请要登记的豁免，结构见 kit/provisioncontract.Waiver；其它处理为空数组';
COMMENT ON COLUMN provision_drift_resolution.reason IS '申请理由';
COMMENT ON COLUMN provision_drift_resolution.fail_reason IS '执行失败的原因';
COMMENT ON COLUMN provision_drift_resolution.request_user IS '申请人用户 ID';
COMMENT ON COLUMN provision_drift_resolution.review_user IS '审批人（或取消人）用户 ID；回滚没有这一步，为 NULL';
COMMENT ON COLUMN provision_drift_resolution.review_note IS '审批说明';
COMMENT ON COLUMN provision_drift_resolution.review_time IS '审批时间';
COMMENT ON COLUMN provision_drift_resolution.run_id IS '执行这次处理的运行（采纳=状态同步，豁免=核对，回滚=计划类运行）';
COMMENT ON COLUMN provision_drift_resolution.plan_id IS '回滚引出的计划 provision_plan.id';
COMMENT ON COLUMN provision_drift_resolution.create_time IS '申请时间';
COMMENT ON COLUMN provision_drift_resolution.done_time IS '完成、失败或驳回的时间';
-- 一个栈同一时刻至多一份未了结的处理：并发申请由它收口。
CREATE UNIQUE INDEX uk_provision_drift_resolution_open ON provision_drift_resolution (stack_id)
    WHERE status IN ('pending', 'approved', 'running');
CREATE INDEX idx_provision_drift_resolution_stack ON provision_drift_resolution (stack_id, create_time DESC);
-- 回滚的收尾（计划结束后对齐申请状态）按它取。
CREATE INDEX idx_provision_drift_resolution_plan ON provision_drift_resolution (plan_id) WHERE status = 'running' AND plan_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- 豁免：一行一个属性（撤销某次申请登记的豁免时按申请整组删除）
-- ---------------------------------------------------------------------------
CREATE TABLE provision_waiver (
    stack_id      uuid         NOT NULL REFERENCES provision_stack (id),
    address       varchar(256) NOT NULL,
    attribute     varchar(128) NOT NULL,
    resolution_id uuid         NULL,
    create_user   uuid         NULL,
    create_time   timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT pk_provision_waiver PRIMARY KEY (stack_id, address, attribute)
);
COMMENT ON TABLE provision_waiver IS '豁免：栈里某个资源的某个顶层属性允许带外修改。执行节点据此生成 ignore_changes 并在核对结果里忽略它';
COMMENT ON COLUMN provision_waiver.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_waiver.address IS '资源地址「类型.名称」：只支持根模块里的资源，对它的全部实例生效';
COMMENT ON COLUMN provision_waiver.attribute IS '允许带外修改的顶层属性名';
COMMENT ON COLUMN provision_waiver.resolution_id IS '登记它的处理申请 provision_drift_resolution.id';
COMMENT ON COLUMN provision_waiver.create_user IS '批准人用户 ID';
COMMENT ON COLUMN provision_waiver.create_time IS '登记时间';

-- ---------------------------------------------------------------------------
-- 云操作审计日志：拉取游标与入库的事件
-- ---------------------------------------------------------------------------
CREATE TABLE provision_audit_cursor (
    account_id     uuid         NOT NULL REFERENCES provision_account (id),
    region         varchar(64)  NOT NULL,
    cursor_time    timestamptz  NOT NULL,
    last_pull_time timestamptz  NULL,
    last_error     varchar(512) NOT NULL DEFAULT '',
    fail_count     integer      NOT NULL DEFAULT 0,
    lag_events     bigint       NOT NULL DEFAULT 0,
    update_time    timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT pk_provision_audit_cursor PRIMARY KEY (account_id, region)
);
COMMENT ON TABLE provision_audit_cursor IS '云操作审计日志的拉取游标：每个云账号每个地域一行，由选主后的单个引擎实例推进';
COMMENT ON COLUMN provision_audit_cursor.account_id IS '云账号 provision_account.id';
COMMENT ON COLUMN provision_audit_cursor.region IS '地域';
COMMENT ON COLUMN provision_audit_cursor.cursor_time IS '水位线：事件时间不晚于它的都已拉取并落账。只在一个时间窗成功落账后推进';
COMMENT ON COLUMN provision_audit_cursor.last_pull_time IS '最近一次拉取（无论成败）的时间';
COMMENT ON COLUMN provision_audit_cursor.last_error IS '最近一次拉取失败的原因（不含凭据）；成功后清空';
COMMENT ON COLUMN provision_audit_cursor.fail_count IS '连续失败次数；成功后清零';
COMMENT ON COLUMN provision_audit_cursor.lag_events IS '累计入库的事件数';
COMMENT ON COLUMN provision_audit_cursor.update_time IS '更新时间';

CREATE TABLE provision_audit_event (
    id            uuid         PRIMARY KEY,
    account_id    uuid         NOT NULL REFERENCES provision_account (id),
    region        varchar(64)  NOT NULL DEFAULT '',
    event_id      varchar(128) NOT NULL,
    event_time    timestamptz  NOT NULL,
    event_name    varchar(128) NOT NULL DEFAULT '',
    service       varchar(64)  NOT NULL DEFAULT '',
    resource_type varchar(128) NOT NULL DEFAULT '',
    resource_id   varchar(255) NOT NULL,
    actor_kind    varchar(16)  NOT NULL,
    actor_id      varchar(128) NOT NULL DEFAULT '',
    actor_name    varchar(128) NOT NULL DEFAULT '',
    access_key    varchar(64)  NOT NULL DEFAULT '',
    source_ip     varchar(64)  NOT NULL DEFAULT '',
    detail        jsonb        NOT NULL DEFAULT '{}',
    stack_id      uuid         NULL,
    run_id        uuid         NULL,
    verdict       varchar(16)  NOT NULL DEFAULT 'pending',
    process_time  timestamptz  NULL,
    create_time   timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_provision_audit_event_actor CHECK (actor_kind IN ('platform', 'service', 'automation', 'human')),
    CONSTRAINT ck_provision_audit_event_verdict CHECK (verdict IN ('pending', 'ignored', 'drift', 'checked', 'orphan', 'observed'))
);
COMMENT ON TABLE provision_audit_event IS '入库的云操作审计事件：只留与受管资源有关的写操作，以及平台身份的创建类事件（孤儿资源比对用）';
COMMENT ON COLUMN provision_audit_event.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_audit_event.account_id IS '云账号 provision_account.id';
COMMENT ON COLUMN provision_audit_event.region IS '事件所在地域';
COMMENT ON COLUMN provision_audit_event.event_id IS '云厂商给的事件标识';
COMMENT ON COLUMN provision_audit_event.event_time IS '事件发生时间（云厂商的时间）';
COMMENT ON COLUMN provision_audit_event.event_name IS '接口名（如 ModifyInstanceAttribute）';
COMMENT ON COLUMN provision_audit_event.service IS '云产品（如 ecs）';
COMMENT ON COLUMN provision_audit_event.resource_type IS '事件里的资源类型';
COMMENT ON COLUMN provision_audit_event.resource_id IS '事件涉及的云上资源标识；一个事件涉及多个资源时每个一行';
COMMENT ON COLUMN provision_audit_event.actor_kind IS '身份归类：platform=平台自己 service=云厂商服务 automation=登记的自动化身份 human=其余（按人工处理）';
COMMENT ON COLUMN provision_audit_event.actor_id IS '身份标识（子账号 ID、角色 ID 等）';
COMMENT ON COLUMN provision_audit_event.actor_name IS '用户名或角色名';
COMMENT ON COLUMN provision_audit_event.access_key IS '访问密钥 ID 的打码形式（只留首尾各 4 位）';
COMMENT ON COLUMN provision_audit_event.source_ip IS '来源地址';
COMMENT ON COLUMN provision_audit_event.detail IS '请求参数的摘要（已打码、有大小上限）：供人判断被覆盖的值';
COMMENT ON COLUMN provision_audit_event.stack_id IS '资源所属的栈（按云上标识在栈的资源清单里找到）；平台身份的创建事件入库时资源尚不在状态里，为 NULL';
COMMENT ON COLUMN provision_audit_event.run_id IS '平台身份的事件所属的执行类运行（能唯一确定时）';
COMMENT ON COLUMN provision_audit_event.verdict IS '处理结论：pending=待处理 ignored=不需要处理 drift=已生成漂移项 checked=已请求一次核对 orphan=已生成孤儿资源漂移项 observed=资源已在状态里';
COMMENT ON COLUMN provision_audit_event.process_time IS '处理时间';
COMMENT ON COLUMN provision_audit_event.create_time IS '入库时间';
-- 重叠窗口重复拉到的同一事件由它去重。
CREATE UNIQUE INDEX uk_provision_audit_event ON provision_audit_event (account_id, event_id, resource_id);
CREATE INDEX idx_provision_audit_event_pending ON provision_audit_event (event_time) WHERE verdict = 'pending';
CREATE INDEX idx_provision_audit_event_stack ON provision_audit_event (stack_id, event_time DESC) WHERE stack_id IS NOT NULL;
CREATE INDEX idx_provision_audit_event_time ON provision_audit_event (create_time);
-- 按云上标识在栈的资源清单里找所属的栈（审计事件、资源管理的受管标记都用它）。
CREATE INDEX IF NOT EXISTS idx_provision_stack_resource_external ON provision_stack_resource (external_id) WHERE external_id <> '';

-- ---------------------------------------------------------------------------
-- 授权
-- ---------------------------------------------------------------------------
-- core：漂移项、处理申请、豁免全权；审计事件只读并写处理结论；游标只读。
GRANT SELECT, INSERT, UPDATE ON provision_drift, provision_drift_resolution TO provision_core_role;
GRANT SELECT, INSERT, DELETE ON provision_waiver TO provision_core_role;
GRANT SELECT ON provision_audit_event, provision_audit_cursor TO provision_core_role;
GRANT UPDATE (verdict, process_time, stack_id) ON provision_audit_event TO provision_core_role;
-- 引擎：读豁免（派发任务时带上）；审计事件入库、过期清理；游标读写。
GRANT SELECT ON provision_waiver TO provision_engine_role;
GRANT SELECT, INSERT, DELETE ON provision_audit_event TO provision_engine_role;
GRANT SELECT, INSERT, UPDATE ON provision_audit_cursor TO provision_engine_role;

-- 引擎给平台身份的审计事件找所属的执行类运行：按云账号取某个时间段里的执行。
CREATE INDEX IF NOT EXISTS idx_provision_run_account_apply
    ON provision_run (account_id, start_time) WHERE kind = 'apply' AND start_time IS NOT NULL;
