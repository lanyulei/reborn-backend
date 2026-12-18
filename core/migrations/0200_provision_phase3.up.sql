-- 0200 资源编排三期（设计 docs/provision-functional-design.md 第 13 节「三期」）的表结构。全部向后兼容：
-- 只放宽非空、加可空列或带缺省值的列、建新表；旧版本的 core / 引擎 / 节点照常读写它们认识的列。
-- 升级前先把数据库迁移到这一版，再升级 core、资源管理数据面、执行引擎与执行节点（节点契约版本升到 3）。

-- ---------------------------------------------------------------------------
-- 1. 运行：模板校验运行不属于任何栈；每条运行记下它需要的节点契约版本；工单引出的运行带上工单标识
-- ---------------------------------------------------------------------------
ALTER TABLE provision_run
    ALTER COLUMN stack_id DROP NOT NULL,
    ALTER COLUMN account_id DROP NOT NULL,
    ALTER COLUMN revision_id DROP NOT NULL,
    ADD COLUMN IF NOT EXISTS template_version_id uuid NULL REFERENCES provision_template_version (id),
    ADD COLUMN IF NOT EXISTS ticket_id uuid NULL,
    ADD COLUMN IF NOT EXISTS contract integer NOT NULL DEFAULT 2,
    DROP CONSTRAINT IF EXISTS ck_provision_run_kind;

-- 模板校验（validate）：模板版本的文件在节点上 init + validate，不读云、不写状态、不占栈、不占云账号名额。
-- 迁出平台（detach）：把栈内全部资源移出状态，不改云上资源。
ALTER TABLE provision_run
    ADD CONSTRAINT ck_provision_run_kind CHECK (kind IN ('plan', 'apply', 'check', 'sync', 'validate', 'detach'));
-- 除模板校验外，运行都必须属于某个栈；模板校验必须挂在模板版本上。
ALTER TABLE provision_run
    ADD CONSTRAINT ck_provision_run_subject CHECK (
        (stack_id IS NOT NULL AND account_id IS NOT NULL AND revision_id IS NOT NULL)
        OR (stack_id IS NULL AND account_id IS NULL AND revision_id IS NULL
            AND kind = 'validate' AND template_version_id IS NOT NULL));
ALTER TABLE provision_run
    ADD CONSTRAINT ck_provision_run_contract CHECK (contract BETWEEN 2 AND 3);

COMMENT ON COLUMN provision_run.stack_id IS '所属栈 provision_stack.id；只有模板校验运行为空';
COMMENT ON COLUMN provision_run.template_version_id IS '模板校验运行所校验的模板版本 provision_template_version.id；其余运行为空';
COMMENT ON COLUMN provision_run.ticket_id IS '由工单引出的运行：工单 ID（kit/provisioncontract 的工单衔接）；其余为空';
COMMENT ON COLUMN provision_run.contract IS '这条运行需要的最低节点契约版本（kit/provisioncontract.RunContract）：引擎只把它派给契约版本不低于此的节点';

CREATE INDEX IF NOT EXISTS idx_provision_run_validate ON provision_run (template_version_id, create_time DESC) WHERE kind = 'validate';

-- ---------------------------------------------------------------------------
-- 2. 栈：工单、拆分 / 合并的迁移，以及「已迁出」的标记
-- ---------------------------------------------------------------------------
-- 迁出平台后的栈沿用「已销毁」这个终态（同样的规则：不能再发起运行、可以删除），另用 detached_time 标出它是迁出
-- 而不是真的销毁了（资源仍在云上，由平台之外接管）：不新增状态值，免得每一处按「已销毁」判定的地方都要跟着改。
ALTER TABLE provision_stack
    ADD COLUMN IF NOT EXISTS ticket_id uuid NULL,
    ADD COLUMN IF NOT EXISTS transfer_id uuid NULL,
    ADD COLUMN IF NOT EXISTS detached_time timestamptz NULL;
COMMENT ON COLUMN provision_stack.detached_time IS '迁出平台的时间：非空 = 栈内的资源已全部移出状态、仍留在云上，由平台之外接管（状态为 destroyed）';
COMMENT ON COLUMN provision_stack.ticket_id IS '由工单「提交资源编排」动作创建的栈：工单 ID；其余为空';
COMMENT ON COLUMN provision_stack.transfer_id IS '正在进行的拆分 / 合并（provision_transfer.id）：作为源栈或目标栈；非空期间不接受迁移之外的操作';

-- ---------------------------------------------------------------------------
-- 3. 模板：服务目录（分类、内置标记、可申请的角色）
-- ---------------------------------------------------------------------------
ALTER TABLE provision_template
    ADD COLUMN IF NOT EXISTS category varchar(32) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS builtin boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS apply_roles jsonb NOT NULL DEFAULT '[]';
ALTER TABLE provision_template
    ADD CONSTRAINT ck_provision_template_category CHECK (
        category IN ('', 'compute', 'database', 'network', 'storage', 'cache', 'other'));
COMMENT ON COLUMN provision_template.category IS '服务目录里的分类：compute 计算 database 数据库 network 网络 storage 存储 cache 缓存 other 其它；空 = 未分类';
COMMENT ON COLUMN provision_template.builtin IS '是否平台内置的模板（迁移预置，标识带 builtin_ 前缀）：内置的不能改名、不能删除，可以停用与另存为自己的模板';
COMMENT ON COLUMN provision_template.apply_roles IS '可申请这个模板的角色 ID（字符串数组）；空数组 = 不限';

-- ---------------------------------------------------------------------------
-- 4. 模板版本：估价规则与校验结果
-- ---------------------------------------------------------------------------
ALTER TABLE provision_template_version
    ADD COLUMN IF NOT EXISTS pricing jsonb NULL,
    ADD COLUMN IF NOT EXISTS validate_status varchar(16) NOT NULL DEFAULT 'none',
    ADD COLUMN IF NOT EXISTS validate_run_id uuid NULL,
    ADD COLUMN IF NOT EXISTS validate_report jsonb NULL,
    ADD COLUMN IF NOT EXISTS validate_time timestamptz NULL;
ALTER TABLE provision_template_version
    ADD CONSTRAINT ck_provision_template_version_validate CHECK (
        validate_status IN ('none', 'pending', 'passed', 'failed'));
COMMENT ON COLUMN provision_template_version.pricing IS '估价规则（kit/provisioncontract.Pricing）：资源地址前缀 + 属性取值 → 月费用；NULL = 不估价';
COMMENT ON COLUMN provision_template_version.validate_status IS '执行器校验的结果：none=未校验（升级前登记的版本） pending=校验中 passed=通过 failed=不通过';
COMMENT ON COLUMN provision_template_version.validate_run_id IS '最近一次校验运行 provision_run.id';
COMMENT ON COLUMN provision_template_version.validate_report IS '最近一次校验读到的诊断（kit/provisioncontract.Diagnostic 数组：错误在前）';
COMMENT ON COLUMN provision_template_version.validate_time IS '最近一次校验结束的时间';

-- ---------------------------------------------------------------------------
-- 5. 状态操作清单：存量资源导入、移出而不销毁
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS provision_state_op (
    id            uuid         PRIMARY KEY,
    stack_id      uuid         NOT NULL REFERENCES provision_stack (id),
    kind          varchar(16)  NOT NULL,
    address       varchar(255) NOT NULL,
    resource_type varchar(128) NOT NULL DEFAULT '',
    external_id   varchar(255) NOT NULL DEFAULT '',
    source        varchar(16)  NOT NULL DEFAULT 'manual',
    status        varchar(16)  NOT NULL DEFAULT 'pending',
    plan_id       uuid         NULL,
    drift_id      uuid         NULL,
    fail_reason   varchar(255) NOT NULL DEFAULT '',
    note          varchar(255) NOT NULL DEFAULT '',
    create_user   uuid         NULL,
    create_time   timestamptz  NOT NULL DEFAULT now(),
    update_time   timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_provision_state_op_kind CHECK (kind IN ('import', 'forget')),
    CONSTRAINT ck_provision_state_op_status CHECK (status IN ('pending', 'planned', 'done', 'failed', 'cancelled')),
    CONSTRAINT ck_provision_state_op_source CHECK (source IN ('manual', 'orphan', 'transfer')),
    CONSTRAINT ck_provision_state_op_import CHECK (kind <> 'import' OR external_id <> '')
);
COMMENT ON TABLE provision_state_op IS '资源栈的状态操作清单：把云上已有的资源纳管进状态（import），或把资源移出状态而不销毁（forget）；随下一次变更计划下发，由执行节点翻译成 import / removed 块';
COMMENT ON COLUMN provision_state_op.address IS '资源在栈里的地址（根模块里的实例地址）';
COMMENT ON COLUMN provision_state_op.resource_type IS '登记时声明的资源类型（导入时核对模板里声明的是同一类型）';
COMMENT ON COLUMN provision_state_op.external_id IS '导入时资源在云上的标识；移出为空';
COMMENT ON COLUMN provision_state_op.source IS '来源：manual 人在栈上登记 orphan 从疑似孤儿资源的漂移项导入 transfer 栈的拆分 / 合并';
COMMENT ON COLUMN provision_state_op.status IS 'pending=待下一次计划带上 planned=已进某份计划 done=计划执行成功 failed=计划里没有它或计划失败（原因见 fail_reason） cancelled=计划执行前作废';
COMMENT ON COLUMN provision_state_op.plan_id IS '最近一次带上它的计划 provision_plan.id';
COMMENT ON COLUMN provision_state_op.drift_id IS '从漂移项导入时对应的漂移项 provision_drift.id';
CREATE UNIQUE INDEX IF NOT EXISTS uk_provision_state_op_open ON provision_state_op (stack_id, address) WHERE status IN ('pending', 'planned');
CREATE INDEX IF NOT EXISTS idx_provision_state_op_stack ON provision_state_op (stack_id, status, kind, address);

-- ---------------------------------------------------------------------------
-- 6. 计划：带上它涉及的状态操作快照（执行时按下发，不随栈上清单之后的变化而变）
-- ---------------------------------------------------------------------------
ALTER TABLE provision_plan ADD COLUMN IF NOT EXISTS state_ops jsonb NOT NULL DEFAULT '[]';
COMMENT ON COLUMN provision_plan.state_ops IS '这份计划涉及的状态操作（kit/provisioncontract.StateOp 数组）：导入 / 移出清单在计划生成时的快照';

-- ---------------------------------------------------------------------------
-- 7. 栈的拆分 / 合并
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS provision_transfer (
    id              uuid         PRIMARY KEY,
    source_stack_id uuid         NOT NULL REFERENCES provision_stack (id),
    target_stack_id uuid         NOT NULL REFERENCES provision_stack (id),
    status          varchar(16)  NOT NULL DEFAULT 'importing',
    step            varchar(24)  NOT NULL DEFAULT '',
    items           jsonb        NOT NULL,
    import_op_ids   jsonb        NOT NULL DEFAULT '[]',
    forget_op_ids   jsonb        NOT NULL DEFAULT '[]',
    current_plan_id uuid         NULL,
    current_run_id  uuid         NULL,
    fail_reason     varchar(512) NOT NULL DEFAULT '',
    create_user     uuid         NOT NULL,
    create_time     timestamptz  NOT NULL DEFAULT now(),
    update_time     timestamptz  NOT NULL DEFAULT now(),
    done_time       timestamptz  NULL,
    CONSTRAINT ck_provision_transfer_distinct CHECK (source_stack_id <> target_stack_id),
    CONSTRAINT ck_provision_transfer_status CHECK (status IN ('importing', 'forgetting', 'done', 'failed'))
);
COMMENT ON TABLE provision_transfer IS '栈的拆分 / 合并：把一组资源从源栈迁到目标栈。先在目标栈导入并确认无差异，再从源栈移出并确认无差异；中途失败两个栈都进入「需要核对」';
COMMENT ON COLUMN provision_transfer.status IS 'importing=目标栈导入中 forgetting=源栈移出中 done=完成 failed=失败（原因见 fail_reason）';
COMMENT ON COLUMN provision_transfer.step IS '进行到的步骤：plan_import apply_import verify_import plan_forget apply_forget verify_forget';
COMMENT ON COLUMN provision_transfer.items IS '迁移的资源：[{source 源栈地址, target 目标栈地址, external_id 云上标识, resource_type}]';
COMMENT ON COLUMN provision_transfer.import_op_ids IS '在目标栈登记的导入操作 provision_state_op.id 数组';
COMMENT ON COLUMN provision_transfer.forget_op_ids IS '在源栈登记的移出操作 provision_state_op.id 数组';
COMMENT ON COLUMN provision_transfer.current_plan_id IS '当前步骤的计划 provision_plan.id（页面跳转用）；没有为空';
COMMENT ON COLUMN provision_transfer.current_run_id IS '当前步骤的运行 provision_run.id（含确认步骤）；没有为空';
CREATE UNIQUE INDEX IF NOT EXISTS uk_provision_transfer_source ON provision_transfer (source_stack_id)
    WHERE status IN ('importing', 'forgetting');
CREATE UNIQUE INDEX IF NOT EXISTS uk_provision_transfer_target ON provision_transfer (target_stack_id)
    WHERE status IN ('importing', 'forgetting');

-- ---------------------------------------------------------------------------
-- 8. 状态版本的来源：运行写入 / 恢复到旧版本 / 上传迁入
-- ---------------------------------------------------------------------------
ALTER TABLE provision_state_version ADD COLUMN IF NOT EXISTS origin varchar(16) NOT NULL DEFAULT 'run';
ALTER TABLE provision_state_version
    ADD CONSTRAINT ck_provision_state_version_origin CHECK (origin IN ('run', 'restore', 'import'));
COMMENT ON COLUMN provision_state_version.origin IS '来源：run=运行写入 restore=恢复到旧的状态版本 import=上传的状态文件（迁入）';

-- ---------------------------------------------------------------------------
-- 9. 数据库角色授权（最小权限）
-- ---------------------------------------------------------------------------
-- core：模板版本的校验结果与估价规则（版本的文件与定义仍只增不改）、新表的状态操作清单与迁移、运行与计划的
-- 新列随表级权限（0184 已授 provision_run / provision_plan / provision_stack / provision_template 的表级权限）；
-- 状态版本多读一列。
GRANT UPDATE (pricing, validate_status, validate_run_id, validate_report, validate_time) ON provision_template_version TO provision_core_role;
GRANT SELECT (id, stack_id, serial, executor_serial, lineage, sha256, size, resource_count, outputs, run_id, final, create_time, origin)
    ON provision_state_version TO provision_core_role;
GRANT SELECT, INSERT, UPDATE ON provision_state_op, provision_transfer TO provision_core_role;
-- 状态操作清单：人删除未进计划的登记；迁移失败 / 被终止时清掉它登记的、没有执行的清单项。迁移记录只增不删。
GRANT DELETE ON provision_state_op TO provision_core_role;
-- 引擎：下发任务时读栈上待处理的状态操作；状态版本多写一列（origin，随 0184 的表级 INSERT）；运行与计划的新列
-- （contract / template_version_id / state_ops 由 core 写入，引擎只读，随 0184 的表级 SELECT）。迁移记录引擎不碰。
GRANT SELECT ON provision_state_op TO provision_engine_role;
-- 执行引擎启动时按指纹核对共享密钥（主密钥、与 core 之间的内部签名密钥 provision_internal）：只读指纹表。
GRANT SELECT ON system_key_check TO provision_engine_role;
