-- 回退 0200。先把三期的数据清掉或改回升级前的形态，再收回结构（顺序与 up 相反）：
--   - 模板校验与迁出运行不属于升级前的任何类型：连同引用它们的行一起删除；
--   - 已迁出的栈本来就记为已销毁（终态：状态为空），只是去掉迁出时间这个标记；
--   - 带导入 / 移出的计划与运行在回退前应当已经了结：未了结的留在原处，由升级前的版本按普通计划 / 运行处理
--     （它们带的状态操作快照随 state_ops 列一起丢弃）。
-- 回退前先停掉 core、执行引擎与执行节点。

-- ---------------------------------------------------------------------------
-- 1. 数据：模板校验与迁出运行
-- ---------------------------------------------------------------------------
-- 栈上指向这些运行的标记先清掉（没有外键，但不留悬空的标识）。
UPDATE provision_stack SET active_run_id = NULL
 WHERE active_run_id IN (SELECT id FROM provision_run WHERE kind IN ('validate', 'detach'));
UPDATE provision_stack SET unknown_run_id = NULL
 WHERE unknown_run_id IN (SELECT id FROM provision_run WHERE kind IN ('validate', 'detach'));
-- 迁出运行会写状态：可能留有未采纳状态（provision_pending_state.run_id 外键，无级联）；它写入的状态版本
-- 只记 run_id、没有外键，留着（只清掉指向）。日志、进度事件、文件块随运行级联删除（ON DELETE CASCADE）。
DELETE FROM provision_pending_state
 WHERE run_id IN (SELECT id FROM provision_run WHERE kind IN ('validate', 'detach'));
UPDATE provision_state_version SET run_id = NULL
 WHERE run_id IN (SELECT id FROM provision_run WHERE kind IN ('validate', 'detach'));
DELETE FROM provision_run WHERE kind IN ('validate', 'detach');

-- ---------------------------------------------------------------------------
-- 2. 栈的拆分 / 合并、状态操作清单（表上的授权随表一起收回）
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS provision_transfer;
DROP TABLE IF EXISTS provision_state_op;

-- ---------------------------------------------------------------------------
-- 3. 状态版本的来源、计划的状态操作快照（列上的授权随列一起收回）
-- ---------------------------------------------------------------------------
ALTER TABLE provision_state_version
    DROP CONSTRAINT IF EXISTS ck_provision_state_version_origin,
    DROP COLUMN IF EXISTS origin;
ALTER TABLE provision_plan DROP COLUMN IF EXISTS state_ops;

-- ---------------------------------------------------------------------------
-- 4. 模板版本、模板
-- ---------------------------------------------------------------------------
ALTER TABLE provision_template_version
    DROP CONSTRAINT IF EXISTS ck_provision_template_version_validate,
    DROP COLUMN IF EXISTS pricing,
    DROP COLUMN IF EXISTS validate_status,
    DROP COLUMN IF EXISTS validate_run_id,
    DROP COLUMN IF EXISTS validate_report,
    DROP COLUMN IF EXISTS validate_time;
ALTER TABLE provision_template
    DROP CONSTRAINT IF EXISTS ck_provision_template_category,
    DROP COLUMN IF EXISTS category,
    DROP COLUMN IF EXISTS builtin,
    DROP COLUMN IF EXISTS apply_roles;

-- ---------------------------------------------------------------------------
-- 5. 栈
-- ---------------------------------------------------------------------------
ALTER TABLE provision_stack
    DROP COLUMN IF EXISTS ticket_id,
    DROP COLUMN IF EXISTS transfer_id,
    DROP COLUMN IF EXISTS detached_time;

-- ---------------------------------------------------------------------------
-- 6. 运行：收回新列与约束，恢复升级前的非空与类型约束（模板校验运行已在第 1 步删除，三列不再有 NULL）
-- ---------------------------------------------------------------------------
DROP INDEX IF EXISTS idx_provision_run_validate;
ALTER TABLE provision_run
    DROP CONSTRAINT IF EXISTS ck_provision_run_contract,
    DROP CONSTRAINT IF EXISTS ck_provision_run_subject,
    DROP CONSTRAINT IF EXISTS ck_provision_run_kind,
    DROP COLUMN IF EXISTS contract,
    DROP COLUMN IF EXISTS ticket_id,
    DROP COLUMN IF EXISTS template_version_id,
    ALTER COLUMN stack_id SET NOT NULL,
    ALTER COLUMN account_id SET NOT NULL,
    ALTER COLUMN revision_id SET NOT NULL;
ALTER TABLE provision_run
    ADD CONSTRAINT ck_provision_run_kind CHECK (kind IN ('plan', 'apply', 'check', 'sync'));
