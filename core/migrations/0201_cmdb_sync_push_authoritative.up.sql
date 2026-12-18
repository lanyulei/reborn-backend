-- 0201 资源同步：推送型采集源全量快照的「权威范围」声明 + 消失过宽限期后的补跑索引。
--
-- 权威范围：写入方（目前只有控制面的资源编排登记兜底）声明这份全量快照对这些资源类型的结果是权威的，包括结果
-- 为空。对账时对声明覆盖的类型，即使一条都没有也做消失判定（越过「整次为空」「该类型为空」两层空集保护）——
-- 整栈销毁后推来的空快照才能让已销毁的资源走消失 / 宽限期 / 退役流程。NULL = 不声明（缺省），行为与此前完全
-- 一致；数据面的外部推送入口不写这一列。只对推送型采集源（provider = push）、mode = full 的快照生效。
-- 表级授权不变（表归 cmdb_sync_role，控制面沿用 core 账号），不需要为新列单独授权。
ALTER TABLE cmdb_sync_push ADD COLUMN IF NOT EXISTS authoritative_models text[] NULL;
COMMENT ON COLUMN cmdb_sync_push.authoritative_models IS
    '全量快照的权威范围：写入方声明对这些资源类型的结果是权威的（含结果为空），对账时即使一条都没有也做消失判定；NULL = 不声明（缺省，走空集保护）。只对推送型采集源、mode = full 生效';

-- 按快照同步的采集源不按周期跑：资源被标记消失之后要是再没有新快照，就没有下一次对账去退役它。调度器因此对
-- 「名下有消失已过宽限期、仍未退役的资源」的采集源补跑一次（重放最近一份全量）；这个索引让每轮调度的判断是一次
-- 索引探测，不扫该采集源的全部资源。谓词里的字面量要与数据面语句逐字一致（kit/cmdbcontract.SQLCIRetired）。
CREATE INDEX IF NOT EXISTS idx_cmdb_ci_missing
    ON cmdb_ci (source, missing_since)
    WHERE delete_time IS NULL AND missing_since IS NOT NULL AND status <> 'retired' AND source <> 'manual';
