-- 0141 故障动作发件箱新增类型 5（规则自动处置）：只放宽 kind 的 CHECK 约束，不改表结构。
--
-- 触发规则配置了自动处置时，开故障的事务里入一条 kind = 5 的动作（ref_id = 预案），由动作 worker 在事务之外
-- 提出预案建议并按退避重试——此前在开单事务提交后直接提出，失败或进程崩溃就没有重试路径。
--
-- 代码依赖本迁移：未执行时，由「配置了自动处置的触发规则」开故障会因 CHECK 约束失败而回滚（关联器下一轮重试）；
-- 其它开故障路径与接口不受影响。
-- 幂等：先 DROP IF EXISTS 再加。NOT VALID + VALIDATE：加约束时不扫表，校验只持有不阻塞读写的锁（表很小，
-- 已了结的动作只保留 30 天）。

ALTER TABLE incident_action DROP CONSTRAINT IF EXISTS ck_incident_action_kind;
ALTER TABLE incident_action ADD CONSTRAINT ck_incident_action_kind CHECK (kind BETWEEN 1 AND 5) NOT VALID;
ALTER TABLE incident_action VALIDATE CONSTRAINT ck_incident_action_kind;
COMMENT ON TABLE incident_action IS '故障动作发件箱：kind 1=AI 摘要 2=执行已批准的动作建议（ref_id=建议） 3=动作验证窗口检查 4=恢复时回写工单 5=规则自动处置（ref_id=预案）；status 1=待执行 2=已完成 3=已失败（次数用尽）；SKIP LOCKED 领取、租约、退避';
