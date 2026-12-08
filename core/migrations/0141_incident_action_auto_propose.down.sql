-- 0141 回滚：kind 的 CHECK 约束收回 1-4。类型 5 的动作行旧代码不认识，先删掉（待执行的自动处置随之放弃）。
DELETE FROM incident_action WHERE kind = 5;
ALTER TABLE incident_action DROP CONSTRAINT IF EXISTS ck_incident_action_kind;
ALTER TABLE incident_action ADD CONSTRAINT ck_incident_action_kind CHECK (kind BETWEEN 1 AND 4);
COMMENT ON TABLE incident_action IS '故障动作发件箱：kind 1=AI 摘要 2=执行已批准的动作建议（ref_id=建议） 3=动作验证窗口检查 4=恢复时回写工单；status 1=待执行 2=已完成 3=已失败（次数用尽）；SKIP LOCKED 领取、租约、退避';
