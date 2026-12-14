-- 0166 查询审计补「是否查看了未脱敏内容」列。
--
-- 原先只在查询内容的 JSON 里打一个 unmask 标记：筛不出来，查询内容超过 4KB 被截断时标记还会丢。
-- 分区表上 ADD COLUMN 自动作用到全部分区（含 DEFAULT 分区）。
ALTER TABLE telemetry_query_audit ADD COLUMN unmask boolean NOT NULL DEFAULT false;
COMMENT ON COLUMN telemetry_query_audit.unmask IS '是否查看了未脱敏内容';
