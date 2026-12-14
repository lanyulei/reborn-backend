-- 0174 资源同步：推送型采集源（provider = push）的快照暂存。
--
-- 推送型采集源没有采集器：外部系统（自研脚本、作业、其它系统）把全量快照 POST 到数据面的推送路径（回调路径 +
-- /resources，令牌同回调），数据面把快照整体存进这张表并入队一次同步；执行器领到任务后取最新一份快照写入暂存区，
-- 之后与其它提供方走同一套对账（三态比对、消失宽限期、关系）。同一采集源的未消费快照只保留最新的一份；已消费的
-- 保留最近一份（手动「立即同步」时重放）与 7 天内的历史，由调度器的维护清理。
CREATE TABLE cmdb_sync_push (
    id             uuid         PRIMARY KEY,
    source_id      uuid         NOT NULL REFERENCES cmdb_sync_source (id) ON DELETE CASCADE,
    resource_count integer      NOT NULL DEFAULT 0,
    payload        jsonb        NOT NULL,
    received_time  timestamptz  NOT NULL DEFAULT now(),
    consumed_time  timestamptz  NULL
);
COMMENT ON TABLE cmdb_sync_push IS '推送型采集源收到的全量快照：数据面写入，执行器消费（consumed_time）';
COMMENT ON COLUMN cmdb_sync_push.payload IS '[{model_code, external_id, name, attrs, relations}]（kit/cmdbcontract.PluginResource）';
CREATE INDEX idx_cmdb_sync_push_source ON cmdb_sync_push (source_id, received_time DESC);

ALTER TABLE cmdb_sync_push OWNER TO cmdb_sync_role;
GRANT SELECT ON cmdb_sync_push TO PUBLIC;
