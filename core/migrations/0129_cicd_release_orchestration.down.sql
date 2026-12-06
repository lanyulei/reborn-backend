-- 0129 回滚：job 触发来源收回到 1..4；删掉 P2 发布编排的通知模板。
DELETE FROM notify_template WHERE id IN ('018f3e1a-0cb3-7000-8000-000000000030', '018f3e1a-0cb3-7000-8000-000000000031', '018f3e1a-0cb3-7000-8000-000000000032');
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_template');
ALTER TABLE job_execution DROP CONSTRAINT IF EXISTS ck_job_execution_trigger;
ALTER TABLE job_execution ADD CONSTRAINT ck_job_execution_trigger CHECK (trigger BETWEEN 1 AND 4);
COMMENT ON COLUMN job_execution.trigger IS '触发来源：1=手动 2=定时作业 3=开放接口（流程节点等） 4=告警自愈';
