-- 0190 资源编排：模板版本可以指定运行的最长时限（设计 7.10「时限缺省取宽，可按模板配置」）。
--
--   provision_template_version.run_timeout_s   这一版模板的运行时限（秒）；0 = 沿用 core 配置 provision.run_timeout。
--                                              建单时取到 provision_run.timeout_s，引擎与节点照旧只看运行上的时限。
-- 写入分工不变：core 写；引擎对配置表只读，新列随表。幂等：列已存在时跳过。
ALTER TABLE provision_template_version ADD COLUMN IF NOT EXISTS run_timeout_s integer NOT NULL DEFAULT 0;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ck_provision_template_version_run_timeout') THEN
        ALTER TABLE provision_template_version
            ADD CONSTRAINT ck_provision_template_version_run_timeout CHECK (run_timeout_s = 0 OR run_timeout_s BETWEEN 60 AND 86400);
    END IF;
END $$;
