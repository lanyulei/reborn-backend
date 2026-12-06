-- 0122 回滚：删版本历史与缓存条目表，去掉徽章令牌与缓存配额列。
DROP TABLE IF EXISTS cicd_pipeline_revision;
ALTER TABLE cicd_pipeline DROP COLUMN IF EXISTS badge_token;
DROP TABLE IF EXISTS cicd_cache_entry;
ALTER TABLE cicd_project DROP CONSTRAINT IF EXISTS ck_cicd_project_cache_quota;
ALTER TABLE cicd_project DROP COLUMN IF EXISTS cache_quota_mib;
