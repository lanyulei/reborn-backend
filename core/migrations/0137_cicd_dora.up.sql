-- 持续交付 DORA：服务恢复时间要为每条失败的部署找「同应用同环境下一次成功发布」的结束时间。
-- 成功发布按应用 + 环境 + 结束时间建部分索引，这一步即为一次索引探查（否则要把该应用该环境的全部发布读一遍）。
CREATE INDEX IF NOT EXISTS idx_cicd_release_restore ON cicd_release (app_id, env_id, finish_time) WHERE status = 4;
