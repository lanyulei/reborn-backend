-- 依赖缓存备选前缀（builtin/cache 的 restore_keys）：引擎按「项目 + 键前缀」取最近使用的条目，需要前缀索引。
CREATE INDEX IF NOT EXISTS idx_cicd_cache_key_prefix ON cicd_cache_entry (project_id, key text_pattern_ops);
