-- 0183 回滚：去掉帮助文档同步的两列。
-- 托管空间及其中的文档先下线（软删，分块与索引任务清掉）：它们是系统同步来的、随时能重新生成的内容，去掉
-- help_locale 之后会变成没人能管的「普通空间」，重新升级时还会与新建的托管空间撞编码，所以不留。

DELETE FROM knowledge_chunk c USING knowledge_space s WHERE c.space_id = s.id AND s.help_locale <> '';
DELETE FROM knowledge_index_job j USING knowledge_document d, knowledge_space s
 WHERE j.document_id = d.id AND d.space_id = s.id AND s.help_locale <> '';
UPDATE knowledge_document d SET delete_time = now() FROM knowledge_space s
 WHERE d.space_id = s.id AND s.help_locale <> '' AND d.delete_time IS NULL;
UPDATE knowledge_space SET delete_time = now() WHERE help_locale <> '' AND delete_time IS NULL;

DROP INDEX IF EXISTS uq_knowledge_space_help_locale;
ALTER TABLE knowledge_space DROP COLUMN IF EXISTS help_locale;
ALTER TABLE knowledge_document DROP COLUMN IF EXISTS source_hash;
