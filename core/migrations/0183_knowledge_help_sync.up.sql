-- 0183 知识库：内置帮助文档同步。
-- 帮助文档随前端发布；core 的后台循环 knowledge-help-sync 按前端产出的清单把它们同步进每种语言一个的托管空间
-- （只读，任何人包括超级管理员都不能在其中写入），检索时只取当前界面语言的那一个。
-- 只加列，带缺省值：旧版本实例不认识这两列，照常读写（滚动升级期间新旧实例共存）。

-- help_locale 非空 = 该语言的帮助文档托管空间；空 = 普通空间。每种语言至多一个未删除的托管空间。
ALTER TABLE knowledge_space ADD COLUMN help_locale varchar(16) NOT NULL DEFAULT '';
COMMENT ON COLUMN knowledge_space.help_locale IS '帮助文档托管空间的语言（如 zh-CN）；空 = 普通空间';
CREATE UNIQUE INDEX uq_knowledge_space_help_locale ON knowledge_space (help_locale) WHERE help_locale <> '' AND delete_time IS NULL;

-- source_hash 同步来源内容的摘要（帮助文档为清单里的 sha256）：与清单一致即不必重新发布。
ALTER TABLE knowledge_document ADD COLUMN source_hash varchar(64) NOT NULL DEFAULT '';
COMMENT ON COLUMN knowledge_document.source_hash IS '同步来源内容的摘要（source = help 时为帮助文档原文的 sha256）；其余来源为空';
