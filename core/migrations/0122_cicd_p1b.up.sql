-- 0122 持续交付 P1 收尾与 P1b：依赖缓存（项目配额 + 条目表）、流水线状态徽章、流水线定义版本历史。

-- ---------------------------------------------------------------------------
-- 依赖缓存：builtin/cache 按键存取 tar.gz 归档；对象本体在对象存储（引擎写），这里只记元数据供配额与淘汰。
-- ---------------------------------------------------------------------------
ALTER TABLE cicd_project ADD COLUMN cache_quota_mib integer NOT NULL DEFAULT 10240;
ALTER TABLE cicd_project ADD CONSTRAINT ck_cicd_project_cache_quota CHECK (cache_quota_mib BETWEEN 0 AND 1048576);
COMMENT ON COLUMN cicd_project.cache_quota_mib IS '依赖缓存配额（MiB）：超出按最近使用时间淘汰；0 = 禁用缓存';

CREATE TABLE cicd_cache_entry (
    project_id   uuid         NOT NULL REFERENCES cicd_project (id) ON DELETE CASCADE,
    key_hash     char(64)     NOT NULL,
    key          varchar(255) NOT NULL,
    bytes        bigint       NOT NULL,
    sha256       char(64)     NOT NULL,
    create_time  timestamptz  NOT NULL DEFAULT now(),
    last_used    timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (project_id, key_hash),
    CONSTRAINT ck_cicd_cache_bytes CHECK (bytes >= 0)
);
COMMENT ON TABLE cicd_cache_entry IS '依赖缓存条目：对象键为 cicd-cache/<project_id>/<key_hash>.tgz（key_hash = sha256(key)）；bytes 为归档字节数；配额与 LRU 淘汰据 last_used';
CREATE INDEX idx_cicd_cache_lru ON cicd_cache_entry (project_id, last_used);
CREATE INDEX idx_cicd_cache_stale ON cicd_cache_entry (last_used);

-- ---------------------------------------------------------------------------
-- 状态徽章：badge_token 非空即开放 GET /api/v1/cicd/pipeline/{id}/badge.svg?t=<token>（匿名、只读）。
-- ---------------------------------------------------------------------------
ALTER TABLE cicd_pipeline ADD COLUMN badge_token varchar(64) NULL;
COMMENT ON COLUMN cicd_pipeline.badge_token IS '状态徽章令牌（随机）；NULL = 未开放徽章';

-- ---------------------------------------------------------------------------
-- 流水线定义版本历史：平台编辑的流水线每次 YAML 变更记一条（新建也记）；每条流水线保留最近 50 条。
-- ---------------------------------------------------------------------------
CREATE TABLE cicd_pipeline_revision (
    id           uuid        PRIMARY KEY,
    pipeline_id  uuid        NOT NULL REFERENCES cicd_pipeline (id) ON DELETE CASCADE,
    version      integer     NOT NULL,
    yaml         text        NOT NULL,
    spec         jsonb       NULL,
    actor        uuid        NULL,
    create_time  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ck_cicd_pipeline_revision_spec CHECK (spec IS NULL OR jsonb_typeof(spec) = 'object')
);
COMMENT ON TABLE cicd_pipeline_revision IS '流水线定义的历史版本（version 为写入时流水线的乐观锁版本号）；用于回看与 Diff';
CREATE UNIQUE INDEX uk_cicd_pipeline_revision ON cicd_pipeline_revision (pipeline_id, version);

-- 权限：引擎读写缓存条目、读项目配额（已有 SELECT）；core 全权缓存条目（配额调整、清理）与版本历史。
GRANT SELECT, INSERT, UPDATE, DELETE ON cicd_cache_entry TO cicd_engine_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON cicd_cache_entry, cicd_pipeline_revision TO cicd_core_role;
