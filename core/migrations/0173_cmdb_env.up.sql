-- 0173 资源管理：环境字典。
--
-- 资源（cmdb_ci.env）、采集源（cmdb_sync_source.env）与容器集群（k8s_cluster.env）的「环境」一直是自由文本，
-- 数据范围按它原样匹配，写法不一致（prod / production / 生产）会把资源划到范围之外。这里加一张字典表给各处的
-- 环境输入做候选项；core 配置 cmdb.env_strict 打开后才强制资源 / 采集源的环境必须是字典里启用的项（缺省关闭，
-- 行为与此前相同）。容器集群的环境不受字典约束（只作候选）。
--
-- 存量：把三张表里已出现过的环境标识（未删除的行）回填进字典，名称暂同编码；一个都没有（新装机）时预置
-- 生产 / 预发 / 测试 / 开发四项。
CREATE TABLE cmdb_env (
    code        varchar(32)  PRIMARY KEY,
    name        varchar(64)  NOT NULL,
    sort        integer      NOT NULL DEFAULT 500,
    enabled     boolean      NOT NULL DEFAULT true,
    create_time timestamptz  NOT NULL DEFAULT now(),
    update_time timestamptz  NOT NULL DEFAULT now()
);
COMMENT ON TABLE cmdb_env IS '资源管理环境字典：资源 / 采集源 / 容器集群「环境」字段的候选项；cmdb.env_strict 打开时资源与采集源只能取启用项';
COMMENT ON COLUMN cmdb_env.code IS '环境标识（与 cmdb_ci.env 原样匹配，区分大小写）';
COMMENT ON COLUMN cmdb_env.enabled IS '停用后不再出现在候选项里，严格模式下不能再选；已有资源不受影响';

INSERT INTO cmdb_env (code, name, sort)
SELECT DISTINCT env, env, 500 FROM (
    SELECT env FROM cmdb_ci WHERE env <> '' AND delete_time IS NULL
    UNION
    SELECT env FROM cmdb_sync_source WHERE env <> '' AND delete_time IS NULL
    UNION
    SELECT env FROM k8s_cluster WHERE env <> '' AND delete_time IS NULL
) e
ON CONFLICT (code) DO NOTHING;

INSERT INTO cmdb_env (code, name, sort)
SELECT v.code, v.name, v.sort FROM (VALUES
    ('prod', '生产', 10),
    ('pre', '预发', 20),
    ('test', '测试', 30),
    ('dev', '开发', 40)
) AS v(code, name, sort)
WHERE NOT EXISTS (SELECT 1 FROM cmdb_env);
