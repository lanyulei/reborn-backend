-- 0096 插件登记表（kit/plugin 的管理面）：core 维护「期望状态」，各宿主服务（按分组）定期比对并把
-- 本实例的「实际状态」写回。
--
-- 可执行文件不经接口上传、不落库：它由运维放在各宿主实例本机的插件目录里，这里只登记文件名与
-- SHA-256（以及可选的 ed25519 签名）。宿主只执行摘要相符的文件——接口能做的只是「批准磁盘上已有的
-- 某一份文件」，引入不了新代码。
--
-- 分组（group_code）决定由哪个服务加载、遵循哪套调用契约：
--   notify = 通知管道（backend/notify）的渠道插件；cmdb = 资源管理数据面（backend/cmdb）的采集器插件。
-- 新增分组要同时改这里的 CHECK 与 kit/pluginhost 的分组清单。
--
-- 三个互相独立的变更计数，宿主各自比对（见 kit/pluginhost）：
--   revision    规格变了（版本 / 文件 / 摘要 / 签名 / 插件清单 / 限额）→ 重新加载（运行中的走热替换）
--   enabled     启停 → 停用 / 启用
--   restart_seq 管理面请求重启 → 换一个新进程
CREATE TABLE plugin_bundle (
    id          uuid         PRIMARY KEY,
    group_code  varchar(32)  NOT NULL,
    name        varchar(64)  NOT NULL,
    version     varchar(64)  NOT NULL,
    file_name   varchar(128) NOT NULL,
    sha256      char(64)     NOT NULL,
    signature   bytea,
    limits      jsonb        NOT NULL DEFAULT '{}',
    enabled     boolean      NOT NULL DEFAULT true,
    revision    bigint       NOT NULL DEFAULT 1,
    restart_seq bigint       NOT NULL DEFAULT 0,
    remark      varchar(255) NOT NULL DEFAULT '',
    create_time timestamptz  NOT NULL DEFAULT now(),
    update_time timestamptz  NOT NULL DEFAULT now(),
    create_user uuid,
    update_user uuid,
    CONSTRAINT uk_plugin_bundle_name UNIQUE (name),
    CONSTRAINT ck_plugin_bundle_group CHECK (group_code IN ('notify', 'cmdb')),
    CONSTRAINT ck_plugin_bundle_name CHECK (name ~ '^[a-z][a-z0-9_]{0,63}$'),
    CONSTRAINT ck_plugin_bundle_file_name CHECK (file_name ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    CONSTRAINT ck_plugin_bundle_sha256 CHECK (sha256 ~ '^[0-9a-f]{64}$')
);

COMMENT ON TABLE plugin_bundle IS '插件包登记（期望状态）：一个可执行文件，承载一个或多个插件，在每个宿主实例上对应至多一个进程';
COMMENT ON COLUMN plugin_bundle.id IS '插件包唯一标识（UUIDv7）';
COMMENT ON COLUMN plugin_bundle.group_code IS '分组：notify=通知渠道插件 cmdb=资源管理采集器插件；创建后不可改';
COMMENT ON COLUMN plugin_bundle.name IS '包名：小写字母开头，只含小写字母 / 数字 / 下划线；全局唯一，创建后不可改';
COMMENT ON COLUMN plugin_bundle.version IS '版本号，仅展示用';
COMMENT ON COLUMN plugin_bundle.file_name IS '可执行文件在各宿主实例插件目录下的文件名（不含路径）';
COMMENT ON COLUMN plugin_bundle.sha256 IS '可执行文件内容的 SHA-256（小写十六进制）；宿主加载前核对，不符拒绝';
COMMENT ON COLUMN plugin_bundle.signature IS 'ed25519 签名，同时覆盖可执行文件与清单（kit/plugin.SignedMessage）；宿主配置了受信公钥时必填';
COMMENT ON COLUMN plugin_bundle.limits IS '资源与调用上限（jsonb，结构见 kit/pluginhost.Limits）；缺省项取 kit/plugin 的缺省值';
COMMENT ON COLUMN plugin_bundle.enabled IS '是否启用；停用后宿主停掉进程并拒绝调用';
COMMENT ON COLUMN plugin_bundle.revision IS '规格版本：规格字段每次变更 +1，宿主据此重新加载';
COMMENT ON COLUMN plugin_bundle.restart_seq IS '重启序号：管理面每请求一次重启 +1，宿主据此换新进程';
COMMENT ON COLUMN plugin_bundle.remark IS '备注';
COMMENT ON COLUMN plugin_bundle.create_time IS '创建时间';
COMMENT ON COLUMN plugin_bundle.update_time IS '更新时间';
COMMENT ON COLUMN plugin_bundle.create_user IS '创建人（操作者）';
COMMENT ON COLUMN plugin_bundle.update_user IS '最后更新人（操作者）';

CREATE INDEX idx_plugin_bundle_group ON plugin_bundle (group_code);

-- 插件包里的各个插件。插件名全局唯一（主键）：业务侧用它引用插件（如采集源的 provider）。
CREATE TABLE plugin_item (
    name       varchar(64) PRIMARY KEY,
    bundle_id  uuid        NOT NULL REFERENCES plugin_bundle (id) ON DELETE CASCADE,
    group_code varchar(32) NOT NULL,
    title      varchar(64) NOT NULL DEFAULT '',
    meta       jsonb       NOT NULL DEFAULT '{}',
    CONSTRAINT ck_plugin_item_name CHECK (name ~ '^[a-z][a-z0-9_]{0,63}$')
);

COMMENT ON TABLE plugin_item IS '插件包提供的插件：业务侧按插件名引用';
COMMENT ON COLUMN plugin_item.name IS '插件名：命名规则同包名；全局唯一';
COMMENT ON COLUMN plugin_item.bundle_id IS '所属插件包';
COMMENT ON COLUMN plugin_item.group_code IS '分组（与所属插件包一致，冗余以便按分组查询）';
COMMENT ON COLUMN plugin_item.title IS '展示名';
COMMENT ON COLUMN plugin_item.meta IS '随分组而定的元数据（jsonb）：cmdb = {"models":[该采集器写入的资源类型编码]}';

CREATE INDEX idx_plugin_item_bundle ON plugin_item (bundle_id);

-- 各宿主实例上报的实际状态：一个实例一个包一行，每轮比对后整体覆盖。
CREATE TABLE plugin_instance (
    instance_id  varchar(128) NOT NULL,
    bundle_id    uuid         NOT NULL REFERENCES plugin_bundle (id) ON DELETE CASCADE,
    group_code   varchar(32)  NOT NULL,
    revision     bigint       NOT NULL DEFAULT 0,
    version      varchar(64)  NOT NULL DEFAULT '',
    state        varchar(16)  NOT NULL,
    isolation    varchar(16)  NOT NULL DEFAULT '',
    pid          integer      NOT NULL DEFAULT 0,
    starts       integer      NOT NULL DEFAULT 0,
    memory_bytes bigint       NOT NULL DEFAULT 0,
    last_error   text         NOT NULL DEFAULT '',
    report_time  timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (instance_id, bundle_id)
);

COMMENT ON TABLE plugin_instance IS '插件包在各宿主实例上的实际状态（宿主每轮比对后上报）';
COMMENT ON COLUMN plugin_instance.instance_id IS '宿主实例标识：<服务名>@<主机名>，可由配置覆盖';
COMMENT ON COLUMN plugin_instance.bundle_id IS '插件包';
COMMENT ON COLUMN plugin_instance.group_code IS '分组';
COMMENT ON COLUMN plugin_instance.revision IS '该实例已成功加载的规格版本；0 = 尚未成功加载过';
COMMENT ON COLUMN plugin_instance.version IS '该实例已加载的版本号';
COMMENT ON COLUMN plugin_instance.state IS '状态：running / stopped / backoff / quarantined / disabled（kit/plugin），或 failed = 加载失败';
COMMENT ON COLUMN plugin_instance.isolation IS '该实例的资源隔离强度：cgroup / watchdog';
COMMENT ON COLUMN plugin_instance.pid IS '进程号；未运行为 0';
COMMENT ON COLUMN plugin_instance.starts IS '累计拉起次数';
COMMENT ON COLUMN plugin_instance.memory_bytes IS '最近一次采样的常驻内存（字节）';
COMMENT ON COLUMN plugin_instance.last_error IS '最近一次失败的原因（加载失败或进程故障）';
COMMENT ON COLUMN plugin_instance.report_time IS '上报时间（数据库时钟）；长时间未更新说明该实例已下线';

CREATE INDEX idx_plugin_instance_bundle ON plugin_instance (bundle_id);
CREATE INDEX idx_plugin_instance_report ON plugin_instance (group_code, report_time);

-- 宿主服务的账号：登记表只读，实例状态可写。
GRANT SELECT ON plugin_bundle, plugin_item TO notify_pipe_role, cmdb_sync_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON plugin_instance TO notify_pipe_role, cmdb_sync_role;

-- 采集源的提供方可以是插件名（至多 64 个字符）。只放宽长度上限，不改写存量行。
ALTER TABLE cmdb_sync_source ALTER COLUMN provider TYPE varchar(64);
COMMENT ON COLUMN cmdb_sync_source.provider IS '提供方：内置的 aliyun / tencent / aws / vmware（kit/cmdbcontract），或 cmdb 分组的插件名（plugin_item.name）';
