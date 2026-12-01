-- 0097 插件登记加固（接 0096）：宿主自动发现并上报、插件自描述、同一文件只登记一次、宿主心跳与
-- 实例标识冲突检测、操作审计。目的是去掉手工录入（文件名 / 摘要 / 插件清单都来自宿主的扫描结果与
-- 插件自带的清单），并让「登记的」与「实际的」任何不一致都在加载前暴露。
--
-- 权限边界不变：宿主只上报事实（plugin_host / plugin_discovery / plugin_instance），
-- 期望状态（plugin_bundle / plugin_item）仍只有 core 能写。

-- 同一份可执行文件（同一摘要）只能登记在一个插件包下。
CREATE UNIQUE INDEX uk_plugin_bundle_sha256 ON plugin_bundle (sha256);

-- 宿主实例心跳：一个实例一行，每轮比对时覆盖。
CREATE TABLE plugin_host (
    instance_id        varchar(128) PRIMARY KEY,
    group_code         varchar(32)  NOT NULL,
    boot_id            varchar(32)  NOT NULL,
    isolation          varchar(16)  NOT NULL DEFAULT '',
    signature_required boolean      NOT NULL DEFAULT false,
    conflict           boolean      NOT NULL DEFAULT false,
    start_time         timestamptz  NOT NULL DEFAULT now(),
    report_time        timestamptz  NOT NULL DEFAULT now()
);

COMMENT ON TABLE plugin_host IS '插件宿主实例心跳（宿主每轮比对时上报）：在线实例清单、各实例的安全配置、实例标识冲突';
COMMENT ON COLUMN plugin_host.instance_id IS '宿主实例标识：<服务名>@<主机名>，可由配置覆盖；必须每个实例不同';
COMMENT ON COLUMN plugin_host.group_code IS '该实例加载哪个分组的插件';
COMMENT ON COLUMN plugin_host.boot_id IS '进程启动时生成的随机串：同一标识下出现两个不同的在线 boot_id 即标识冲突';
COMMENT ON COLUMN plugin_host.isolation IS '资源隔离强度：cgroup / watchdog';
COMMENT ON COLUMN plugin_host.signature_required IS '该实例是否只加载带有效签名的插件包（配置了受信公钥）';
COMMENT ON COLUMN plugin_host.conflict IS '该实例发现有另一个在线进程在用同一个实例标识';
COMMENT ON COLUMN plugin_host.start_time IS '进程启动时间（数据库时钟，首次上报时写入）';
COMMENT ON COLUMN plugin_host.report_time IS '最近一次上报时间（数据库时钟）；超过 2 分钟未更新视为下线';

CREATE INDEX idx_plugin_host_group ON plugin_host (group_code, report_time);

-- 宿主在本机插件目录里发现的文件：一个实例一个文件一行，每轮整体覆盖。
-- 清单（manifest）读自与可执行文件同名的 <文件名>.manifest.json，宿主不会为了取清单而执行未登记的文件；
-- 登记之后进程握手时会再报一次自己的清单，与登记信息逐项核对，不一致拒绝加载。
CREATE TABLE plugin_discovery (
    instance_id    varchar(128) NOT NULL,
    file_name      varchar(128) NOT NULL,
    group_code     varchar(32)  NOT NULL,
    sha256         char(64)     NOT NULL,
    size_bytes     bigint       NOT NULL DEFAULT 0,
    manifest       jsonb,
    manifest_error text         NOT NULL DEFAULT '',
    signature      bytea,
    signature_ok   boolean      NOT NULL DEFAULT false,
    report_time    timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (instance_id, file_name)
);

COMMENT ON TABLE plugin_discovery IS '宿主在本机插件目录里发现的可执行文件（每轮比对时整体覆盖本实例的行）';
COMMENT ON COLUMN plugin_discovery.instance_id IS '宿主实例标识';
COMMENT ON COLUMN plugin_discovery.file_name IS '文件名（不含路径）';
COMMENT ON COLUMN plugin_discovery.group_code IS '该实例的分组';
COMMENT ON COLUMN plugin_discovery.sha256 IS '文件内容的 SHA-256（小写十六进制），由宿主计算';
COMMENT ON COLUMN plugin_discovery.size_bytes IS '文件大小（字节）';
COMMENT ON COLUMN plugin_discovery.manifest IS '插件清单（jsonb，结构见 kit/pluginhost.Manifest）；没有清单文件或清单不合法时为 NULL';
COMMENT ON COLUMN plugin_discovery.manifest_error IS '清单缺失 / 不合法的原因；清单正常时为空';
COMMENT ON COLUMN plugin_discovery.signature IS '读自 <文件名>.sig 的 ed25519 签名（同时覆盖可执行文件与清单）；没有签名文件为 NULL';
COMMENT ON COLUMN plugin_discovery.signature_ok IS '签名是否通过了该实例受信公钥的验证（未配置公钥、清单缺失或不合法时恒为 false）';
COMMENT ON COLUMN plugin_discovery.report_time IS '上报时间（数据库时钟）';

CREATE INDEX idx_plugin_discovery_group ON plugin_discovery (group_code, sha256);

-- 操作审计：登记 / 升级 / 修改 / 启停 / 重启 / 删除，与对应的变更在同一事务内写入。只增不改。
-- 不设外键：插件包删除后记录保留。
CREATE TABLE plugin_audit (
    id          uuid         PRIMARY KEY,
    bundle_id   uuid         NOT NULL,
    group_code  varchar(32)  NOT NULL,
    bundle_name varchar(64)  NOT NULL,
    action      varchar(16)  NOT NULL,
    detail      jsonb        NOT NULL DEFAULT '{}',
    operator    uuid,
    create_time timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_plugin_audit_action CHECK (action IN ('create', 'upgrade', 'update', 'enable', 'disable', 'restart', 'delete'))
);

COMMENT ON TABLE plugin_audit IS '插件包操作审计（只增不改）：谁在什么时候对哪个包做了什么';
COMMENT ON COLUMN plugin_audit.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN plugin_audit.bundle_id IS '插件包标识（包删除后仍保留）';
COMMENT ON COLUMN plugin_audit.group_code IS '分组';
COMMENT ON COLUMN plugin_audit.bundle_name IS '包名（冗余：包删除后仍可读）';
COMMENT ON COLUMN plugin_audit.action IS '动作：create=登记 upgrade=换了可执行文件 update=改了其余信息 enable / disable=启停 restart=重启 delete=删除';
COMMENT ON COLUMN plugin_audit.detail IS '变更摘要（jsonb）：如 {"version":"1.1.0","sha256":"…","from_version":"1.0.0","from_sha256":"…"}';
COMMENT ON COLUMN plugin_audit.operator IS '操作者（用户 ID）；内部任务为 NULL';
COMMENT ON COLUMN plugin_audit.create_time IS '发生时间';

CREATE INDEX idx_plugin_audit_bundle ON plugin_audit (bundle_id, create_time DESC);
CREATE INDEX idx_plugin_audit_time ON plugin_audit (create_time DESC);

GRANT SELECT, INSERT, UPDATE, DELETE ON plugin_host, plugin_discovery TO notify_pipe_role, cmdb_sync_role;
