-- 0110 操作日志（接口写操作审计）：所有非 GET、非只读的接口调用（含被授权拒绝的）由 core 的授权中间件
-- 自动记一行——操作者、时间、来源、接口（proto full method 与稳定权限码）、对象标识、打码后的请求参数、
-- 结果与耗时。此前只有登录日志与各域零散的变更记录，角色授权、用户禁用、凭据改写这类高危操作没有追加式
-- 的审计。写入走异步缓冲（kit/audit），不阻塞请求；保留期由写入顺带清理（与登录日志同一做法）。

CREATE TABLE system_operation_log (
    id              uuid         PRIMARY KEY,
    user_id         uuid         NULL,
    username        varchar(64)  NOT NULL DEFAULT '',
    operation       varchar(256) NOT NULL,
    code            varchar(128) NOT NULL DEFAULT '',
    title           varchar(128) NOT NULL DEFAULT '',
    target          varchar(128) NOT NULL DEFAULT '',
    ip              varchar(45)  NULL,
    conversation_id uuid         NULL,
    status          integer      NOT NULL DEFAULT 0,
    reason          varchar(128) NOT NULL DEFAULT '',
    latency_ms      integer      NOT NULL DEFAULT 0,
    request         jsonb        NULL,
    create_time     timestamptz  NOT NULL DEFAULT now()
);

CREATE INDEX ix_system_operation_log_time ON system_operation_log (create_time DESC);
CREATE INDEX ix_system_operation_log_user_time ON system_operation_log (user_id, create_time DESC);
CREATE INDEX ix_system_operation_log_target ON system_operation_log (target, create_time DESC) WHERE target <> '';

COMMENT ON TABLE system_operation_log IS '接口写操作审计（append-only）：由授权中间件自动写入，保留期 180 天';
COMMENT ON COLUMN system_operation_log.user_id IS '操作者；匿名入口（开放接口）为 NULL';
COMMENT ON COLUMN system_operation_log.username IS '操作者登录名（当时的快照）';
COMMENT ON COLUMN system_operation_log.operation IS '接口 proto full method';
COMMENT ON COLUMN system_operation_log.code IS '接口稳定权限码（system_operation.code）';
COMMENT ON COLUMN system_operation_log.title IS '接口中文名（当时的快照）';
COMMENT ON COLUMN system_operation_log.target IS '操作对象标识：请求里的 id 字段，没有为空';
COMMENT ON COLUMN system_operation_log.ip IS '客户端 IP';
COMMENT ON COLUMN system_operation_log.conversation_id IS '以助手委托令牌发起时所属的会话';
COMMENT ON COLUMN system_operation_log.status IS '0=成功，否则为错误状态码';
COMMENT ON COLUMN system_operation_log.reason IS '失败时的业务错误码';
COMMENT ON COLUMN system_operation_log.latency_ms IS '处理耗时（毫秒）';
COMMENT ON COLUMN system_operation_log.request IS '请求参数 JSON（凭据字段已打码，超长截断；二进制请求体为 NULL）';
