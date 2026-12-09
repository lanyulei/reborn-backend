-- 服务实例登记：core 与各数据面的每个进程周期性写一行心跳（kit/heartbeat），系统状态页据此判断
-- 「数据面有没有在跑、是哪个版本、有几个实例」。此前通知管道、资源同步、作业引擎、持续交付引擎没有任何
-- 可供 core 探测的信号。

CREATE TABLE system_service_instance (
    id             varchar(96)  NOT NULL,
    service        varchar(64)  NOT NULL,
    version        varchar(64)  NOT NULL DEFAULT '',
    hostname       varchar(255) NOT NULL DEFAULT '',
    roles          varchar(128) NOT NULL DEFAULT '',
    start_time     timestamptz  NOT NULL,
    heartbeat_time timestamptz  NOT NULL,
    CONSTRAINT pk_system_service_instance PRIMARY KEY (id)
);

COMMENT ON TABLE system_service_instance IS '服务实例登记：每个连数据库的进程一行，周期性更新心跳；心跳过期即视为离线';
COMMENT ON COLUMN system_service_instance.id IS '实例 ID：主机名 + 启动时的随机串，进程重启后不同';
COMMENT ON COLUMN system_service_instance.service IS '服务名：core / notify / cmdb / monitor / job / k8s / cicd / ai';
COMMENT ON COLUMN system_service_instance.version IS '程序版本：构建时注入的版本号，没有注入时为提交号或 dev';
COMMENT ON COLUMN system_service_instance.hostname IS '主机名';
COMMENT ON COLUMN system_service_instance.roles IS '进程启用的角色，逗号分隔（如 api,worker、engine）；没有角色之分的服务为空';
COMMENT ON COLUMN system_service_instance.start_time IS '进程启动时间';
COMMENT ON COLUMN system_service_instance.heartbeat_time IS '最近一次心跳时间';

CREATE INDEX idx_system_service_instance_service ON system_service_instance (service, heartbeat_time);

GRANT SELECT, INSERT, UPDATE, DELETE ON system_service_instance
    TO notify_pipe_role, cmdb_sync_role, job_engine_role, k8s_plane_role, monitor_engine_role, ai_plane_role, cicd_engine_role;
