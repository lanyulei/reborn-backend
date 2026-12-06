-- 调试终端（P2）：失败作业的工作区在执行节点上保留 1 小时，触发者可进入作业镜像里的交互 shell 排查。
-- 会话由 core 签发（一次性票据）、执行节点经引擎接入、引擎桥接两条腿并落账；输出按块录制供审计（同 k8s_exec_record）。

ALTER TABLE cicd_run_job ADD COLUMN IF NOT EXISTS debug_until timestamptz NULL;
COMMENT ON COLUMN cicd_run_job.debug_until IS '执行节点保留工作区供调试终端使用的截止时刻；NULL = 未保留';

CREATE TABLE IF NOT EXISTS cicd_debug_session (
    id                 uuid         PRIMARY KEY,
    project_id         uuid         NOT NULL,
    run_id             uuid         NOT NULL,
    job_id             uuid         NOT NULL,
    runner_id          uuid         NOT NULL,
    user_id            uuid         NOT NULL,
    username           varchar(64)  NOT NULL DEFAULT '',
    client_ip          varchar(64)  NOT NULL DEFAULT '',
    status             smallint     NOT NULL DEFAULT 1,
    ticket_hash        bytea        NULL,
    ticket_expire_time timestamptz  NULL,
    engine_addr        varchar(255) NOT NULL DEFAULT '',
    create_time        timestamptz  NOT NULL DEFAULT now(),
    touch_time         timestamptz  NOT NULL DEFAULT now(),
    start_time         timestamptz  NULL,
    end_time           timestamptz  NULL,
    end_reason         varchar(32)  NOT NULL DEFAULT '',
    bytes_in           bigint       NOT NULL DEFAULT 0,
    bytes_out          bigint       NOT NULL DEFAULT 0,
    recorded           boolean      NOT NULL DEFAULT false,
    record_truncated   boolean      NOT NULL DEFAULT false,
    CONSTRAINT ck_cicd_debug_session_status CHECK (status BETWEEN 1 AND 4)
);
COMMENT ON TABLE cicd_debug_session IS '调试终端会话（审计）：status 1 待接入 / 2 节点已接入 / 3 进行中 / 4 已结束';
CREATE INDEX IF NOT EXISTS idx_cicd_debug_session_pending ON cicd_debug_session (runner_id) WHERE status = 1;
CREATE INDEX IF NOT EXISTS idx_cicd_debug_session_live ON cicd_debug_session (touch_time) WHERE status < 4;
CREATE INDEX IF NOT EXISTS idx_cicd_debug_session_ticket ON cicd_debug_session (ticket_hash) WHERE ticket_hash IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_cicd_debug_session_run ON cicd_debug_session (run_id, create_time DESC);

CREATE TABLE IF NOT EXISTS cicd_debug_record (
    session_id  uuid        NOT NULL REFERENCES cicd_debug_session (id) ON DELETE CASCADE,
    seq         integer     NOT NULL,
    data        bytea       NOT NULL,
    create_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, seq)
);

GRANT SELECT, INSERT, UPDATE, DELETE ON cicd_debug_session, cicd_debug_record TO cicd_engine_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON cicd_debug_session, cicd_debug_record TO cicd_core_role;
