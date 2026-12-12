-- 0161 通知：短信 / 语音电话渠道（notify_channel.type = sms / voice）。
--   · notify_dispatch.user_id：收件号码对应的平台用户（按键认领要知道是谁按的）；状态新增 6 = 已跳过。
--   · notify_recipient_gate：同一号码的通知间隔与每小时上限（跨事件、跨同类型渠道；多实例共用）。
--   · notify_channel_usage：渠道每日用量（配额与对账）。
--   · notify_receipt：供应商回调带回的通话结果与按键；带动作（认领）的由 core 的后台循环处理。
--   · notify_recall：事件撤回（告警已认领 / 已恢复后，还没打出去的电话与短信不再发）。
-- 只增不改：存量渠道、路由、任务不受影响。

ALTER TABLE notify_dispatch ADD COLUMN IF NOT EXISTS user_id uuid;
COMMENT ON COLUMN notify_dispatch.user_id IS '收件目标对应的平台用户（短信 / 语音渠道按用户解析出号码时记录；固定号码与其它渠道为 NULL）';
COMMENT ON COLUMN notify_dispatch.status IS '状态：1 pending / 2 sending / 3 sent / 4 failed / 5 dead / 6 skipped（没有发出也不是故障：同一号码刚通知过、或业务方已撤回）';
COMMENT ON COLUMN notify_dispatch.recipient IS '收件目标：邮箱 / 群标识 / webhook url / 手机号（E.164，短信与语音渠道）';

CREATE TABLE notify_recipient_gate (
    channel_type  varchar(16)  NOT NULL,
    recipient     varchar(32)  NOT NULL,
    last_time     timestamptz  NOT NULL,
    last_event_id uuid         NOT NULL,
    hour_start    timestamptz  NOT NULL,
    hour_count    int          NOT NULL DEFAULT 0,
    PRIMARY KEY (channel_type, recipient)
);

COMMENT ON TABLE notify_recipient_gate IS '收件号码的通知门闩（运行表，管道写）：同一号码两次通知的最小间隔与每小时上限，按渠道类型分开计';
COMMENT ON COLUMN notify_recipient_gate.channel_type IS '渠道类型：sms / voice';
COMMENT ON COLUMN notify_recipient_gate.recipient IS '手机号（E.164）';
COMMENT ON COLUMN notify_recipient_gate.last_time IS '最近一次放行的时间；放行后发送失败会被拨回（不占间隔）';
COMMENT ON COLUMN notify_recipient_gate.last_event_id IS '最近一次放行的事件：同一事件的重试 / 重拨不受间隔限制';
COMMENT ON COLUMN notify_recipient_gate.hour_start IS '当前计数窗口的起点（满一小时重新开始）';
COMMENT ON COLUMN notify_recipient_gate.hour_count IS '当前窗口内已放行的次数';

CREATE INDEX idx_notify_recipient_gate_time ON notify_recipient_gate (last_time);

CREATE TABLE notify_channel_usage (
    channel_id uuid NOT NULL,
    day        date NOT NULL,
    sent       int  NOT NULL DEFAULT 0,
    PRIMARY KEY (channel_id, day)
);

COMMENT ON TABLE notify_channel_usage IS '渠道每日用量（运行表，管道写）：短信 / 语音渠道每天（UTC）发出的条数 / 通话数，配额判定与对账用';
COMMENT ON COLUMN notify_channel_usage.channel_id IS '渠道（notify_channel.id）';
COMMENT ON COLUMN notify_channel_usage.day IS '日期（UTC）';
COMMENT ON COLUMN notify_channel_usage.sent IS '当天已发出的次数（发送前预占，发送失败退回）';

CREATE TABLE notify_receipt (
    id              uuid         PRIMARY KEY,
    dispatch_id     uuid         NOT NULL,
    event_id        uuid         NOT NULL,
    channel_id      uuid         NOT NULL,
    biz_id          varchar(64)  NOT NULL,
    user_id         uuid         NULL,
    recipient       varchar(32)  NOT NULL,
    kind            smallint     NOT NULL,
    result          smallint     NOT NULL DEFAULT 0,
    code            varchar(64)  NOT NULL DEFAULT '',
    detail          varchar(255) NOT NULL DEFAULT '',
    duration_s      int          NOT NULL DEFAULT 0,
    digit           varchar(8)   NOT NULL DEFAULT '',
    provider_msg_id varchar(128) NOT NULL DEFAULT '',
    action          varchar(16)  NOT NULL DEFAULT '',
    handled_time    timestamptz  NULL,
    handle_note     varchar(255) NOT NULL DEFAULT '',
    create_time     timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_notify_receipt_kind CHECK (kind IN (1, 2)),
    CONSTRAINT ck_notify_receipt_action CHECK (action IN ('', 'ack'))
);

COMMENT ON TABLE notify_receipt IS '通知回执（运行表，管道写）：供应商回调带回的通话结果与按键；每个任务每种回执至多一行';
COMMENT ON COLUMN notify_receipt.dispatch_id IS '对应的发送任务（notify_dispatch.id）';
COMMENT ON COLUMN notify_receipt.event_id IS '源事件（notify_event.id）';
COMMENT ON COLUMN notify_receipt.channel_id IS '渠道（notify_channel.id）';
COMMENT ON COLUMN notify_receipt.biz_id IS '事件的业务命名空间（消费方按它领取自己的回执）';
COMMENT ON COLUMN notify_receipt.user_id IS '收件号码对应的平台用户；固定号码为 NULL';
COMMENT ON COLUMN notify_receipt.recipient IS '手机号（E.164）';
COMMENT ON COLUMN notify_receipt.kind IS '回执种类：1 通话结果 2 按键';
COMMENT ON COLUMN notify_receipt.result IS '通话结果（kind=1）：1 已接听 2 无人接听 3 忙线 4 拒接 5 关机 / 不在服务区 6 空号 7 其它失败';
COMMENT ON COLUMN notify_receipt.code IS '供应商返回的状态码原文';
COMMENT ON COLUMN notify_receipt.detail IS '供应商返回的状态描述';
COMMENT ON COLUMN notify_receipt.duration_s IS '通话时长（秒）';
COMMENT ON COLUMN notify_receipt.digit IS '按键（kind=2）';
COMMENT ON COLUMN notify_receipt.provider_msg_id IS '供应商侧的通话标识';
COMMENT ON COLUMN notify_receipt.action IS '要求业务方执行的动作：空 = 无；ack = 认领（按了渠道配置的认领键）';
COMMENT ON COLUMN notify_receipt.handled_time IS '业务方处理动作的时间；NULL = 待处理（仅 action 非空的行有意义）';
COMMENT ON COLUMN notify_receipt.handle_note IS '处理结果说明（如：已认领 / 告警已恢复 / 用户无权限）';

CREATE UNIQUE INDEX uk_notify_receipt_dispatch_kind ON notify_receipt (dispatch_id, kind);
CREATE INDEX idx_notify_receipt_pending ON notify_receipt (biz_id, create_time) WHERE action <> '' AND handled_time IS NULL;
CREATE INDEX idx_notify_receipt_time ON notify_receipt (create_time);

CREATE TABLE notify_recall (
    event_id    uuid         PRIMARY KEY,
    reason      varchar(64)  NOT NULL DEFAULT '',
    create_time timestamptz  NOT NULL DEFAULT now()
);

COMMENT ON TABLE notify_recall IS '事件撤回（运行表，core 写、管道读）：业务方声明这个事件不用再通知了（告警已被认领 / 已恢复）；短信与语音渠道发送前检查，命中即跳过，回执触发的重拨同样不再生成';
COMMENT ON COLUMN notify_recall.event_id IS '被撤回的事件（notify_event.id）';
COMMENT ON COLUMN notify_recall.reason IS '撤回原因（如 acked / resolved）';

CREATE INDEX idx_notify_recall_time ON notify_recall (create_time);

CREATE TABLE notify_call_ref (
    channel_id      uuid         NOT NULL,
    provider_msg_id varchar(128) NOT NULL,
    dispatch_id     uuid         NOT NULL,
    create_time     timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (channel_id, provider_msg_id)
);

COMMENT ON TABLE notify_call_ref IS '通话标识对照（运行表，管道写）：语音外呼成功后记下供应商的通话标识对应哪个任务；回调里没有带回任务标识时凭它对回';
COMMENT ON COLUMN notify_call_ref.channel_id IS '渠道（notify_channel.id）';
COMMENT ON COLUMN notify_call_ref.provider_msg_id IS '供应商侧的通话标识';
COMMENT ON COLUMN notify_call_ref.dispatch_id IS '发送任务（notify_dispatch.id）';

CREATE INDEX idx_notify_call_ref_time ON notify_call_ref (create_time);

-- 角色矩阵（同 0021）：管道读写自己的运行表、只读撤回表；core 读回执并回写处理结果、写撤回表。
GRANT SELECT, INSERT, UPDATE, DELETE ON notify_recipient_gate, notify_channel_usage, notify_receipt, notify_call_ref TO notify_pipe_role;
GRANT SELECT, DELETE ON notify_recall TO notify_pipe_role;
GRANT SELECT ON notify_receipt, notify_channel_usage TO notify_core_role;
GRANT UPDATE (handled_time, handle_note) ON notify_receipt TO notify_core_role;
GRANT SELECT, INSERT ON notify_recall TO notify_core_role;
