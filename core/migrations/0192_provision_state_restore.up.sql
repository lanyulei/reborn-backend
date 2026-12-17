-- 0192 资源编排：恢复到旧的状态版本。
--
-- 状态版本只增不改，「恢复」是把某个旧版本的内容写成一个新的状态版本。这是高危操作（平台记得的资源清单回到过去，
-- 与云上的实际情况可能对不上），所以做成申请 + 审批：
--   core 建申请、审批（批准时同一事务里作废栈的当前计划、把栈置为「需要核对」；申请已批准、尚未恢复完之前不接受
--   新的运行）；执行引擎在栈没有锁也没有在途运行时取出旧版本、写成新的状态版本并把申请标为已恢复。
-- core 仍然读不到状态内容：申请里只有序号与摘要。

CREATE TABLE provision_state_restore (
    id            uuid         PRIMARY KEY,
    stack_id      uuid         NOT NULL REFERENCES provision_stack (id),
    serial        bigint       NOT NULL,
    sha256        char(64)     NOT NULL,
    status        varchar(16)  NOT NULL DEFAULT 'pending',
    reason        varchar(512) NOT NULL,
    fail_reason   varchar(255) NOT NULL DEFAULT '',
    request_user  uuid         NOT NULL,
    review_user   uuid         NULL,
    review_note   varchar(512) NOT NULL DEFAULT '',
    review_time   timestamptz  NULL,
    result_serial bigint       NOT NULL DEFAULT 0,
    create_time   timestamptz  NOT NULL DEFAULT now(),
    done_time     timestamptz  NULL,
    CONSTRAINT ck_provision_state_restore_status CHECK (status IN ('pending', 'approved', 'restored', 'rejected', 'failed')),
    CONSTRAINT ck_provision_state_restore_serial CHECK (serial > 0)
);
COMMENT ON TABLE provision_state_restore IS '状态版本恢复申请：把栈的状态恢复到某个旧版本，须另一人批准，由执行引擎写成新的状态版本';
COMMENT ON COLUMN provision_state_restore.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_state_restore.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_state_restore.serial IS '要恢复到的状态版本的平台序号 provision_state_version.serial';
COMMENT ON COLUMN provision_state_restore.sha256 IS '申请时那个状态版本的摘要：恢复时核对仍是同一份内容';
COMMENT ON COLUMN provision_state_restore.status IS '状态：pending=待审批 approved=已批准、等引擎恢复 restored=已恢复 rejected=已驳回或取消 failed=恢复失败（原因见 fail_reason）';
COMMENT ON COLUMN provision_state_restore.reason IS '申请理由';
COMMENT ON COLUMN provision_state_restore.fail_reason IS '恢复失败的原因';
COMMENT ON COLUMN provision_state_restore.request_user IS '申请人用户 ID';
COMMENT ON COLUMN provision_state_restore.review_user IS '审批人（或取消人）用户 ID';
COMMENT ON COLUMN provision_state_restore.review_note IS '审批说明';
COMMENT ON COLUMN provision_state_restore.review_time IS '审批时间';
COMMENT ON COLUMN provision_state_restore.result_serial IS '恢复后新写入的状态版本的平台序号；未恢复为 0';
COMMENT ON COLUMN provision_state_restore.create_time IS '申请时间';
COMMENT ON COLUMN provision_state_restore.done_time IS '恢复完成或失败的时间';
-- 一个栈同一时刻至多一份未了结的申请：并发申请由它收口。
CREATE UNIQUE INDEX uk_provision_state_restore_open ON provision_state_restore (stack_id) WHERE status IN ('pending', 'approved');
CREATE INDEX idx_provision_state_restore_stack ON provision_state_restore (stack_id, create_time DESC);
-- 引擎领取已批准的申请。
CREATE INDEX idx_provision_state_restore_approved ON provision_state_restore (review_time) WHERE status = 'approved';

-- core：建申请、读、改审批列；引擎：读、写恢复结果。
GRANT SELECT, INSERT ON provision_state_restore TO provision_core_role;
GRANT UPDATE (status, review_user, review_note, review_time) ON provision_state_restore TO provision_core_role;
GRANT SELECT ON provision_state_restore TO provision_engine_role;
GRANT UPDATE (status, fail_reason, result_serial, done_time) ON provision_state_restore TO provision_engine_role;

-- 待审批通知的预置模板（路由沿用 0189 的内置路由 provision.*）。幂等：已有同一事件的模板不覆盖。
INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000193', 'default', 'provision.state_restore.pending_approval', '*', 'text',
 '状态版本恢复待审批：{{.Payload.stack_name}}',
 '资源栈 {{.Payload.stack_name}}{{if .Payload.env}}（{{.Payload.env}}）{{end}}{{if .Payload.production}}［生产环境］{{end}} 有一份状态版本恢复申请等待审批：从第 {{.Payload.current_serial}} 版恢复到第 {{.Payload.serial}} 版。
理由：{{.Payload.reason}}
批准后当前的变更计划会作废，栈要重新核对之后才能继续变更。
资源栈：{{.Payload.url}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name = 'notify_template';
