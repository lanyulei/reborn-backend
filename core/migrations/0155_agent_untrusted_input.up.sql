-- 0155 智能体：记下「任务输入 / 读到的数据里带有平台内用户可写的自由文本」。
--
-- 背景：自主运行里登记在自动放行清单内的低风险写操作不等人裁决。此前只有读过外部数据（MCP）的运行才一律交给人；
-- 由告警 / 工单 / 故障事件构造任务提示的运行，以及读了工单正文 / 评论、故障时间线、知识库正文、对象作用域记忆的运行，
-- 同样可能被这些文字里夹带的指令带偏，却仍然自动放行。
--
-- 这里加的是比「读过外部数据」（agent_run.input_tainted / assistant_conversation.tainted）轻的一档：只让写操作不再
-- 自动放行（交给人裁决），不影响读工具、写记忆（待复核）与登记跟进。两列都只增、缺省 false：存量运行与会话保持原行为，
-- 旧版程序不认识这两列也照常工作。
ALTER TABLE agent_run ADD COLUMN IF NOT EXISTS input_untrusted boolean NOT NULL DEFAULT false;
COMMENT ON COLUMN agent_run.input_untrusted IS '任务输入里带有平台内用户可写的自由文本（由告警 / 工单 / 故障事件构造、非绑定账号本人自定义的手动提示、上游运行读过这类内容）：数据面开局即不自动放行写操作';

ALTER TABLE assistant_conversation ADD COLUMN IF NOT EXISTS untrusted boolean NOT NULL DEFAULT false;
COMMENT ON COLUMN assistant_conversation.untrusted IS '会话读过平台内用户可写的自由文本（工单正文 / 评论、故障时间线、知识库正文、对象作用域的记忆等）或任务输入带这类内容：之后的写操作不自动放行、交给人裁决';
