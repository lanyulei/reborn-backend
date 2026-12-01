-- 0101 内置流程（6 个）、工单分类（5 个）与工单模板（16 个）：开箱即用。
--
-- 设计口径：
--   * 审批找负责人，办理找部门成员：发起部门的负责人（本级没有则向上找）审批，工单模板上配置的处理部门的成员办理。
--     系统管理员不出现在任何环节；找不到人时流程停住，不会自动通过。
--   * 表单尽量选平台里的真实数据（资源、角色、容器集群、值班表、作业模板）；角色类申请通过后系统自动绑定角色。
--   * 需要「处理部门」的模板预置为停用：新装机没有部门，启用时会校验处理部门存在且找得到人。配了自动绑定角色的
--     模板同样预置为停用：启用前要在角色字段里圈定可以申请哪些角色。预置为启用的只有「通用审批申请」「值班调整申请」。
--   * 告警 / 故障转工单、复盘改进项、容器平台代提这些自动提单的路径不填表单：对应模板没有必填字段。
--
-- 全部按固定 ID 预置、builtin = true：内置的可以修改（模板、流程还可以停用），不能删除。重复执行安全，不覆盖已有
-- 数据：流程标识、分类名称、模板名称已被占用（用户自建，或旧版本预置的同名内容）时不建；模板绑定的内置流程不可用时
-- 不建；分类名被占用时内置模板挂到同名分类下。流程图与随图保存的设计器结构（graph.design）由前端设计器的数据模型
-- 生成，打开即可可视化编辑。
--
-- 新装机默认值（只对「库里只有预置的超管一个用户」的库生效，存量库不动）：
--   * 作业中心的审批流程指向「部门负责人审批」；
--   * 默认角色（每个新用户自动绑定）获得「我的工单」与「提交工单」——否则普通用户看不到提单入口。

-- ---------------------------------------------------------------------------
-- 流程定义：先写定义（草稿 = 流程图），再由草稿生成版本 1。标识被占用时两条都不写。
-- ---------------------------------------------------------------------------
-- builtin_leader_approval：部门负责人审批
INSERT INTO workflow_definition (id, key, name, category, description, status, draft, revision, published_version,
	published_version_id, create_time, update_time, builtin)
SELECT '018f3e1a-0cf1-7000-8000-000000000001', 'builtin_leader_approval', '部门负责人审批', '审批', '发起人所在部门的负责人审批，一步；本级没有负责人时向上找。通用审批、角色申请、值班调整等内置模板用它，作业审批默认也用它。找不到审批人时流程停住，不会自动通过。', 1, $flow${"nodes":[{"id":"start","type":"start","name":"发起"},{"id":"approve","type":"userTask","name":"部门负责人审批","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"deptLeader","level":1}]},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"id":"end","type":"end","name":"结束"}],"edges":[{"id":"e1","source":"start","target":"approve"},{"id":"e2","source":"approve","target":"end"}],"settings":{"admins":[]},"design":{"nodes":[{"kind":"task","id":"approve","name":"部门负责人审批","assignee":{"mode":"any","onEmpty":"block"},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}}],"admins":[],"slim":1}}$flow$, 1, 1,
	'018f3e1a-0cf2-7000-8000-000000000001', now(), now(), true
WHERE NOT EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_leader_approval' AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM workflow_definition WHERE id = '018f3e1a-0cf1-7000-8000-000000000001');
INSERT INTO workflow_definition_version (id, definition_id, version, graph, create_time)
SELECT '018f3e1a-0cf2-7000-8000-000000000001', '018f3e1a-0cf1-7000-8000-000000000001', 1, draft, now() FROM workflow_definition
	WHERE id = '018f3e1a-0cf1-7000-8000-000000000001' AND published_version_id = '018f3e1a-0cf2-7000-8000-000000000001'
	AND NOT EXISTS (SELECT 1 FROM workflow_definition_version WHERE id = '018f3e1a-0cf2-7000-8000-000000000001');

-- builtin_two_level_approval：两级审批
INSERT INTO workflow_definition (id, key, name, category, description, status, draft, revision, published_version,
	published_version_id, create_time, update_time, builtin)
SELECT '018f3e1a-0cf1-7000-8000-000000000002', 'builtin_two_level_approval', '两级审批', '审批', '发起部门负责人审批后，再由上级部门的负责人审批；发起部门没有上级时跳过第二级。', 1, $flow${"nodes":[{"id":"start","type":"start","name":"发起"},{"id":"approve","type":"userTask","name":"部门负责人审批","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"deptLeader","level":1}]},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"id":"approve_upper","type":"userTask","name":"上级负责人审批","assignee":{"mode":"any","onEmpty":"skip","rules":[{"kind":"deptLeader","level":2}]},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"id":"end","type":"end","name":"结束"}],"edges":[{"id":"e1","source":"start","target":"approve"},{"id":"e2","source":"approve","target":"approve_upper"},{"id":"e3","source":"approve_upper","target":"end"}],"settings":{"admins":[]},"design":{"nodes":[{"kind":"task","id":"approve","name":"部门负责人审批","assignee":{"mode":"any","onEmpty":"block"},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"kind":"task","id":"approve_upper","name":"上级负责人审批","assignee":{"mode":"any","onEmpty":"skip"},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}}],"admins":[],"slim":1}}$flow$, 1, 1,
	'018f3e1a-0cf2-7000-8000-000000000002', now(), now(), true
WHERE NOT EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_two_level_approval' AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM workflow_definition WHERE id = '018f3e1a-0cf1-7000-8000-000000000002');
INSERT INTO workflow_definition_version (id, definition_id, version, graph, create_time)
SELECT '018f3e1a-0cf2-7000-8000-000000000002', '018f3e1a-0cf1-7000-8000-000000000002', 1, draft, now() FROM workflow_definition
	WHERE id = '018f3e1a-0cf1-7000-8000-000000000002' AND published_version_id = '018f3e1a-0cf2-7000-8000-000000000002'
	AND NOT EXISTS (SELECT 1 FROM workflow_definition_version WHERE id = '018f3e1a-0cf2-7000-8000-000000000002');

-- builtin_request_handle：审批后办理
INSERT INTO workflow_definition (id, key, name, category, description, status, draft, revision, published_version,
	published_version_id, create_time, update_time, builtin)
SELECT '018f3e1a-0cf1-7000-8000-000000000003', 'builtin_request_handle', '审批后办理', '申请', '发起部门负责人审批后，由工单模板上配置的处理部门的成员办理（任一人处理即可）。账号开通、资源开通、作业执行等申请用它。', 1, $flow${"nodes":[{"id":"start","type":"start","name":"发起"},{"id":"approve","type":"userTask","name":"部门负责人审批","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"deptLeader","level":1}]},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"id":"handle","type":"userTask","name":"处理部门办理","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"handlerDeptMember"}]},"timeout":{"value":2,"unit":"day","workTime":true,"action":"remind"}},{"id":"end","type":"end","name":"结束"}],"edges":[{"id":"e1","source":"start","target":"approve"},{"id":"e2","source":"approve","target":"handle"},{"id":"e3","source":"handle","target":"end"}],"settings":{"admins":[]},"design":{"nodes":[{"kind":"task","id":"approve","name":"部门负责人审批","assignee":{"mode":"any","onEmpty":"block"},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"kind":"task","id":"handle","name":"处理部门办理","assignee":{"mode":"any","onEmpty":"block"},"timeout":{"value":2,"unit":"day","workTime":true,"action":"remind"}}],"admins":[],"slim":1}}$flow$, 1, 1,
	'018f3e1a-0cf2-7000-8000-000000000003', now(), now(), true
WHERE NOT EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_request_handle' AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM workflow_definition WHERE id = '018f3e1a-0cf1-7000-8000-000000000003');
INSERT INTO workflow_definition_version (id, definition_id, version, graph, create_time)
SELECT '018f3e1a-0cf2-7000-8000-000000000003', '018f3e1a-0cf1-7000-8000-000000000003', 1, draft, now() FROM workflow_definition
	WHERE id = '018f3e1a-0cf1-7000-8000-000000000003' AND published_version_id = '018f3e1a-0cf2-7000-8000-000000000003'
	AND NOT EXISTS (SELECT 1 FROM workflow_definition_version WHERE id = '018f3e1a-0cf2-7000-8000-000000000003');

-- builtin_handler_approval：处理部门审批
INSERT INTO workflow_definition (id, key, name, category, description, status, draft, revision, published_version,
	published_version_id, create_time, update_time, builtin)
SELECT '018f3e1a-0cf1-7000-8000-000000000004', 'builtin_handler_approval', '处理部门审批', '审批', '由工单模板上配置的处理部门的负责人审批。容器平台的变更审批与自助申请、集群权限申请用它。', 1, $flow${"nodes":[{"id":"start","type":"start","name":"发起"},{"id":"approve","type":"userTask","name":"处理部门负责人审批","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"handlerDeptLeader"}]},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"id":"end","type":"end","name":"结束"}],"edges":[{"id":"e1","source":"start","target":"approve"},{"id":"e2","source":"approve","target":"end"}],"settings":{"admins":[]},"design":{"nodes":[{"kind":"task","id":"approve","name":"处理部门负责人审批","assignee":{"mode":"any","onEmpty":"block"},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}}],"admins":[],"slim":1}}$flow$, 1, 1,
	'018f3e1a-0cf2-7000-8000-000000000004', now(), now(), true
WHERE NOT EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_handler_approval' AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM workflow_definition WHERE id = '018f3e1a-0cf1-7000-8000-000000000004');
INSERT INTO workflow_definition_version (id, definition_id, version, graph, create_time)
SELECT '018f3e1a-0cf2-7000-8000-000000000004', '018f3e1a-0cf1-7000-8000-000000000004', 1, draft, now() FROM workflow_definition
	WHERE id = '018f3e1a-0cf1-7000-8000-000000000004' AND published_version_id = '018f3e1a-0cf2-7000-8000-000000000004'
	AND NOT EXISTS (SELECT 1 FROM workflow_definition_version WHERE id = '018f3e1a-0cf2-7000-8000-000000000004');

-- builtin_handler_handle：处理部门处理
INSERT INTO workflow_definition (id, key, name, category, description, status, draft, revision, published_version,
	published_version_id, create_time, update_time, builtin)
SELECT '018f3e1a-0cf1-7000-8000-000000000005', 'builtin_handler_handle', '处理部门处理', '处理', '不审批，由工单模板上配置的处理部门的成员直接处理（任一人处理即可）。咨询、事件工单、任务与改进项用它。', 1, $flow${"nodes":[{"id":"start","type":"start","name":"发起"},{"id":"handle","type":"userTask","name":"处理部门处理","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"handlerDeptMember"}]},"timeout":{"value":2,"unit":"day","workTime":true,"action":"remind"}},{"id":"end","type":"end","name":"结束"}],"edges":[{"id":"e1","source":"start","target":"handle"},{"id":"e2","source":"handle","target":"end"}],"settings":{"admins":[]},"design":{"nodes":[{"kind":"task","id":"handle","name":"处理部门处理","assignee":{"mode":"any","onEmpty":"block"},"timeout":{"value":2,"unit":"day","workTime":true,"action":"remind"}}],"admins":[],"slim":1}}$flow$, 1, 1,
	'018f3e1a-0cf2-7000-8000-000000000005', now(), now(), true
WHERE NOT EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_handler_handle' AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM workflow_definition WHERE id = '018f3e1a-0cf1-7000-8000-000000000005');
INSERT INTO workflow_definition_version (id, definition_id, version, graph, create_time)
SELECT '018f3e1a-0cf2-7000-8000-000000000005', '018f3e1a-0cf1-7000-8000-000000000005', 1, draft, now() FROM workflow_definition
	WHERE id = '018f3e1a-0cf1-7000-8000-000000000005' AND published_version_id = '018f3e1a-0cf2-7000-8000-000000000005'
	AND NOT EXISTS (SELECT 1 FROM workflow_definition_version WHERE id = '018f3e1a-0cf2-7000-8000-000000000005');

-- builtin_change：生产变更
INSERT INTO workflow_definition (id, key, name, category, description, status, draft, revision, published_version,
	published_version_id, create_time, update_time, builtin)
SELECT '018f3e1a-0cf1-7000-8000-000000000006', 'builtin_change', '生产变更', '变更', '发起部门负责人审批；高风险变更加一级上级负责人审批；处理部门负责人审批后由发起人实施，最后由处理部门的成员验证。', 1, $flow${"nodes":[{"id":"start","type":"start","name":"发起"},{"id":"approve","type":"userTask","name":"部门负责人审批","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"deptLeader","level":1}]},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"id":"risk","type":"exclusiveGateway"},{"id":"approve_upper","type":"userTask","name":"上级负责人审批","assignee":{"mode":"any","onEmpty":"skip","rules":[{"kind":"deptLeader","level":2}]},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"id":"risk_join","type":"exclusiveGateway"},{"id":"review","type":"userTask","name":"处理部门负责人审批","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"handlerDeptLeader"}]},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"id":"implement","type":"userTask","name":"发起人实施","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"initiator"}]}},{"id":"verify","type":"userTask","name":"处理部门验证","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"handlerDeptMember","excludeInitiator":true}]},"timeout":{"value":2,"unit":"day","workTime":true,"action":"remind"}},{"id":"end","type":"end","name":"结束"}],"edges":[{"id":"e1","source":"start","target":"approve"},{"id":"e2","source":"approve","target":"risk"},{"id":"in_risk_high","source":"risk","target":"approve_upper","condition":"form[\"risk_level\"] == \"high\"","priority":1},{"id":"e4","source":"approve_upper","target":"risk_join"},{"id":"in_risk_other","source":"risk","target":"risk_join","isDefault":true},{"id":"e6","source":"risk_join","target":"review"},{"id":"e7","source":"review","target":"implement"},{"id":"e8","source":"implement","target":"verify"},{"id":"e9","source":"verify","target":"end"}],"settings":{"admins":[]},"design":{"nodes":[{"kind":"task","id":"approve","name":"部门负责人审批","assignee":{"mode":"any","onEmpty":"block"},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"kind":"branch","id":"risk","mode":"exclusive","branches":[{"id":"risk_high","name":"高风险","condition":{"mode":"builder","join":"&&","rows":[{"field":"risk_level","op":"==","value":"high","valueType":"string"}],"expr":""},"nodes":[{"kind":"task","id":"approve_upper","name":"上级负责人审批","assignee":{"mode":"any","onEmpty":"skip"},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}}],"end":{"type":"join"}},{"id":"risk_other","name":"其他","isDefault":true,"nodes":[],"end":{"type":"join"}}]},{"kind":"task","id":"review","name":"处理部门负责人审批","assignee":{"mode":"any","onEmpty":"block"},"timeout":{"value":1,"unit":"day","workTime":true,"action":"remind"}},{"kind":"task","id":"implement","name":"发起人实施","assignee":{"mode":"any","onEmpty":"block"}},{"kind":"task","id":"verify","name":"处理部门验证","assignee":{"mode":"any","onEmpty":"block"},"timeout":{"value":2,"unit":"day","workTime":true,"action":"remind"}}],"admins":[],"slim":1}}$flow$, 1, 1,
	'018f3e1a-0cf2-7000-8000-000000000006', now(), now(), true
WHERE NOT EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_change' AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM workflow_definition WHERE id = '018f3e1a-0cf1-7000-8000-000000000006');
INSERT INTO workflow_definition_version (id, definition_id, version, graph, create_time)
SELECT '018f3e1a-0cf2-7000-8000-000000000006', '018f3e1a-0cf1-7000-8000-000000000006', 1, draft, now() FROM workflow_definition
	WHERE id = '018f3e1a-0cf1-7000-8000-000000000006' AND published_version_id = '018f3e1a-0cf2-7000-8000-000000000006'
	AND NOT EXISTS (SELECT 1 FROM workflow_definition_version WHERE id = '018f3e1a-0cf2-7000-8000-000000000006');

-- ---------------------------------------------------------------------------
-- 工单分类：名称已被占用时不建，内置模板改挂到同名的分类下。
-- ---------------------------------------------------------------------------
INSERT INTO ticket_category (id, name, description, sort, builtin)
SELECT '018f3e1a-0cf3-7000-8000-000000000001', '通用服务', '通用审批、咨询与服务请求、账号开通', 10, true
WHERE NOT EXISTS (SELECT 1 FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000001')
	AND NOT EXISTS (SELECT 1 FROM ticket_category WHERE name = '通用服务' AND delete_time IS NULL);

INSERT INTO ticket_category (id, name, description, sort, builtin)
SELECT '018f3e1a-0cf3-7000-8000-000000000002', '权限与资源', '角色、资源与集群的权限申请，资源的开通、变更与下线，运维作业的执行申请', 20, true
WHERE NOT EXISTS (SELECT 1 FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000002')
	AND NOT EXISTS (SELECT 1 FROM ticket_category WHERE name = '权限与资源' AND delete_time IS NULL);

INSERT INTO ticket_category (id, name, description, sort, builtin)
SELECT '018f3e1a-0cf3-7000-8000-000000000003', '变更管理', '生产环境变更的申请与审批', 30, true
WHERE NOT EXISTS (SELECT 1 FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000003')
	AND NOT EXISTS (SELECT 1 FROM ticket_category WHERE name = '变更管理' AND delete_time IS NULL);

INSERT INTO ticket_category (id, name, description, sort, builtin)
SELECT '018f3e1a-0cf3-7000-8000-000000000004', '故障与值班', '事件的处理、复盘改进项与值班调整', 40, true
WHERE NOT EXISTS (SELECT 1 FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000004')
	AND NOT EXISTS (SELECT 1 FROM ticket_category WHERE name = '故障与值班' AND delete_time IS NULL);

INSERT INTO ticket_category (id, name, description, sort, builtin)
SELECT '018f3e1a-0cf3-7000-8000-000000000005', '容器平台', 'Kubernetes 集群的变更审批与自助申请（由容器平台自动提单）', 50, true
WHERE NOT EXISTS (SELECT 1 FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000005')
	AND NOT EXISTS (SELECT 1 FROM ticket_category WHERE name = '容器平台' AND delete_time IS NULL);

-- ---------------------------------------------------------------------------
-- 工单模板：绑定的内置流程可用才建；名称已被占用时不建。
-- ---------------------------------------------------------------------------
-- 通用审批申请（编号前缀 BAPPROV；启用）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000001',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000001' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '通用服务' AND delete_time IS NULL LIMIT 1)),
	'通用审批申请', '需要留痕的审批：由提单人所在部门的负责人审批。', 'builtin_leader_approval', 'BAPPROV',
	$form$[{"code":"summary","name":"事由","type":"string","required":true,"rule":{"maxLen":128},"placeholder":"一句话说明要审批的事项","width":"full"},{"code":"detail","name":"详细说明","type":"text","required":true,"rule":{"maxLen":4000}},{"code":"expect_time","name":"期望完成日期","type":"date","rule":{},"description":"不填表示没有明确期限"},{"code":"attachments","name":"附件","type":"file","rule":{},"multiple":true}]$form$::jsonb,
	1, 10, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	2, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_leader_approval' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000001')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '通用审批申请' AND delete_time IS NULL);

-- 咨询 / 服务请求（编号前缀 BSRVREQ；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000002',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000001' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '通用服务' AND delete_time IS NULL LIMIT 1)),
	'咨询 / 服务请求', '咨询问题或提出服务需求：由处理部门的成员解答、处理。启用前请选择处理部门。', 'builtin_handler_handle', 'BSRVREQ',
	$form$[{"code":"detail","name":"问题或需求","type":"text","required":true,"rule":{"maxLen":4000}},{"code":"expect_time","name":"期望完成日期","type":"date","rule":{},"description":"不填表示没有明确期限"},{"code":"attachments","name":"附件","type":"file","rule":{},"multiple":true}]$form$::jsonb,
	0, 20, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	1, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_handler_handle' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000002')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '咨询 / 服务请求' AND delete_time IS NULL);

-- 账号开通申请（编号前缀 BACCOUNT；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000003',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000001' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '通用服务' AND delete_time IS NULL LIMIT 1)),
	'账号开通申请', '为新成员开通平台账号：部门负责人审批后由处理部门开通。启用前请选择处理部门。', 'builtin_request_handle', 'BACCOUNT',
	$form$[{"code":"user_name","name":"姓名","type":"string","required":true,"rule":{"maxLen":64}},{"code":"login_name","name":"登录名","type":"string","rule":{"maxLen":64},"description":"不填由办理人按规范生成"},{"code":"email","name":"邮箱","type":"string","rule":{"maxLen":128},"format":"email"},{"code":"phone","name":"手机号","type":"string","rule":{"maxLen":32},"format":"phone"},{"code":"dept","name":"所属部门","type":"dept","required":true,"rule":{}},{"code":"roles","name":"需要的角色","type":"ref","rule":{},"source":"role","multiple":true,"description":"办理人开通账号时据此绑定"},{"code":"reason","name":"申请事由","type":"text","required":true,"rule":{"maxLen":2000}},{"code":"expire_time","name":"使用期限","type":"date","rule":{},"description":"不填表示长期有效；到期不会自动回收，仅供审批与后续清理参考"}]$form$::jsonb,
	0, 30, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	2, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_request_handle' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000003')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '账号开通申请' AND delete_time IS NULL);

-- 生产变更申请（编号前缀 BCHANGE；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000004',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000003' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '变更管理' AND delete_time IS NULL LIMIT 1)),
	'生产变更申请', '生产环境的变更：部门负责人审批，高风险加上级审批，处理部门负责人审批后实施并验证。启用前请选择处理部门。', 'builtin_change', 'BCHANGE',
	$form$[{"code":"summary","name":"变更标题","type":"string","required":true,"rule":{"maxLen":255},"width":"full"},{"code":"change_type","name":"变更类型","type":"enum","required":true,"rule":{},"enumValues":["normal","standard","emergency"],"enumLabels":{"normal":"普通变更","standard":"标准变更","emergency":"紧急变更"}},{"code":"risk_level","name":"风险等级","type":"enum","required":true,"rule":{},"enumValues":["low","medium","high"],"enumLabels":{"low":"低","medium":"中","high":"高"},"description":"高风险变更会多一级上级负责人审批"},{"code":"resources","name":"涉及的资源","type":"ref","rule":{},"source":"ci","multiple":true,"refScope":"own","width":"full","description":"只能选择自己有权查看的资源"},{"code":"start_time","name":"计划开始时间","type":"datetime","required":true,"rule":{}},{"code":"end_time","name":"计划结束时间","type":"datetime","required":true,"rule":{}},{"code":"impact","name":"影响范围","type":"text","required":true,"rule":{"maxLen":2000}},{"code":"plan","name":"实施步骤","type":"text","required":true,"rule":{"maxLen":4000}},{"code":"rollback_plan","name":"回滚方案","type":"text","required":true,"rule":{"maxLen":4000}},{"code":"verify_plan","name":"验证方案","type":"text","rule":{"maxLen":2000}},{"code":"attachments","name":"附件","type":"file","rule":{},"multiple":true}]$form$::jsonb,
	0, 40, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	2, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_change' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000004')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '生产变更申请' AND delete_time IS NULL);

-- 平台角色申请（编号前缀 BROLE；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000005',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000002' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '权限与资源' AND delete_time IS NULL LIMIT 1)),
	'平台角色申请', '申请平台角色：部门负责人审批通过后系统自动绑定。启用前请在「申请的角色」字段里圈定可以申请哪些角色。', 'builtin_leader_approval', 'BROLE',
	$form$[{"code":"roles","name":"申请的角色","type":"ref","required":true,"rule":{},"source":"role","multiple":true},{"code":"reason","name":"申请事由","type":"text","required":true,"rule":{"maxLen":2000}},{"code":"expire_time","name":"使用期限","type":"date","rule":{},"description":"不填表示长期有效；到期不会自动回收，仅供审批与后续清理参考"}]$form$::jsonb,
	0, 50, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	1, true, '{"kind":"bind_role","roleField":"roles"}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_leader_approval' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000005')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '平台角色申请' AND delete_time IS NULL);

-- 资源权限申请（编号前缀 BRESACC；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000006',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000002' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '权限与资源' AND delete_time IS NULL LIMIT 1)),
	'资源权限申请', '申请查看或管理某些资源：资源的可见范围按角色配置，所以同时选择要申请的角色；部门负责人审批、处理部门确认后系统自动绑定角色。启用前请选择处理部门并圈定可以申请的角色。', 'builtin_request_handle', 'BRESACC',
	jsonb_set($form$[{"code":"resources","name":"申请的资源","type":"ref","required":true,"rule":{},"source":"ci","multiple":true,"description":"说明要访问哪些资源，供审批人判断"},{"code":"roles","name":"申请的角色","type":"ref","required":true,"rule":{},"source":"role","multiple":true,"description":"数据范围覆盖这些资源的角色"},{"code":"access_level","name":"权限级别","type":"enum","required":true,"rule":{},"enumValues":["view","manage"],"enumLabels":{"view":"只读","manage":"读写"}},{"code":"reason","name":"申请事由","type":"text","required":true,"rule":{"maxLen":2000}},{"code":"expire_time","name":"使用期限","type":"date","rule":{},"description":"不填表示长期有效；到期不会自动回收，仅供审批与后续清理参考"}]$form$::jsonb, '{0}', (SELECT CASE WHEN count(*) = 0 THEN $own${"code":"resources","name":"申请的资源","type":"ref","required":true,"rule":{},"source":"ci","multiple":true,"description":"说明要访问哪些资源，供审批人判断","refScope":"own"}$own$::jsonb
		ELSE jsonb_set($all${"code":"resources","name":"申请的资源","type":"ref","required":true,"rule":{},"source":"ci","multiple":true,"description":"说明要访问哪些资源，供审批人判断","refScope":"all","refModels":[]}$all$::jsonb, '{refModels}', jsonb_agg(m.code ORDER BY m.code)) END
		FROM cmdb_model m WHERE m.builtin AND m.status = 1 AND m.delete_time IS NULL
		AND m.code = ANY (ARRAY['cloud_database', 'cloud_host', 'cloud_lb', 'firewall', 'load_balancer', 'physical_server', 'router', 'switch', 'virtual_machine']))),
	0, 60, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	1, true, '{"kind":"bind_role","roleField":"roles"}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_request_handle' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000006')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '资源权限申请' AND delete_time IS NULL);

-- 资源变更 / 下线申请（编号前缀 BRESCHG；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000007',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000002' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '权限与资源' AND delete_time IS NULL LIMIT 1)),
	'资源变更 / 下线申请', '变更、维护或下线已有资源：部门负责人审批后由处理部门办理。启用前请选择处理部门。', 'builtin_request_handle', 'BRESCHG',
	$form$[{"code":"resources","name":"涉及的资源","type":"ref","required":true,"rule":{},"source":"ci","multiple":true,"refScope":"own","description":"只能选择自己有权查看的资源"},{"code":"change_kind","name":"操作类型","type":"enum","required":true,"rule":{},"enumValues":["config","maintenance","retire","other"],"enumLabels":{"config":"配置变更","maintenance":"进入维护","retire":"下线 / 退役","other":"其他"}},{"code":"detail","name":"详细说明","type":"text","required":true,"rule":{"maxLen":4000}},{"code":"expect_time","name":"期望执行时间","type":"datetime","rule":{}}]$form$::jsonb,
	0, 70, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	1, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_request_handle' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000007')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '资源变更 / 下线申请' AND delete_time IS NULL);

-- 资源开通申请（编号前缀 BRESNEW；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000008',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000002' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '权限与资源' AND delete_time IS NULL LIMIT 1)),
	'资源开通申请', '申请云主机、数据库、域名、证书等资源：部门负责人审批后由处理部门开通。启用前请选择处理部门。', 'builtin_request_handle', 'BRESNEW',
	$form$[{"code":"resource_type","name":"资源类型","type":"enum","required":true,"rule":{},"enumValues":["cloud_host","virtual_machine","physical_server","cloud_database","cloud_lb","cloud_bucket","domain","certificate","other"],"enumLabels":{"cloud_host":"云主机","virtual_machine":"虚拟机","physical_server":"物理机","cloud_database":"云数据库","cloud_lb":"负载均衡","cloud_bucket":"对象存储","domain":"域名","certificate":"证书","other":"其他"}},{"code":"env","name":"环境","type":"enum","required":true,"rule":{},"enumValues":["prod","staging","test","dev","other"],"enumLabels":{"prod":"生产","staging":"预发","test":"测试","dev":"开发","other":"其他"}},{"code":"spec","name":"规格与数量","type":"text","required":true,"rule":{"maxLen":2000},"placeholder":"如：4 核 8G 云主机 2 台，系统盘 100G"},{"code":"purpose","name":"用途","type":"text","required":true,"rule":{"maxLen":2000}},{"code":"expect_time","name":"期望完成日期","type":"date","rule":{},"description":"不填表示没有明确期限"},{"code":"expire_time","name":"使用期限","type":"date","rule":{},"description":"不填表示长期有效；到期不会自动回收，仅供审批与后续清理参考"}]$form$::jsonb,
	0, 80, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	2, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_request_handle' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000008')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '资源开通申请' AND delete_time IS NULL);

-- 作业执行申请（编号前缀 BJOBRUN；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000009',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000002' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '权限与资源' AND delete_time IS NULL LIMIT 1)),
	'作业执行申请', '没有作业权限的人申请执行某个运维作业：部门负责人审批后由处理部门在作业中心执行。启用前请选择处理部门。', 'builtin_request_handle', 'BJOBRUN',
	$form$[{"code":"job","name":"作业模板","type":"ref","required":true,"rule":{},"source":"job_template","refScope":"all"},{"code":"targets","name":"目标主机","type":"text","required":true,"rule":{"maxLen":2000},"placeholder":"说明在哪些主机上执行"},{"code":"params","name":"执行参数","type":"text","rule":{"maxLen":2000}},{"code":"run_time","name":"期望执行时间","type":"datetime","rule":{}},{"code":"reason","name":"申请事由","type":"text","required":true,"rule":{"maxLen":2000}}]$form$::jsonb,
	0, 90, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	1, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_request_handle' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000009')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '作业执行申请' AND delete_time IS NULL);

-- 集群权限申请（编号前缀 BKAUTH；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000010',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000002' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '权限与资源' AND delete_time IS NULL LIMIT 1)),
	'集群权限申请', '申请容器集群或命名空间的访问权限：处理部门负责人审批后授权。启用前请选择处理部门。', 'builtin_handler_approval', 'BKAUTH',
	$form$[{"code":"cluster","name":"集群","type":"ref","required":true,"rule":{},"source":"k8s_cluster","refScope":"all"},{"code":"namespace","name":"命名空间","type":"string","rule":{"maxLen":63},"description":"不填表示整个集群"},{"code":"level","name":"权限级别","type":"enum","required":true,"rule":{},"enumValues":["view","edit","admin"],"enumLabels":{"view":"只读","edit":"读写","admin":"管理"}},{"code":"reason","name":"申请事由","type":"text","required":true,"rule":{"maxLen":2000}},{"code":"expire_time","name":"使用期限","type":"date","rule":{},"description":"不填表示长期有效；到期不会自动回收，仅供审批与后续清理参考"}]$form$::jsonb,
	0, 100, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	2, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_handler_approval' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000010')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '集群权限申请' AND delete_time IS NULL);

-- 事件工单（编号前缀 BEVENT；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000011',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000004' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '故障与值班' AND delete_time IS NULL LIMIT 1)),
	'事件工单', '告警或故障的处理工单：由处理部门的成员处理。可从告警或故障页面转入，也可以手动提单。启用前请选择处理部门。', 'builtin_handler_handle', 'BEVENT',
	$form$[{"code":"detail","name":"问题描述","type":"text","rule":{"maxLen":4000}},{"code":"impact","name":"影响范围","type":"text","rule":{"maxLen":2000}}]$form$::jsonb,
	0, 110, now(), '[{"priority":4,"response":{"value":15,"unit":"minute"},"resolve":{"value":4,"unit":"hour"}},{"priority":3,"response":{"value":30,"unit":"minute"},"resolve":{"value":8,"unit":"hour"}},{"priority":2,"response":{"value":2,"unit":"hour","workTime":true},"resolve":{"value":1,"unit":"day","workTime":true}},{"priority":1,"response":{"value":4,"unit":"hour","workTime":true},"resolve":{"value":3,"unit":"day","workTime":true}}]'::jsonb, '[]'::jsonb, 1, '',
	1, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_handler_handle' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000011')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '事件工单' AND delete_time IS NULL);

-- 任务 / 改进项（编号前缀 BTASK；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000012',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000004' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '故障与值班' AND delete_time IS NULL LIMIT 1)),
	'任务 / 改进项', '需要跟进的任务或复盘改进项：由处理部门的成员处理，可从复盘的改进项转入。启用前请选择处理部门。', 'builtin_handler_handle', 'BTASK',
	$form$[{"code":"detail","name":"任务内容","type":"text","rule":{"maxLen":4000}},{"code":"due_time","name":"截止日期","type":"date","rule":{}}]$form$::jsonb,
	0, 120, now(), '[]'::jsonb, '[]'::jsonb, 1, '',
	1, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_handler_handle' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000012')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '任务 / 改进项' AND delete_time IS NULL);

-- 值班调整申请（编号前缀 BONCALL；启用）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000013',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000004' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '故障与值班' AND delete_time IS NULL LIMIT 1)),
	'值班调整申请', '换班、请假或替班：部门负责人审批，通过后由值班表的管理员调整排班。', 'builtin_leader_approval', 'BONCALL',
	$form$[{"code":"schedule","name":"值班表","type":"ref","required":true,"rule":{},"source":"oncall_schedule","width":"full"},{"code":"adjust_type","name":"调整类型","type":"enum","required":true,"rule":{},"enumValues":["swap","leave","cover"],"enumLabels":{"swap":"换班","leave":"请假","cover":"替班"}},{"code":"counterpart","name":"换班 / 替班对象","type":"user","rule":{},"showWhen":{"field":"adjust_type","values":["swap","cover"]}},{"code":"shift_start","name":"班次开始时间","type":"datetime","required":true,"rule":{}},{"code":"shift_end","name":"班次结束时间","type":"datetime","required":true,"rule":{}},{"code":"reason","name":"事由","type":"text","required":true,"rule":{"maxLen":2000}}]$form$::jsonb,
	1, 130, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	2, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_leader_approval' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000013')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '值班调整申请' AND delete_time IS NULL);

-- K8s 变更审批（编号前缀 BKCHANGE；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000014',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000005' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '容器平台' AND delete_time IS NULL LIMIT 1)),
	'K8s 变更审批', '集群上写操作的审批工单，由容器平台在发起变更时自动创建，不需要手动提单。启用前请选择处理部门，再到集群设置里选用它。', 'builtin_handler_approval', 'BKCHANGE',
	$form$[{"code":"summary","name":"一句话说明","type":"string","rule":{"maxLen":255},"placeholder":"一句话说明要做什么"},{"code":"cluster","name":"集群","type":"string","rule":{"maxLen":255}},{"code":"namespace","name":"命名空间","type":"string","rule":{"maxLen":255}},{"code":"target","name":"目标对象","type":"string","rule":{"maxLen":255},"description":"资源类型与名称，如 Deployment/default/nginx"},{"code":"detail","name":"详细内容","type":"text","rule":{"maxLen":4000}},{"code":"link","name":"变更单链接","type":"string","rule":{"maxLen":255}},{"code":"reason","name":"申请理由","type":"text","rule":{"maxLen":4000}}]$form$::jsonb,
	0, 140, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	2, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_handler_approval' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000014')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = 'K8s 变更审批' AND delete_time IS NULL);

-- 申请命名空间与配额（编号前缀 BKNSREQ；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000015',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000005' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '容器平台' AND delete_time IS NULL LIMIT 1)),
	'申请命名空间与配额', '在集群上申请命名空间与资源配额，由容器平台自动创建，审批通过后平台自动执行。启用前请选择处理部门，再到容器平台设置里选用它。', 'builtin_handler_approval', 'BKNSREQ',
	$form$[{"code":"summary","name":"一句话说明","type":"string","rule":{"maxLen":255},"placeholder":"一句话说明要做什么"},{"code":"cluster","name":"集群","type":"string","rule":{"maxLen":255}},{"code":"namespace","name":"命名空间","type":"string","rule":{"maxLen":255}},{"code":"target","name":"目标对象","type":"string","rule":{"maxLen":255},"description":"资源类型与名称，如 Deployment/default/nginx"},{"code":"detail","name":"详细内容","type":"text","rule":{"maxLen":4000}},{"code":"link","name":"变更单链接","type":"string","rule":{"maxLen":255}},{"code":"reason","name":"申请理由","type":"text","rule":{"maxLen":4000}}]$form$::jsonb,
	0, 150, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	2, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_handler_approval' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000015')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '申请命名空间与配额' AND delete_time IS NULL);

-- 申请集群权限（编号前缀 BKACCESS；停用，启用前须先配置）
INSERT INTO ticket_template (id, category_id, name, description, workflow_key, number_prefix, form, status, sort,
	update_time, sla, sla_escalate, ci_link, icon, form_columns, builtin, complete_action)
SELECT '018f3e1a-0cf4-7000-8000-000000000016',
	COALESCE((SELECT id FROM ticket_category WHERE id = '018f3e1a-0cf3-7000-8000-000000000005' AND delete_time IS NULL),
	(SELECT id FROM ticket_category WHERE name = '容器平台' AND delete_time IS NULL LIMIT 1)),
	'申请集群权限', '在容器平台里自助申请集群权限时自动创建，审批通过后平台自动授权。启用前请选择处理部门，再到容器平台设置里选用它。', 'builtin_handler_approval', 'BKACCESS',
	$form$[{"code":"summary","name":"一句话说明","type":"string","rule":{"maxLen":255},"placeholder":"一句话说明要做什么"},{"code":"cluster","name":"集群","type":"string","rule":{"maxLen":255}},{"code":"namespace","name":"命名空间","type":"string","rule":{"maxLen":255}},{"code":"target","name":"目标对象","type":"string","rule":{"maxLen":255},"description":"资源类型与名称，如 Deployment/default/nginx"},{"code":"detail","name":"详细内容","type":"text","rule":{"maxLen":4000}},{"code":"link","name":"变更单链接","type":"string","rule":{"maxLen":255}},{"code":"reason","name":"申请理由","type":"text","rule":{"maxLen":4000}}]$form$::jsonb,
	0, 160, now(), '[]'::jsonb, '[]'::jsonb, 0, '',
	2, true, '{}'::jsonb
WHERE EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_handler_approval' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE id = '018f3e1a-0cf4-7000-8000-000000000016')
	AND NOT EXISTS (SELECT 1 FROM ticket_template WHERE name = '申请集群权限' AND delete_time IS NULL);

-- ---------------------------------------------------------------------------
-- 新装机默认值（存量库不动；管理员已经配置过的不覆盖）
-- ---------------------------------------------------------------------------
-- 作业中心的审批流程：还没有配置时指向「部门负责人审批」。
UPDATE job_policy SET approval_workflow_key = 'builtin_leader_approval', version = version + 1, update_time = now()
WHERE approval_workflow_key = ''
	AND EXISTS (SELECT 1 FROM workflow_definition WHERE key = 'builtin_leader_approval' AND builtin AND status = 1
		AND published_version_id IS NOT NULL AND delete_time IS NULL)
	AND NOT EXISTS (SELECT 1 FROM "system_user" WHERE delete_time IS NULL AND id <> '01a1b987-129c-7186-9a25-92bd159a765f');

-- 默认角色的工单权限：「我的工单」页面及其「提交工单」元素，连同它们的接口（接口权限在两张表里存的都是操作码
-- = full method 的 md5）。只在默认角色还没有任何授权时写入。
CREATE TEMP TABLE builtin_default_grant ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
CROSS JOIN (VALUES
    ('menu', 'ticket.mine'),
    ('element', 'ticket.mine.create'),
    ('api', md5('/system.v1.DeptService/ListDepts')),
    ('api', md5('/ticket.v1.TicketCatalogService/GetTemplate')),
    ('api', md5('/ticket.v1.TicketCatalogService/ListCatalog')),
    ('api', md5('/ticket.v1.TicketService/AddTicketComment')),
    ('api', md5('/ticket.v1.TicketService/CreateTicket')),
    ('api', md5('/ticket.v1.TicketService/GetTicket')),
    ('api', md5('/ticket.v1.TicketService/ListFieldOptions')),
    ('api', md5('/ticket.v1.TicketService/ListMyTickets')),
    ('api', md5('/ticket.v1.TicketService/ListTicketComments')),
    ('api', md5('/ticket.v1.TicketService/RateTicket')),
    ('api', md5('/ticket.v1.TicketService/UpdateTicketForm')),
    ('api', md5('/workflow.v1.WorkflowConfigService/CreateDelegation')),
    ('api', md5('/workflow.v1.WorkflowConfigService/DeleteDelegation')),
    ('api', md5('/workflow.v1.WorkflowConfigService/ListMyDelegations')),
    ('api', md5('/workflow.v1.WorkflowInstanceService/CancelInstance')),
    ('api', md5('/workflow.v1.WorkflowInstanceService/GetInstance')),
    ('api', md5('/workflow.v1.WorkflowTaskService/AddSignTask')),
    ('api', md5('/workflow.v1.WorkflowTaskService/ApproveTask')),
    ('api', md5('/workflow.v1.WorkflowTaskService/DelegateTask')),
    ('api', md5('/workflow.v1.WorkflowTaskService/ListCcTasks')),
    ('api', md5('/workflow.v1.WorkflowTaskService/ListDoneTasks')),
    ('api', md5('/workflow.v1.WorkflowTaskService/ListReturnTargets')),
    ('api', md5('/workflow.v1.WorkflowTaskService/ListTodoTasks')),
    ('api', md5('/workflow.v1.WorkflowTaskService/ListUserCandidates')),
    ('api', md5('/workflow.v1.WorkflowTaskService/RejectTask')),
    ('api', md5('/workflow.v1.WorkflowTaskService/ReturnTask')),
    ('api', md5('/workflow.v1.WorkflowTaskService/TransferTask'))
) AS v(kind, code)
WHERE r.code = 'default' AND r.builtin AND r.delete_time IS NULL
	AND NOT EXISTS (SELECT 1 FROM "system_user" WHERE delete_time IS NULL AND id <> '01a1b987-129c-7186-9a25-92bd159a765f')
	AND NOT EXISTS (SELECT 1 FROM system_grant g WHERE g.role_id = r.id)
	AND NOT EXISTS (SELECT 1 FROM system_permission p WHERE p.role_id = r.id);

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM builtin_default_grant
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM builtin_default_grant WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;
