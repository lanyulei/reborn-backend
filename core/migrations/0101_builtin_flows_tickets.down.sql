-- 0101 回退：撤销作业审批的默认指向，再删除内置模板、分类与流程。已被工单 / 流程实例引用的内置内容不删
-- （外键，也确实还在用），仍被模板绑定的内置流程不删，其余照常回退。默认角色的工单权限不回退：升级之后管理员可能
-- 已经在它上面改过授权，无法区分。
UPDATE job_policy SET approval_workflow_key = '', version = version + 1, update_time = now()
WHERE approval_workflow_key = 'builtin_leader_approval';

DELETE FROM ticket_template WHERE builtin AND id = ANY (ARRAY['018f3e1a-0cf4-7000-8000-000000000001', '018f3e1a-0cf4-7000-8000-000000000002', '018f3e1a-0cf4-7000-8000-000000000003', '018f3e1a-0cf4-7000-8000-000000000004', '018f3e1a-0cf4-7000-8000-000000000005', '018f3e1a-0cf4-7000-8000-000000000006', '018f3e1a-0cf4-7000-8000-000000000007', '018f3e1a-0cf4-7000-8000-000000000008', '018f3e1a-0cf4-7000-8000-000000000009', '018f3e1a-0cf4-7000-8000-000000000010', '018f3e1a-0cf4-7000-8000-000000000011', '018f3e1a-0cf4-7000-8000-000000000012', '018f3e1a-0cf4-7000-8000-000000000013', '018f3e1a-0cf4-7000-8000-000000000014', '018f3e1a-0cf4-7000-8000-000000000015', '018f3e1a-0cf4-7000-8000-000000000016']::uuid[])
	AND NOT EXISTS (SELECT 1 FROM ticket_order o WHERE o.template_id = ticket_template.id);

DELETE FROM ticket_category WHERE builtin AND id = ANY (ARRAY['018f3e1a-0cf3-7000-8000-000000000001', '018f3e1a-0cf3-7000-8000-000000000002', '018f3e1a-0cf3-7000-8000-000000000003', '018f3e1a-0cf3-7000-8000-000000000004', '018f3e1a-0cf3-7000-8000-000000000005']::uuid[])
	AND NOT EXISTS (SELECT 1 FROM ticket_template t WHERE t.category_id = ticket_category.id);

CREATE TEMP TABLE builtin_drop_flow ON COMMIT DROP AS
SELECT d.id FROM workflow_definition d
WHERE d.builtin AND d.id = ANY (ARRAY['018f3e1a-0cf1-7000-8000-000000000001', '018f3e1a-0cf1-7000-8000-000000000002', '018f3e1a-0cf1-7000-8000-000000000003', '018f3e1a-0cf1-7000-8000-000000000004', '018f3e1a-0cf1-7000-8000-000000000005', '018f3e1a-0cf1-7000-8000-000000000006']::uuid[])
	AND NOT EXISTS (SELECT 1 FROM workflow_instance i WHERE i.definition_id = d.id)
	AND NOT EXISTS (SELECT 1 FROM ticket_template t WHERE t.workflow_key = d.key AND t.delete_time IS NULL);

DELETE FROM workflow_definition_version WHERE definition_id IN (SELECT id FROM builtin_drop_flow);
DELETE FROM workflow_definition WHERE id IN (SELECT id FROM builtin_drop_flow);
