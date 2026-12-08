-- 0144 回退：只删除没被动过的内置智能体及其手动触发器、内置账号；改过的、启用过的、跑过的一律保留。
--
-- 「没被动过」= 定义没有修改人（接口的每次修改都会写 update_user）、未删除、仍停用、没有运行记录，
-- 且名下只有迁移预置的那一个未改动的手动触发器。账号只在没有修改人、没有角色 / 部门 / 会话、
-- 也没有任何智能体（含已删除的）还指向它时删除。

CREATE TEMP TABLE _builtin_agent_untouched ON COMMIT DROP AS
SELECT d.id FROM agent_definition d
WHERE d.id = ANY (ARRAY['018f3e1a-5b12-7000-8000-000000000001', '018f3e1a-5b12-7000-8000-000000000002', '018f3e1a-5b12-7000-8000-000000000003', '018f3e1a-5b12-7000-8000-000000000004']::uuid[])
  AND d.update_user IS NULL AND d.update_time = d.create_time AND d.delete_time IS NULL AND NOT d.enabled
  AND NOT EXISTS (SELECT 1 FROM agent_run r WHERE r.agent_id = d.id)
  AND NOT EXISTS (SELECT 1 FROM agent_trigger t WHERE t.agent_id = d.id
                  AND (t.id <> ALL (ARRAY['018f3e1a-5b13-7000-8000-000000000001', '018f3e1a-5b13-7000-8000-000000000002', '018f3e1a-5b13-7000-8000-000000000003', '018f3e1a-5b13-7000-8000-000000000004']::uuid[]) OR t.update_user IS NOT NULL OR t.update_time <> t.create_time OR t.kind <> 'manual'));

DELETE FROM agent_trigger WHERE agent_id IN (SELECT id FROM _builtin_agent_untouched);
DELETE FROM agent_definition WHERE id IN (SELECT id FROM _builtin_agent_untouched);
DROP TABLE _builtin_agent_untouched;

DELETE FROM "system_user" u
WHERE u.id = '018f3e1a-5b10-7000-8000-000000000001'::uuid AND u.username = 'builtin_agent' AND u.update_user IS NULL AND u.update_time = u.create_time AND u.delete_time IS NULL AND u.password = '!'
  AND NOT EXISTS (SELECT 1 FROM agent_definition d WHERE d.user_id = u.id)
  AND NOT EXISTS (SELECT 1 FROM system_user_role x WHERE x.user_id = u.id)
  AND NOT EXISTS (SELECT 1 FROM system_user_dept x WHERE x.user_id = u.id)
  AND NOT EXISTS (SELECT 1 FROM system_dept_leader x WHERE x.user_id = u.id)
  AND NOT EXISTS (SELECT 1 FROM system_refresh_token x WHERE x.user_id = u.id);
