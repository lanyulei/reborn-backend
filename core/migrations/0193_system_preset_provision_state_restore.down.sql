-- 0193 回滚：从四个预置角色上收回状态版本恢复的接口与页面元素（只动 0143 以固定主键写入的那几行角色）。

DELETE FROM system_grant
WHERE role_id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND resource_code IN ('provision.stack.list_state_restores', 'provision.stack.restore_state', 'provision.stack.request_state_restore', 'provision.stack.review_state_restore', 'provision.stack.approve_state_restore', 'provision.stack.reject_state_restore');

DELETE FROM system_permission
WHERE role_id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND operation IN ('provision.stack.list_state_restores', 'provision.stack.restore_state', 'provision.stack.request_state_restore', 'provision.stack.review_state_restore', 'provision.stack.approve_state_restore', 'provision.stack.reject_state_restore');
