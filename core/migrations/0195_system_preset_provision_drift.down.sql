-- 0195 回滚：从四个预置角色上收回带外变更的接口与页面元素（只动 0143 以固定主键写入的那几行角色），删除预置模板。

DELETE FROM system_grant
WHERE role_id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND resource_code IN ('provision.drift.list', 'provision.drift.list_resolutions', 'provision.drift.list_waivers', 'provision.drift.audit_cursors', 'provision.stack.resolve_drift', 'provision.drift.resolve', 'provision.drift.cancel', 'provision.stack.review_drift', 'provision.drift.approve', 'provision.drift.reject', 'provision.stack.remove_waiver', 'provision.drift.remove_waiver');

DELETE FROM system_permission
WHERE role_id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND operation IN ('provision.drift.list', 'provision.drift.list_resolutions', 'provision.drift.list_waivers', 'provision.drift.audit_cursors', 'provision.stack.resolve_drift', 'provision.drift.resolve', 'provision.drift.cancel', 'provision.stack.review_drift', 'provision.drift.approve', 'provision.drift.reject', 'provision.stack.remove_waiver', 'provision.drift.remove_waiver');

DELETE FROM notify_template WHERE id = '018f3e1a-0cb3-7000-8000-000000000195';
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name = 'notify_template';
