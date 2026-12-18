-- 0202 回滚：从四个预置角色上收回资源编排三期的接口与页面元素（只动 0143 以固定主键写入的那几行角色）。

DELETE FROM system_grant
WHERE role_id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND resource_code IN ('provision.stack.abort_transfer', 'provision.stack.delete_state_op', 'provision.stack.detach', 'provision.stack.export_state', 'provision.stack.forget', 'provision.stack.get_transfer', 'provision.stack.import', 'provision.stack.import_orphan', 'provision.stack.import_state', 'provision.stack.inspect_state', 'provision.stack.list_state_ops', 'provision.stack.list_transfers', 'provision.stack.transfer', 'provision.template.catalog', 'provision.template.options', 'provision.template.pricing', 'provision.template.validate');

DELETE FROM system_permission
WHERE role_id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND operation IN ('provision.stack.abort_transfer', 'provision.stack.delete_state_op', 'provision.stack.detach', 'provision.stack.export_state', 'provision.stack.forget', 'provision.stack.get_transfer', 'provision.stack.import', 'provision.stack.import_orphan', 'provision.stack.import_state', 'provision.stack.inspect_state', 'provision.stack.list_state_ops', 'provision.stack.list_transfers', 'provision.stack.transfer', 'provision.template.catalog', 'provision.template.options', 'provision.template.pricing', 'provision.template.validate');
