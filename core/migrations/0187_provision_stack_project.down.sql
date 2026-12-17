-- 0187 回滚：去掉资源栈的归属项目与运行的执行镜像。回滚后全部栈回到「有菜单权限即可见」。

ALTER TABLE provision_run DROP COLUMN IF EXISTS executor_image;
DROP INDEX IF EXISTS idx_provision_stack_project;
ALTER TABLE provision_stack DROP COLUMN IF EXISTS project_id;

REVOKE SELECT, INSERT, UPDATE, DELETE ON system_service_instance FROM provision_engine_role;
