-- 0187 资源编排一期补全：资源栈归属交付项目（数据范围）、运行记录执行镜像、引擎登记实例心跳。
--
--   provision_stack.project_id    栈归属的交付项目（持续交付域的 cicd_project.id；跨域引用不设外键）。
--                                  NULL = 没有归属项目：有菜单权限的人都能看到（存量栈保持原样，升级前后可见性不变）。
--                                  归属了项目的栈，谁能看、谁能改按该项目里角色的档位判定（查看 / 开发 / 发布 / 项目管理）。
--   provision_run.executor_image  执行这次运行用的执行镜像（节点在结束请求里上报；按摘要固定）。
--                                  事后能查出某次运行用的是哪一份 OpenTofu 与 provider。
--
-- 写入分工不变：project_id 由 core 写；executor_image 由引擎写（补一列的更新权限）。
-- 执行引擎进程一直按 kit/bootstrap 的口径往实例登记表（system_service_instance）写心跳，但它的数据库角色此前
-- 没有这张表的权限，系统状态页因此看不到它：这里补上授权，与其它数据面的引擎角色同一口径。
-- 幂等：列或索引已存在时跳过。

ALTER TABLE provision_stack ADD COLUMN IF NOT EXISTS project_id uuid NULL;
COMMENT ON COLUMN provision_stack.project_id IS '栈归属的交付项目 cicd_project.id；NULL = 没有归属项目，有菜单权限的人都能看到';

CREATE INDEX IF NOT EXISTS idx_provision_stack_project ON provision_stack (project_id) WHERE delete_time IS NULL AND project_id IS NOT NULL;

ALTER TABLE provision_run ADD COLUMN IF NOT EXISTS executor_image varchar(512) NOT NULL DEFAULT '';
COMMENT ON COLUMN provision_run.executor_image IS '执行这次运行用的执行镜像（按摘要固定）；不用容器时为空';

GRANT UPDATE (executor_image) ON provision_run TO provision_engine_role;

GRANT SELECT, INSERT, UPDATE, DELETE ON system_service_instance TO provision_engine_role;
