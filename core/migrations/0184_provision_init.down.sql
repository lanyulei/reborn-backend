-- 0184 down：删除资源编排的全部表（表级授权随 DROP TABLE 一并清除）。
-- 角色 provision_engine_role / provision_core_role 保留：角色是集群级对象，可能被其它库引用（同 0070）。

DROP TABLE IF EXISTS provision_pending_state;
DROP TABLE IF EXISTS provision_stack_resource;
DROP TABLE IF EXISTS provision_state_version;
DROP TABLE IF EXISTS provision_destroy_permit;
DROP TABLE IF EXISTS provision_approval;
DROP TABLE IF EXISTS provision_plan;
DROP TABLE IF EXISTS provision_run_event;
DROP TABLE IF EXISTS provision_run_log;
DROP TABLE IF EXISTS provision_run_blob;
DROP TABLE IF EXISTS provision_run;
DROP TABLE IF EXISTS provision_runner;
DROP TABLE IF EXISTS provision_stack_reference;
DROP TABLE IF EXISTS provision_revision;
DROP TABLE IF EXISTS provision_stack;
DROP TABLE IF EXISTS provision_template_version;
DROP TABLE IF EXISTS provision_template;
DROP TABLE IF EXISTS provision_account;
DROP TABLE IF EXISTS provision_control;
