-- 0160 回滚：删 telemetry 域全部表、DB 角色，以及各角色上本模块的页面 / 接口授权（模块不在了，这些码不再有意义）。
DELETE FROM system_grant WHERE resource_code LIKE 'telemetry.%';
DELETE FROM system_permission WHERE operation LIKE 'telemetry.%';

DROP TABLE IF EXISTS telemetry_query_audit;
DROP TABLE IF EXISTS telemetry_setting;
DROP TABLE IF EXISTS telemetry_saved_query;
DROP TABLE IF EXISTS telemetry_mask_rule;
DROP TABLE IF EXISTS telemetry_link_rule;
DROP TABLE IF EXISTS telemetry_scope_rule;
DROP TABLE IF EXISTS telemetry_datasource_health;
DROP TABLE IF EXISTS telemetry_datasource;

-- 角色还持有 schema 的 CREATE 与两张 system 表的权限，先收回才能删。
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'telemetry_core_role') THEN
        REVOKE CREATE ON SCHEMA public FROM telemetry_core_role;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'telemetry_plane_role') THEN
        REVOKE ALL ON system_key_check, system_service_instance FROM telemetry_plane_role;
    END IF;
END
$$;
DROP ROLE IF EXISTS telemetry_plane_role;
DROP ROLE IF EXISTS telemetry_core_role;
