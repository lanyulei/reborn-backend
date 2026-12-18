-- 0197 回退：删掉新表与新列（引擎与 core 须先回退到不读这些列的版本）。
DROP TABLE IF EXISTS cmdb_event_outbox;
DROP INDEX IF EXISTS idx_cmdb_ci_stack_tag;
DELETE FROM cmdb_model_field
 WHERE code = 'cloud_tags' AND owner = 'sync'
   AND model_code IN ('cloud_host', 'cloud_database', 'cloud_disk', 'cloud_vpc', 'cloud_subnet', 'cloud_eip', 'cloud_security_group');
DROP INDEX IF EXISTS idx_provision_account_orphan_scan;
DROP INDEX IF EXISTS idx_provision_account_inventory_dirty;
ALTER TABLE provision_account DROP COLUMN IF EXISTS managed_source_id, DROP COLUMN IF EXISTS orphan_scan_time,
    DROP COLUMN IF EXISTS inventory_dirty_time;
ALTER TABLE provision_drift_resolution DROP COLUMN IF EXISTS variables, DROP COLUMN IF EXISTS revision_id;
ALTER TABLE provision_drift DROP COLUMN IF EXISTS adopt_values, DROP COLUMN IF EXISTS adopt_blocker;
ALTER TABLE provision_stack_resource DROP COLUMN IF EXISTS depends_on;
