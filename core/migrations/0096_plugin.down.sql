-- 回滚前须先删除（或改回内置提供方）provider 超过 16 个字符的采集源，否则收窄列宽会失败。
ALTER TABLE cmdb_sync_source ALTER COLUMN provider TYPE varchar(16);
COMMENT ON COLUMN cmdb_sync_source.provider IS 'aliyun / vmware（kit/cmdbcontract）';
DROP TABLE IF EXISTS plugin_instance;
DROP TABLE IF EXISTS plugin_item;
DROP TABLE IF EXISTS plugin_bundle;
