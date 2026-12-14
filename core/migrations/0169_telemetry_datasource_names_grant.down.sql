-- 0169 回滚：收回名称清单接口的授权（接口随代码下线后，留着的授权行只是无效数据）。

DELETE FROM system_permission WHERE operation = 'telemetry.datasource.list_datasource_names';
DELETE FROM system_grant WHERE resource_type = 'api' AND resource_code = 'telemetry.datasource.list_datasource_names';
