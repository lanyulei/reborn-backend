-- 0196 回滚：从预置角色 builtin_ops 上收回校验集群连通性的接口权限。

DELETE FROM system_grant
WHERE role_id = '01a1b987-129c-7186-9a25-92bd159a7671'
  AND resource_type = 'api' AND resource_code = 'k8s.cluster.check_cluster';

DELETE FROM system_permission
WHERE role_id = '01a1b987-129c-7186-9a25-92bd159a7671'
  AND operation = 'k8s.cluster.check_cluster';
