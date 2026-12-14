-- 0167 回滚：删掉异常检测、定期报告的表与预置通知，收回本次授权。

DELETE FROM system_permission WHERE operation IN (
    'cost.report.query_compare',
    'cost.anomaly.list_anomalies', 'cost.anomaly.get_setting', 'cost.anomaly.handle_anomaly', 'cost.anomaly.reopen_anomaly',
    'cost.anomaly.update_setting',
    'cost.digest.list_plans', 'cost.digest.create_plan', 'cost.digest.update_plan', 'cost.digest.delete_plan', 'cost.digest.send_plan'
);
DELETE FROM system_grant WHERE (resource_type = 'menu' AND resource_code IN ('cost.anomaly', 'cost.digest'))
   OR (resource_type = 'element' AND resource_code IN ('cost.anomaly.manage', 'cost.anomaly.setting', 'cost.digest.manage'))
   OR (resource_type = 'api' AND resource_code IN (
       'cost.report.query_compare',
       'cost.anomaly.list_anomalies', 'cost.anomaly.get_setting', 'cost.anomaly.handle_anomaly', 'cost.anomaly.reopen_anomaly',
       'cost.anomaly.update_setting',
       'cost.digest.list_plans', 'cost.digest.create_plan', 'cost.digest.update_plan', 'cost.digest.delete_plan', 'cost.digest.send_plan'));

DELETE FROM notify_template WHERE id IN ('018f3e1a-0cb3-7000-8000-000000000167', '018f3e1a-0cb3-7000-8000-000000000168');
DELETE FROM notify_route WHERE id IN ('018f3e1a-0cb1-7000-8000-000000000167', '018f3e1a-0cb1-7000-8000-000000000168');

DROP TABLE cost_report_plan;
DROP TABLE cost_anomaly;
DROP TABLE cost_anomaly_setting;
