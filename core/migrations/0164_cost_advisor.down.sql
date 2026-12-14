-- 0164 回滚：删到期与闲置的两张表、预置的通知路由与模板，以及各角色上这个页面的授权。条目与忽略记录随表删除。
DELETE FROM system_grant WHERE resource_code LIKE 'cost.advisor%';
DELETE FROM system_permission WHERE operation LIKE 'cost.advisor.%';

DELETE FROM notify_template WHERE id = '018f3e1a-0cb3-7000-8000-000000000165';
DELETE FROM notify_route WHERE id = '018f3e1a-0cb1-7000-8000-000000000164';

DROP TABLE IF EXISTS cost_finding;
DROP TABLE IF EXISTS cost_advisor_setting;
