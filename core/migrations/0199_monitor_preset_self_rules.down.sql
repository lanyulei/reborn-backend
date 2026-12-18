-- 回滚 0199：删除预置的「Reborn 自监控」分组与四条规则（按固定主键硬删；用户后来在同分组下自建的规则不受影响，
-- 但分组删除要求组内没有别的规则——有则先手工处理）。
BEGIN;

DELETE FROM monitor_rule WHERE id IN (
    'a4dd2d06-8175-4ae4-b2b7-dd43917f74db',
    'ac05bcad-1bb2-46bf-9014-ac09508e0353',
    'a7d061ee-3dd7-48f0-aa74-1c05ec89d54a',
    'f4127766-3ae4-4513-b806-f823ea6c8f0d'
);
DELETE FROM monitor_rule_group WHERE id = '7cca6b50-5fe0-43a8-9bc1-cf5915ea0692';

COMMIT;
