-- 0199 预置「Reborn 自监控」规则分组与四条只针对本平台自身指标的告警规则。
-- 数据源范围 = 全部启用的数据源（datasource_scope=2），表达式按 job="reborn" 标签 / 平台自身指标名过滤：
-- 在用户自己的数据源上没有匹配序列，不会误告警；因此无论是否部署 observability 都可以安全预置。
-- 配合 observability 自带的 Prometheus（core 按 monitor.self_datasource_url 幂等登记内置数据源），
-- 零外部依赖即可体验「监控 → 告警 → 通知」全链路。指标名与 compose/observability/alerts.yml 一致。
-- 幂等、不覆盖（同 0143 的口径）：分组与规则按固定主键写入，任何唯一键已被占用时整条跳过；
-- 规则只在「分组是本迁移写入的那一行」时写入。预置的是普通规则，可自由编辑、停用、删除。
BEGIN;

INSERT INTO monitor_rule_group (id, parent_id, path, name, description, sort) VALUES
    ('7cca6b50-5fe0-43a8-9bc1-cf5915ea0692', NULL, '/7cca6b50-5fe0-43a8-9bc1-cf5915ea0692/',
     'Reborn 自监控', '平台自身可用性的预置规则（迁移 0199 预置；数据源范围是全部启用的数据源，表达式只匹配本平台自身的指标）', 900)
ON CONFLICT DO NOTHING;

INSERT INTO monitor_rule (id, group_id, name, description, enabled, labels, datasource_scope, datasource_ids,
                          queries, eval_interval_s, for_s, annotations)
SELECT v.id::uuid, g.id, v.name, v.description, true, '{}', 2, '{}', v.queries::jsonb, 60, v.for_s, '{}'
FROM (VALUES
    ('a4dd2d06-8175-4ae4-b2b7-dd43917f74db', 'Reborn 服务不可用',
     '自监控 Prometheus 抓取某个服务连续 2 分钟失败（服务不可用或 /metrics 不通）。查看：docker compose ps / logs <服务名>。',
     '[{"expr":"up{job=\"reborn\"} == 0","severity":3}]', 120),
    ('ac05bcad-1bb2-46bf-9014-ac09508e0353', 'core 后台循环积压停滞',
     'core 某个后台循环最早一条待处理项已等待超过 10 分钟：可能处理不过来，或对应循环分组的进程没有在跑。',
     '[{"expr":"core_loop_backlog_oldest_seconds > 600","severity":2}]', 300),
    ('a7d061ee-3dd7-48f0-aa74-1c05ec89d54a', '通知管道积压停滞',
     '通知管道某条队列最早一条到期项已等待超过 5 分钟：投递渠道可能持续失败，检查渠道健康与死信。',
     '[{"expr":"notify_queue_oldest_age_seconds > 300","severity":2}]', 300),
    ('f4127766-3ae4-4513-b806-f823ea6c8f0d', '通知管道饱和',
     '待路由事件或到期待发任务超过 10000 条（计数在 10001 封顶 = 饱和）：管道已明显积压。',
     '[{"expr":"notify_events_pending > 10000 or notify_dispatch_due > 10000","severity":3}]', 300)
) AS v(id, name, description, queries, for_s)
JOIN monitor_rule_group g ON g.id = '7cca6b50-5fe0-43a8-9bc1-cf5915ea0692'
ON CONFLICT DO NOTHING;

COMMIT;
