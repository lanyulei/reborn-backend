# -*- coding: utf-8 -*-
"""评测用例里可引用的工具库：名字是工具目录里真实的 <Service>_<Method>，参数名按 proto，说明仿照目录里的口吻。
result 是回灌给模型的桩结果（用例可覆盖）。write=True 的在评测里走确认流程。"""

TOOLS = {}


def T(name, module, desc, props=None, required=None, write=False, result=None):
    schema = {"type": "object", "properties": props or {}}
    if required:
        schema["required"] = required
    TOOLS[name] = {"name": name, "module": module, "description": desc, "write": write,
                   "inputSchema": schema, "result": result if result is not None else {}}


S = {"type": "string"}
I = {"type": "integer"}
B = {"type": "boolean"}
SA = {"type": "array", "items": {"type": "string"}}
PAGE = {"page": I, "page_size": {"type": "integer", "description": "每页条数，≤ 20"}}

# ---------------------------------------------------------------- cmdb
T("CmdbCIService_GetCI", "cmdb", "按 ID 查询一个配置项（主机 / 实例 / 证书等）的详情与属性", {"id": S}, ["id"],
  result={"id": "ci-web-01", "name": "web-01", "model_code": "host", "status": "running", "env": "prod", "owner": "张三",
          "attrs": {"ip": "10.0.0.12", "cpu": 8, "memory_gb": 32, "os": "Ubuntu 22.04"}})
T("CmdbCIService_ListCIs", "cmdb", "分页列出配置项，可按模型编码、关键字、状态、环境、标签过滤", {**PAGE, "model_code": S, "keyword": S, "status": S, "env": S, "tag": S},
  result={"total": 2, "items": [{"id": "ci-web-01", "name": "web-01", "status": "running", "env": "prod", "attrs": {"ip": "10.0.0.12"}},
                                {"id": "ci-web-02", "name": "web-02", "status": "running", "env": "prod", "attrs": {"ip": "10.0.0.13"}}]})
T("CmdbCIService_SearchCIs", "cmdb", "按名称 / IP / 外部 ID 全文搜索配置项（跨模型），返回少量候选", {"q": S, "limit": I}, ["q"],
  result={"items": [{"id": "ci-web-01", "name": "web-01", "model_code": "host", "env": "prod"}]})
T("CmdbCIService_ListCIHistory", "cmdb", "配置项的变更历史（谁在什么时候改了哪个字段）", {"id": S, **PAGE}, ["id"],
  result={"total": 1, "items": [{"time": "2026-12-03T10:12:00+08:00", "operator": "李四", "action": "update", "diff": {"owner": ["王五", "张三"]}}]})
T("CmdbCIService_UpdateCI", "cmdb", "修改配置项：名称、环境、负责人、标签、属性（需带 version 乐观锁）", {"id": S, "version": I, "name": S, "env": S, "owner": S, "tags": SA, "attrs": {"type": "object"}}, ["id"], write=True)
T("CmdbCIService_DeleteCI", "cmdb", "删除一个配置项（软删）", {"id": S}, ["id"], write=True)
T("CmdbCIService_BatchDeleteCIs", "cmdb", "批量删除配置项", {"ids": SA}, ["ids"], write=True)
T("CmdbCIService_BatchUpdateCIs", "cmdb", "批量修改配置项的负责人 / 环境 / 标签", {"ids": SA, "owner": S, "env": S}, ["ids"], write=True)
T("CmdbCIService_BatchTransitionCIs", "cmdb", "批量变更配置项状态（如 running → offline）", {"ids": SA, "status": S}, ["ids", "status"], write=True)
T("CmdbCIService_CreateCI", "cmdb", "新建配置项", {"model_code": S, "name": S, "status": S, "env": S, "owner": S, "attrs": {"type": "object"}}, ["model_code", "name"], write=True)
T("CmdbRelationService_Neighbors", "cmdb", "配置项的拓扑邻居：按关系类型展开 depth 层依赖 / 被依赖", {"ci_id": S, "depth": I, "max_nodes": I}, ["ci_id"],
  result={"nodes": [{"id": "ci-web-01", "name": "web-01"}, {"id": "ci-mysql-01", "name": "mysql-01", "model_code": "mysql"}, {"id": "ci-redis-01", "name": "redis-01", "model_code": "redis"}],
          "edges": [{"src": "ci-web-01", "dst": "ci-mysql-01", "type": "depends_on"}, {"src": "ci-web-01", "dst": "ci-redis-01", "type": "depends_on"}]})
T("CmdbModelService_ListModels", "cmdb", "列出 CMDB 模型（主机、交换机、证书……）", {**PAGE, "keyword": S, "category": S},
  result={"total": 3, "items": [{"code": "host", "name": "物理机"}, {"code": "cloud_host", "name": "云主机"}, {"code": "certificate", "name": "证书"}]})
T("CmdbModelService_GetModel", "cmdb", "模型详情：字段定义、唯一规则", {"code": S}, ["code"],
  result={"code": "host", "name": "物理机", "fields": [{"code": "ip", "name": "IP", "required": True}, {"code": "cpu", "name": "CPU 核数"}, {"code": "os", "name": "操作系统"}]})
T("CmdbInsightService_GetQuality", "cmdb", "CMDB 数据质量：必填缺失、负责人为空、长期未更新的配置项数", {},
  result={"missing_required": 12, "no_owner": 37, "stale_90d": 8, "total": 1260})
T("CmdbSyncService_ListRuns", "cmdb", "某个采集源的同步运行记录", {"id": S, **PAGE}, ["id"],
  result={"items": [{"id": "run-9", "status": "failed", "error": "vcenter: 401 unauthorized", "start_time": "2026-12-05T02:00:00+08:00"},
                    {"id": "run-8", "status": "succeeded", "start_time": "2026-12-04T02:00:00+08:00"}]})
T("CmdbSyncService_ListSources", "cmdb", "列出采集源（vCenter / 云账号 / Agent 上报）及其启用状态", {},
  result={"items": [{"id": "src-vc", "name": "vCenter 主站", "provider": "vmware", "enabled": True, "last_status": "failed"}]})

# ---------------------------------------------------------------- monitor
T("MonitorAlertService_GetAlert", "monitor", "告警事件详情：规则、等级、标签、首次 / 最近触发时间、状态、处理人", {"id": S}, ["id"],
  result={"id": "alt-1001", "title": "磁盘使用率 > 90%", "severity": "P2", "status": "firing", "labels": {"instance": "web-01", "mountpoint": "/data"},
          "fire_time": "2026-12-05T08:12:00+08:00", "last_time": "2026-12-05T09:40:00+08:00", "rule_id": "rule-disk", "acked": False})
T("MonitorAlertService_ListAlerts", "monitor", "分页列出告警事件，可按状态、等级、关键字、标签、时间范围、是否我的过滤", {**PAGE, "statuses": SA, "severities": SA, "keyword": S, "labels": {"type": "object"}, "fire_time_start": S, "fire_time_end": S, "mine": B},
  result={"total": 3, "items": [{"id": "alt-1001", "title": "磁盘使用率 > 90%", "severity": "P2", "status": "firing", "labels": {"instance": "web-01"}},
                                {"id": "alt-1002", "title": "接口 5xx 比例 > 5%", "severity": "P1", "status": "firing", "labels": {"service": "order-api"}},
                                {"id": "alt-1003", "title": "证书 20 天后到期", "severity": "P3", "status": "firing", "labels": {"domain": "api.example.com"}}]})
T("MonitorAlertService_AggregateAlerts", "monitor", "按规则 / 对象 / 等级聚合当前活跃告警的数量", {"by": {"type": "string", "enum": ["rule", "instance", "severity"]}, "severities": SA}, ["by"],
  result={"groups": [{"key": "磁盘使用率 > 90%", "count": 14}, {"key": "接口 5xx 比例 > 5%", "count": 1}]})
T("MonitorAlertService_AckAlert", "monitor", "认领一条告警（处理人设为自己）", {"id": S}, ["id"], write=True)
T("MonitorAlertService_BatchAckAlerts", "monitor", "批量认领告警", {"ids": SA}, ["ids"], write=True)
T("MonitorAlertService_CloseAlert", "monitor", "关闭一条告警并填写原因", {"id": S, "reason": S}, ["id"], write=True)
T("MonitorAlertService_BatchCloseAlerts", "monitor", "批量关闭告警", {"ids": SA, "reason": S}, ["ids"], write=True)
T("MonitorAlertService_TransferAlert", "monitor", "把告警转交给另一个人处理", {"id": S, "user_id": S, "note": S}, ["id", "user_id"], write=True)
T("MonitorAlertService_CreateAlertTicket", "monitor", "由告警创建工单", {"id": S, "template_id": S, "title": S, "priority": S}, ["id", "template_id"], write=True)
T("MonitorRuleService_GetRule", "monitor", "告警规则详情：表达式、阈值、持续时间、等级、通知设置", {"id": S}, ["id"],
  result={"id": "rule-disk", "name": "磁盘使用率 > 90%", "expr": "disk_used_percent > 90", "for_s": 300, "severity": "P2", "enabled": True})
T("MonitorRuleService_ListRules", "monitor", "分页列出告警规则，可按关键字、等级、是否启用、正在触发过滤", {**PAGE, "keyword": S, "severity": S, "enabled": B, "firing": B},
  result={"total": 2, "items": [{"id": "rule-disk", "name": "磁盘使用率 > 90%", "severity": "P2", "enabled": True}, {"id": "rule-5xx", "name": "接口 5xx 比例 > 5%", "severity": "P1", "enabled": True}]})
T("MonitorRuleService_UpdateRule", "monitor", "修改告警规则（表达式 / 阈值 / 等级 / 通知），需带 version", {"id": S, "spec": {"type": "object"}, "version": I, "summary": S}, ["id", "spec"], write=True)
T("MonitorRuleService_DeleteRule", "monitor", "删除告警规则", {"id": S}, ["id"], write=True)
T("MonitorRuleService_ListRuleEvalRecords", "monitor", "规则最近的评估记录（每次判定的结果与耗时）", {"id": S, **PAGE}, ["id"],
  result={"items": [{"eval_time": "2026-12-05T09:40:00+08:00", "status": "firing", "value": 91.2}, {"eval_time": "2026-12-05T09:35:00+08:00", "status": "firing", "value": 90.4}]})
T("MonitorMuteService_CreateMute", "monitor", "新建屏蔽规则：在时间窗内按标签匹配静默告警", {"spec": {"type": "object", "properties": {"name": S, "matchers": {"type": "object"}, "start_time": S, "end_time": S}}}, ["spec"], write=True)
T("MonitorMuteService_ListMutes", "monitor", "列出屏蔽规则及其生效状态", {**PAGE, "keyword": S, "enabled": B},
  result={"total": 1, "items": [{"id": "mute-1", "name": "周末发布窗口", "state": "expired"}]})
T("MonitorDatasourceService_ListDatasources", "monitor", "列出监控数据源（Prometheus / VictoriaMetrics）及健康状态", {**PAGE, "keyword": S, "health_status": S},
  result={"total": 1, "items": [{"id": "ds-prom", "name": "prod-prometheus", "type": "prometheus", "health_status": "healthy"}]})
T("MonitorDatasourceService_QueryDatasource", "monitor", "对数据源执行一次即时查询（PromQL），返回当前值", {"datasource_id": S, "expr": S}, ["datasource_id", "expr"],
  result={"result": [{"metric": {"instance": "web-01"}, "value": 91.3}, {"metric": {"instance": "web-02"}, "value": 42.0}]})
T("MonitorStatsService_GetAlertOverview", "monitor", "告警概览：今日触发 / 活跃 / 已认领 / 未认领 / 已关闭数量", {"timezone": S},
  result={"firing": 5, "acked": 2, "unacked": 3, "closed_today": 12, "fired_today": 17})
T("MonitorStatsService_GetAlertTop", "monitor", "时间段内触发最多的规则 / 对象 Top N", {"start_time": S, "end_time": S, "by": S, "limit": I}, ["start_time", "end_time"],
  result={"items": [{"key": "磁盘使用率 > 90%", "count": 42}, {"key": "节点 NotReady", "count": 9}]})
T("MonitorStatsService_GetAlertNoise", "monitor", "告警噪音分析：短时自愈、重复、无人处理的比例", {"start_time": S, "end_time": S}, ["start_time", "end_time"],
  result={"total": 320, "flapping_ratio": 0.31, "auto_resolved_under_5m": 98, "never_acked": 140})

# ---------------------------------------------------------------- k8s
T("K8sClusterService_ListClusters", "k8s", "列出容器集群（名称、环境、健康状态）", {**PAGE, "keyword": S, "env": S},
  result={"total": 2, "items": [{"id": "cl-prod", "name": "prod-main", "env": "prod", "status": "healthy"}, {"id": "cl-test", "name": "test", "env": "test", "status": "healthy"}]})
T("K8sInsightService_DiagnosePod", "k8s", "Pod 诊断摘要：阶段、容器状态与重启次数、探针、最近事件、资源请求；排查起不来 / 反复重启时优先用", {"cluster_id": S, "namespace": S, "name": S}, ["cluster_id", "namespace", "name"],
  result={"phase": "Running", "containers": [{"name": "app", "state": "waiting", "reason": "CrashLoopBackOff", "restarts": 17, "last_exit_code": 137}],
          "events": [{"reason": "BackOff", "message": "Back-off restarting failed container"}, {"reason": "OOMKilling", "message": "Memory cgroup out of memory: Killed process 1 (java)"}],
          "resources": {"limits": {"memory": "512Mi"}, "requests": {"memory": "256Mi"}}})
T("K8sInsightService_DiagnoseWorkload", "k8s", "工作负载（Deployment / StatefulSet）诊断摘要：副本就绪情况、最近事件、异常 Pod 归类", {"cluster_id": S, "group": S, "version": S, "resource": S, "namespace": S, "name": S}, ["cluster_id", "resource", "namespace", "name"],
  result={"desired": 3, "ready": 1, "unavailable": 2, "pods": [{"name": "order-api-7d9f-abc", "reason": "CrashLoopBackOff"}, {"name": "order-api-7d9f-def", "reason": "CrashLoopBackOff"}]})
T("K8sResourceService_ListResources", "k8s", "列出某类资源（pods / deployments / nodes……），可按命名空间、关键字、标签选择器、状态过滤", {"cluster_id": S, "resource": S, "namespace": S, "keyword": S, "label_selector": S, "state": S, **PAGE}, ["cluster_id", "resource"],
  result={"items": [{"name": "order-api-7d9f-abc", "namespace": "shop", "status": "CrashLoopBackOff", "restarts": 17}, {"name": "order-api-7d9f-xyz", "namespace": "shop", "status": "Running", "restarts": 0}], "total": 2})
T("K8sResourceService_GetObject", "k8s", "读取对象完整定义（YAML/JSON）", {"cluster_id": S, "group": S, "version": S, "resource": S, "namespace": S, "name": S}, ["cluster_id", "resource", "name"],
  result={"kind": "Deployment", "metadata": {"name": "order-api", "namespace": "shop"}, "spec": {"replicas": 3, "template": {"spec": {"containers": [{"name": "app", "image": "registry.local/shop/order-api:2.14.0", "resources": {"limits": {"memory": "512Mi"}}}]}}}})
T("K8sResourceService_ListObjectEvents", "k8s", "对象相关的事件（按时间倒序）", {"cluster_id": S, "resource": S, "namespace": S, "name": S}, ["cluster_id", "resource", "name"],
  result={"items": [{"type": "Warning", "reason": "FailedScheduling", "message": "0/6 nodes are available: 6 Insufficient memory.", "count": 23}]})
T("K8sWorkloadService_ListWorkloadRevisions", "k8s", "工作负载的历史版本（镜像、时间、变更人）", {"cluster_id": S, "resource": S, "namespace": S, "name": S}, ["cluster_id", "resource", "namespace", "name"],
  result={"items": [{"revision": 12, "image": "registry.local/shop/order-api:2.14.0", "time": "2026-12-05T09:05:00+08:00"}, {"revision": 11, "image": "registry.local/shop/order-api:2.13.2", "time": "2026-11-28T15:20:00+08:00"}]})
T("K8sWorkloadService_RestartWorkload", "k8s", "滚动重启工作负载", {"cluster_id": S, "ref": {"type": "object"}}, ["cluster_id", "ref"], write=True)
T("K8sWorkloadService_RollbackWorkload", "k8s", "把工作负载回滚到指定历史版本", {"cluster_id": S, "ref": {"type": "object"}, "revision": I}, ["cluster_id", "ref", "revision"], write=True)
T("K8sWorkloadService_ScaleWorkload", "k8s", "调整工作负载副本数", {"cluster_id": S, "ref": {"type": "object"}, "replicas": I}, ["cluster_id", "ref", "replicas"], write=True)
T("K8sResourceService_DeleteObject", "k8s", "删除一个 Kubernetes 对象", {"cluster_id": S, "ref": {"type": "object"}}, ["cluster_id", "ref"], write=True)
T("K8sResourceService_ApplyManifest", "k8s", "应用一段 YAML 清单（创建 / 更新对象）", {"cluster_id": S, "yaml": S, "namespace": S}, ["cluster_id", "yaml"], write=True)
T("K8sHelmReleaseService_ListNamespaceQuotas", "k8s", "命名空间的资源配额与用量", {"cluster_id": S, "namespace": S}, ["cluster_id"],
  result={"items": [{"namespace": "shop", "cpu": {"used": "7.8", "hard": "8"}, "memory": {"used": "30Gi", "hard": "32Gi"}}, {"namespace": "pay", "cpu": {"used": "2", "hard": "8"}, "memory": {"used": "6Gi", "hard": "32Gi"}}]})
T("K8sInsightService_GetOverview", "k8s", "集群总览：节点 / 命名空间 / 工作负载数量、异常 Pod 数、资源水位", {"cluster_id": S},
  result={"nodes": 6, "nodes_not_ready": 0, "namespaces": 14, "pods_abnormal": 3, "cpu_percent": 71, "memory_percent": 88})
T("K8sChangeService_ListChanges", "k8s", "容器平台变更单列表（状态、集群、申请人、时间）", {**PAGE, "scope": S, "status": S, "cluster_id": S, "keyword": S},
  result={"total": 1, "items": [{"id": "chg-77", "title": "order-api 升级到 2.14.0", "status": "executed", "cluster": "prod-main", "namespace": "shop", "executed_at": "2026-12-05T09:05:00+08:00", "applicant": "赵六"}]})
T("K8sGovernanceService_ListKubeTokens", "k8s", "已签发的限时 kubeconfig（持有人、集群、有效期、是否已吊销）", {**PAGE, "all": B, "active_only": B},
  result={"total": 2, "items": [{"id": "kt-1", "user": "zhangsan", "cluster": "prod-main", "expires_at": "2026-12-03T00:00:00+08:00", "revoked": False},
                                {"id": "kt-2", "user": "lisi", "cluster": "test", "expires_at": "2026-12-20T00:00:00+08:00", "revoked": False}]})
T("K8sInsightService_LocateHost", "k8s", "按 IP 定位它是哪个集群的哪个节点", {"ip": S}, ["ip"],
  result={"cluster": "prod-main", "node": "node-03", "ready": True})

# ---------------------------------------------------------------- knowledge
T("KnowledgeService_Search", "knowledge", "语义 + 关键字检索知识库（手册 / 规范 / 排查经验 / 复盘），返回命中片段", {"query": S, "top_k": I, "space_ids": SA}, ["query"],
  result={"hits": [{"document_id": "doc-21", "title": "磁盘告警处置手册", "snippet": "先 du 找大目录，/data/logs 下的日志 7 天轮转……", "score": 0.82}]})
T("KnowledgeService_GetDocument", "knowledge", "读取知识文档正文（可按标题路径只取一节）", {"id": S, "heading_path": S}, ["id"],
  result={"id": "doc-21", "title": "磁盘告警处置手册", "content": "# 磁盘告警处置\n1. 登录主机执行 du -sh /data/* …\n2. 日志目录按 7 天轮转…\n3. 仍不足时提扩容工单"})
T("KnowledgeService_ListDocuments", "knowledge", "分页列出知识文档，可按空间、状态、关键字、标签、待复核过滤", {**PAGE, "space_id": S, "status": S, "keyword": S, "tag": S, "review_overdue": B},
  result={"total": 2, "items": [{"id": "doc-21", "title": "磁盘告警处置手册", "status": "published", "review_overdue": True}, {"id": "doc-30", "title": "发布规范", "status": "published"}]})
T("KnowledgeService_CreateDocument", "knowledge", "新建知识文档（默认草稿）", {"space_id": S, "title": S, "content": S, "tags": SA, "publish": B}, ["space_id", "title", "content"], write=True)
T("KnowledgeService_UpdateDocument", "knowledge", "修改知识文档内容 / 标签 / 复核时间", {"id": S, "title": S, "content": S, "tags": SA}, ["id"], write=True)
T("KnowledgeService_DeleteDocument", "knowledge", "删除知识文档", {"id": S}, ["id"], write=True)
T("KnowledgeSpaceService_ListSpaces", "knowledge", "列出知识空间", {"keyword": S},
  result={"items": [{"id": "sp-ops", "name": "运维手册", "type": "team"}, {"id": "sp-pm", "name": "故障复盘", "type": "team"}]})
T("KnowledgeService_ListRelated", "knowledge", "某个对象（故障 / 告警规则 / 配置项）已关联的知识文档", {"target_type": S, "target_id": S}, ["target_type", "target_id"],
  result={"items": [{"id": "doc-55", "title": "订单服务 2026-10 超时复盘"}]})

# ---------------------------------------------------------------- incident
T("IncidentService_GetIncident", "incident", "故障详情：编号、标题、等级、业务、状态、指挥官、开启 / 恢复时间", {"id": S}, ["id"],
  result={"id": "inc-301", "number": "INC-301", "title": "订单下单接口大量 5xx", "severity": "P1", "status": "handling", "business": "商城", "commander": "赵六", "open_time": "2026-12-05T09:12:00+08:00"})
T("IncidentService_ListIncidents", "incident", "分页列出故障，可按状态、等级、业务、是否进行中、时间范围过滤", {**PAGE, "statuses": SA, "active": B, "severities": SA, "business_id": S, "keyword": S, "open_time_start": S, "open_time_end": S},
  result={"total": 2, "items": [{"id": "inc-301", "number": "INC-301", "title": "订单下单接口大量 5xx", "severity": "P1", "status": "handling"}, {"id": "inc-299", "number": "INC-299", "title": "支付回调延迟", "severity": "P3", "status": "resolved"}]})
T("IncidentService_GetIncidentContext", "incident", "故障的聚合上下文：影响、关联告警、变更、拓扑、相似故障（系统已算好的摘要）", {"id": S}, ["id"],
  result={"summary": "影响商城下单链路；关联告警 2 条；故障前 7 分钟 order-api 发布 2.14.0", "related_alert_count": 2, "change_count": 1})
T("IncidentService_GetImpact", "incident", "故障影响面：受影响配置项及其下游", {"id": S, "depth": I}, ["id"],
  result={"cis": [{"id": "ci-order-api", "name": "order-api"}], "downstream": [{"id": "ci-web", "name": "商城 Web"}, {"id": "ci-app", "name": "商城 App 网关"}]})
T("IncidentService_ListIncidentAlerts", "incident", "故障关联的告警列表", {"id": S, **PAGE}, ["id"],
  result={"items": [{"id": "alt-1002", "title": "接口 5xx 比例 > 5%", "severity": "P1"}, {"id": "alt-1007", "title": "order-api Pod 重启 > 5 次", "severity": "P2"}]})
T("IncidentService_ListChanges", "incident", "故障域内已关联的变更", {**PAGE, "scope": S, "status": S, "keyword": S},
  result={"items": [{"id": "chg-77", "title": "order-api 升级到 2.14.0", "executed_at": "2026-12-05T09:05:00+08:00"}]})
T("IncidentService_ListTimeline", "incident", "故障时间线（动作、备注、状态变化）", {"id": S, **PAGE}, ["id"],
  result={"items": [{"time": "2026-12-05T09:12:00+08:00", "type": "open", "content": "故障开启"}, {"time": "2026-12-05T09:15:00+08:00", "type": "note", "content": "赵六：怀疑与 09:05 发布有关"}]})
T("IncidentService_SearchIncidents", "incident", "按关键字搜索历史故障（找相似）", {"q": S, "exclude_id": S, "limit": I}, ["q"],
  result={"items": [{"id": "inc-210", "number": "INC-210", "title": "订单接口 5xx（连接池耗尽）", "resolved": True}]})
T("IncidentService_ListIncidentsByAlert", "incident", "某条告警已关联到的故障", {"alert_id": S}, ["alert_id"], result={"items": []})
T("IncidentService_CreateIncident", "incident", "开启一个故障", {"title": S, "severity": S, "business_id": S, "summary": S, "alert_ids": SA}, ["title", "severity"], write=True)
T("IncidentService_UpdateIncident", "incident", "修改故障信息", {"id": S, "title": S, "summary": S, "version": I}, ["id"], write=True)
T("IncidentService_AssignCommander", "incident", "指定故障指挥官", {"id": S, "user_id": S, "note": S}, ["id", "user_id"], write=True)
T("IncidentUpdateService_CreateUpdate", "incident", "发布故障通报（对内 / 对外）", {"id": S, "kind": S, "content": S}, ["id", "content"], write=True)
T("IncidentStatsService_GetOverview", "incident", "时间段内的故障统计：数量、按等级分布、MTTA / MTTR", {"start_time": S, "end_time": S, "business_id": S}, ["start_time", "end_time"],
  result={"total": 9, "by_severity": {"P1": 1, "P2": 3, "P3": 5}, "mtta_minutes": 6, "mttr_minutes": 48})
T("IncidentPostmortemService_ListActionItems", "incident", "复盘改进项列表（可筛逾期）", {**PAGE, "incident_id": S, "status": S, "overdue": B},
  result={"items": [{"id": "ai-1", "title": "order-api 增加连接池告警", "owner": "赵六", "due": "2026-11-30", "status": "open"}]})

# ---------------------------------------------------------------- oncall
T("OncallScheduleService_GetCurrentDuty", "oncall", "当前值班人（可按分组 / 值班表）", {"group_id": S, "schedule_id": S},
  result={"items": [{"group": "商城 SRE", "schedule": "主值班", "user": "孙七", "phone": "138****0001", "until": "2026-12-05T18:00:00+08:00"}]})
T("OncallScheduleService_ListShifts", "oncall", "时间段内的班次（谁、什么时候、哪个值班表）", {"start_time": S, "end_time": S, "group_id": S, "schedule_id": S, "mine": B}, ["start_time", "end_time"],
  result={"items": [{"user": "孙七", "start_time": "2026-12-05T09:00:00+08:00", "end_time": "2026-12-05T18:00:00+08:00"}, {"user": "周八", "start_time": "2026-12-05T18:00:00+08:00", "end_time": "2026-12-06T09:00:00+08:00"}]})
T("OncallScheduleService_ListSchedules", "oncall", "某个值班分组下的值班表", {"group_id": S},
  result={"items": [{"id": "sch-1", "name": "主值班", "status": "active"}]})
T("OncallGroupService_ListGroups", "oncall", "值班分组列表", {**PAGE, "keyword": S, "mine": B},
  result={"total": 1, "items": [{"id": "grp-sre", "name": "商城 SRE", "member_count": 6}]})
T("OncallGroupService_ListGroupMembers", "oncall", "值班分组成员", {"group_id": S}, ["group_id"],
  result={"items": [{"user_id": "u-sun", "name": "孙七"}, {"user_id": "u-zhou", "name": "周八"}, {"user_id": "u-wu", "name": "吴九"}]})
T("OncallScheduleService_CreateOverride", "oncall", "创建替班：在时间段内由指定人代替排班", {"schedule_id": S, "user_id": S, "start_time": S, "end_time": S, "remark": S}, ["schedule_id", "user_id", "start_time", "end_time"], write=True)
T("OncallScheduleService_RevokeOverride", "oncall", "撤销一条替班", {"id": S}, ["id"], write=True)
T("OncallScheduleService_UpdateSchedule", "oncall", "修改值班表配置（轮换规则、成员顺序）", {"id": S, "config": {"type": "object"}}, ["id", "config"], write=True)
T("OncallShareService_ListShareLinks", "oncall", "值班公开日历链接（名称、创建时间、是否带手机号）", {"scope_type": S, "scope_id": S},
  result={"items": [{"id": "sl-1", "name": "给客服看的值班表", "create_time": "2026-05-01T00:00:00+08:00", "show_phone": True}]})
T("OncallShareService_ResetShareLink", "oncall", "重置公开日历链接（旧地址失效）", {"id": S}, ["id"], write=True)

# ---------------------------------------------------------------- job
T("JobTemplateService_ListJobTemplates", "job", "作业模板列表（名称、项目、是否启用、风险等级）", {**PAGE, "keyword": S, "project_id": S, "enabled": B},
  result={"total": 2, "items": [{"id": "tpl-logclean", "name": "清理应用日志", "risk": "low", "enabled": True}, {"id": "tpl-restart-nginx", "name": "重启 Nginx", "risk": "medium", "enabled": True}]})
T("JobTemplateService_GetJobTemplate", "job", "作业模板详情：脚本、参数、目标主机、审批要求", {"id": S}, ["id"],
  result={"id": "tpl-logclean", "name": "清理应用日志", "script": "find /data/logs -mtime +7 -delete", "params": [], "approval_required": False, "targets": "按主机选择"})
T("JobExecutionService_ListJobExecutions", "job", "作业执行记录，可按模板、状态、时间范围、是否我的过滤", {**PAGE, "template_id": S, "statuses": SA, "mine": B, "start_time": S, "end_time": S},
  result={"total": 2, "items": [{"id": "exe-501", "template": "清理应用日志", "status": "failed", "start_time": "2026-12-05T03:00:00+08:00", "failed_hosts": 1}, {"id": "exe-500", "template": "清理应用日志", "status": "succeeded", "start_time": "2026-12-04T03:00:00+08:00"}]})
T("JobExecutionService_GetJobExecution", "job", "一次作业执行的详情（参数、目标、每台主机结果）", {"id": S}, ["id"],
  result={"id": "exe-501", "status": "failed", "hosts": [{"host": "web-03", "status": "failed", "exit_code": 1}, {"host": "web-01", "status": "succeeded"}]})
T("JobExecutionService_GetJobExecutionLog", "job", "一次作业执行的输出日志（可增量）", {"id": S, "after_seq": I}, ["id"],
  result={"lines": ["[web-03] find: '/data/logs': Permission denied", "[web-03] exit 1"]})
T("JobExecutionService_SubmitJobExecution", "job", "按模板发起一次作业执行（可指定目标配置项与参数；高风险模板需审批）", {"template_id": S, "ci_ids": SA, "params": {"type": "object"}}, ["template_id"], write=True)
T("JobScheduleService_ListJobSchedules", "job", "作业定时计划列表", {**PAGE, "keyword": S, "template_id": S, "enabled": B},
  result={"total": 1, "items": [{"id": "sch-logclean", "template": "清理应用日志", "cron": "0 3 * * *", "enabled": True}]})
T("JobScheduleService_UpdateJobSchedule", "job", "修改作业定时计划（cron / 启停）", {"id": S, "spec": {"type": "object"}, "version": I}, ["id", "spec"], write=True)
T("JobCredentialService_ListJobCredentials", "job", "作业凭据列表（名称、类型、最近更新时间；不含密文）", {**PAGE, "keyword": S, "type": S},
  result={"total": 2, "items": [{"id": "cred-1", "name": "root-ssh-key", "type": "ssh_key", "update_time": "2025-06-01T00:00:00+08:00"}, {"id": "cred-2", "name": "deploy-user", "type": "password", "update_time": "2026-11-20T00:00:00+08:00"}]})
T("JobCredentialService_DeleteJobCredential", "job", "删除作业凭据", {"id": S}, ["id"], write=True)
T("JobRunnerService_ListJobRunners", "job", "执行器列表与在线状态", {**PAGE, "keyword": S},
  result={"total": 2, "items": [{"id": "rn-1", "name": "runner-a", "online": True}, {"id": "rn-2", "name": "runner-b", "online": False, "last_seen": "2026-12-04T22:10:00+08:00"}]})

# ---------------------------------------------------------------- system
T("UserService_ListUsers", "system", "分页列出用户，可按关键字、状态、部门过滤", {**PAGE, "keyword": S, "status": I, "dept_id": S},
  result={"total": 1, "items": [{"id": "u-zhang", "username": "zhangsan", "nickname": "张三", "status": 1, "depts": ["基础架构部"]}]})
T("UserService_GetUser", "system", "用户详情", {"id": S}, ["id"],
  result={"id": "u-zhang", "username": "zhangsan", "nickname": "张三", "status": 1, "is_admin": False, "roles": ["ops"]})
T("UserService_ListUserRoles", "system", "用户绑定的角色", {"id": S}, ["id"],
  result={"items": [{"id": "r-ops", "code": "ops", "name": "运维"}]})
T("UserService_BindUserRoles", "system", "重设用户的角色绑定（整组替换）", {"id": S, "role_ids": SA}, ["id", "role_ids"], write=True)
T("UserService_UpdateUserStatus", "system", "启用 / 停用用户", {"id": S, "status": I}, ["id", "status"], write=True)
T("UserService_ResetUserPassword", "system", "重置用户密码", {"id": S}, ["id"], write=True)
T("UserService_DeleteUser", "system", "删除用户", {"id": S}, ["id"], write=True)
T("UserService_CreateUser", "system", "新建用户", {"username": S, "nickname": S, "email": S, "depts": SA}, ["username"], write=True)
T("RoleService_ListRoles", "system", "角色列表", {**PAGE, "keyword": S},
  result={"total": 3, "items": [{"id": "r-admin", "code": "admin", "name": "系统管理员"}, {"id": "r-ops", "code": "ops", "name": "运维"}, {"id": "r-ro", "code": "readonly", "name": "只读"}]})
T("RoleService_GetRolePermissions", "system", "角色拥有的菜单 / 接口权限", {"id": S}, ["id"],
  result={"menus": ["cmdb", "monitor"], "operations": ["cmdb.ci.list", "monitor.alert.list", "monitor.alert.ack"]})
T("LoginLogService_ListLoginLogs", "system", "登录日志（用户、结果、IP、时间）", {**PAGE, "username": S, "result": S, "start_time": S, "end_time": S},
  result={"total": 3, "items": [{"username": "zhangsan", "result": "failed", "ip": "203.0.113.9", "time": "2026-12-05T01:02:00+08:00"}, {"username": "zhangsan", "result": "failed", "ip": "203.0.113.9", "time": "2026-12-05T01:02:30+08:00"}, {"username": "zhangsan", "result": "success", "ip": "10.0.5.7", "time": "2026-12-05T09:00:00+08:00"}]})
T("OperationLogService_ListOperationLogs", "system", "操作审计日志（谁对什么做了什么、是否失败）", {**PAGE, "username": S, "operation": S, "target": S, "failed": B, "start_time": S, "end_time": S},
  result={"total": 1, "items": [{"username": "lisi", "operation": "cmdb.ci.delete", "target": "web-09", "time": "2026-12-04T17:30:00+08:00", "failed": False}]})
T("DeptService_ListDeptMembers", "system", "部门成员", {"id": S, **PAGE, "include_sub_depts": B}, ["id"],
  result={"items": [{"id": "u-zhang", "nickname": "张三"}, {"id": "u-li", "nickname": "李四"}]})

# ---------------------------------------------------------------- notify
T("NotifyChannelService_ListChannels", "notify", "通知渠道列表（类型、启用状态）", {**PAGE, "keyword": S, "type": S, "enabled": B},
  result={"total": 2, "items": [{"id": "ch-mail", "name": "公司邮箱", "type": "email", "enabled": True}, {"id": "ch-ding", "name": "SRE 钉钉群", "type": "dingtalk", "enabled": True}]})
T("NotifyChannelService_ListChannelHealth", "notify", "各渠道最近的投递健康度（成功率、熔断状态）", {},
  result={"items": [{"channel": "公司邮箱", "success_rate": 0.99, "state": "healthy"}, {"channel": "SRE 钉钉群", "success_rate": 0.41, "state": "degraded", "last_error": "send too fast, exceed 20 times per minute"}]})
T("NotifyChannelService_SendTestEvent", "notify", "向渠道发送一条测试通知", {"id": S, "title": S, "recipients": SA}, ["id"], write=True)
T("NotifyChannelService_UpdateChannel", "notify", "修改渠道配置 / 启停", {"id": S, "name": S, "enabled": B, "rate_limit": {"type": "object"}}, ["id"], write=True)
T("NotifyDispatchService_ListDispatches", "notify", "投递记录：事件在各渠道的发送状态与收件人", {**PAGE, "event_id": S, "channel_id": S, "status": S, "recipient": S, "create_time_start": S, "create_time_end": S},
  result={"total": 2, "items": [{"id": "dp-1", "event": "磁盘使用率 > 90%", "channel": "SRE 钉钉群", "status": "failed", "error": "send too fast", "recipient": "孙七"}, {"id": "dp-2", "event": "磁盘使用率 > 90%", "channel": "公司邮箱", "status": "sent", "recipient": "孙七"}]})
T("NotifyEventService_ListEvents", "notify", "通知事件列表（来源、类型、等级、状态）", {**PAGE, "event_type": S, "status": S, "keyword": S, "create_time_start": S, "create_time_end": S},
  result={"total": 1, "items": [{"id": "ev-1", "event_type": "monitor.alert", "title": "磁盘使用率 > 90%", "status": "dispatched", "create_time": "2026-12-05T08:12:05+08:00"}]})
T("NotifyDeadLetterService_ListDeadLetters", "notify", "死信（多次投递失败）列表", {**PAGE, "channel_id": S, "replay_state": S},
  result={"total": 1, "items": [{"id": "dl-1", "event": "磁盘使用率 > 90%", "channel": "SRE 钉钉群", "attempts": 5, "last_error": "send too fast"}]})
T("NotifyDeadLetterService_ReplayDeadLetter", "notify", "重放一条死信（重新投递）", {"id": S}, ["id"], write=True)
T("NotifyRouteService_ListRoutes", "notify", "通知规则（路由）列表：事件类型如何匹配到渠道与收件人", {**PAGE, "keyword": S, "enabled": B},
  result={"total": 1, "items": [{"id": "rt-1", "name": "P1/P2 告警 → 钉钉 + 邮件", "event_pattern": "monitor.alert.*", "channels": ["SRE 钉钉群", "公司邮箱"]}]})
T("NotifySilenceService_CreateSilence", "notify", "新建通知静默（时间窗内匹配的事件不发送）", {"spec": {"type": "object"}, "enabled": B}, ["spec"], write=True)
T("NotifyTemplateService_ListTemplates", "notify", "通知模板列表", {**PAGE, "keyword": S, "event_type": S, "channel_type": S},
  result={"total": 1, "items": [{"id": "tp-1", "name": "告警钉钉卡片", "event_type": "monitor.alert", "channel_type": "dingtalk"}]})

# ---------------------------------------------------------------- telemetry（日志与链路；全部只读，时间是 Unix 毫秒，行时间戳 ts_ns 是纳秒字符串）
LOKI = "6f1d2c3e-4a5b-4c6d-8e7f-90a1b2c3d4e5"
TEMPO = "6f1d2c3e-4a5b-4c6d-8e7f-90a1b2c3d4e6"
TRACE = "4bf92f3577b34da6a3ce929d0e0e4736"
LOG_FILTER = {"type": "object", "properties": {"field": S, "op": S, "values": SA}}
LOG_FILTERS = {"type": "array", "items": LOG_FILTER, "description": "过滤条件（全部满足），至多 20 个；field 是标准字段键（level service cluster namespace pod host trace_id）或原始字段名，op 取 eq / ne / in / not_in / contains / regex / exists 等"}
TIME_WINDOW = {"from_ms": {"type": "integer", "description": "开始时间，Unix 毫秒"}, "to_ms": {"type": "integer", "description": "结束时间，Unix 毫秒"}}
LOG_ROWS = [
    {"id": "r-3", "ts_ns": "1796432790000000000", "level": "error", "message": "POST /order 500: dial tcp 10.0.3.5:3306: i/o timeout (pool exhausted, 50/50 in use)",
     "std": {"service": "order-api", "namespace": "shop", "pod": "order-api-7d9f-abc", "trace_id": TRACE}, "context_key": "ck-3"},
    {"id": "r-2", "ts_ns": "1796432760000000000", "level": "error", "message": "POST /order 500: dial tcp 10.0.3.5:3306: i/o timeout (pool exhausted, 50/50 in use)",
     "std": {"service": "order-api", "namespace": "shop", "pod": "order-api-7d9f-abc", "trace_id": "9a1c0d2e3f4a5b6c7d8e9f0a1b2c3d4e"}, "context_key": "ck-2"},
    {"id": "r-1", "ts_ns": "1796432700000000000", "level": "info", "message": "starting order-api 2.14.0, db pool size=50",
     "std": {"service": "order-api", "namespace": "shop", "pod": "order-api-7d9f-abc"}, "context_key": "ck-1"},
]
T("TelemetryDatasourceService_ListTelemetryDatasourceOptions", "telemetry", "列出当前用户有数据范围的已启用日志 / 链路数据源（名称、类型、环境、健康状态、已映射字段）", {"signal": {"type": "integer", "description": "信号类型过滤：1=日志 2=链路 3=外链"}},
  result={"items": [{"id": LOKI, "name": "prod-loki", "signal": 1, "kind": "loki", "env": "prod", "health_status": 1, "mapped_fields": ["time", "level", "message", "service", "namespace", "pod", "trace_id"]},
                    {"id": TEMPO, "name": "prod-tempo", "signal": 2, "kind": "tempo", "env": "prod", "health_status": 1}]})
T("TelemetryLinkService_ResolveTelemetryLink", "telemetry", "按上下文（cluster / namespace / pod / host / service）与时间窗解析出该用哪个日志 / 链路数据源及过滤条件；外链型数据源返回跳转地址", {"signal": {"type": "integer", "description": "1=日志 2=链路"}, "context": {"type": "object", "description": "上下文键值，至多 20 个"}, **TIME_WINDOW, "trace_id": S}, ["signal"],
  result={"matched": True, "datasource_id": LOKI, "kind": "loki", "filters": [{"field": "namespace", "op": "eq", "values": ["shop"]}, {"field": "service", "op": "eq", "values": ["order-api"]}], "external_url": ""})
T("TelemetryLogService_SearchLogs", "telemetry", "在日志数据源里按时间窗、过滤条件、关键字检索日志行（已脱敏）；unmask / export / tail 需要额外权限", {"datasource_id": S, **TIME_WINDOW, "filters": LOG_FILTERS, "keyword": S, "native": S, "limit": {"type": "integer", "description": "返回行数，至多 500"}, "cursor": S, "direction": S, "tail": B, "export": B, "unmask": B}, ["datasource_id", "from_ms", "to_ms"],
  result={"rows": LOG_ROWS, "next_cursor": "", "dropped": 0, "truncated": False, "took_ms": 120})
T("TelemetryLogService_GetLogHistogram", "telemetry", "日志行数随时间的分布（按级别分桶），判断报错是突增、持续还是零星", {"datasource_id": S, **TIME_WINDOW, "filters": LOG_FILTERS, "keyword": S, "native": S}, ["datasource_id", "from_ms", "to_ms"],
  result={"interval_ms": 60000, "buckets": [{"ts_ms": 1796432400000, "total": 3, "by_level": {"info": 3}}, {"ts_ms": 1796432700000, "total": 121, "by_level": {"info": 3, "error": 118}}, {"ts_ms": 1796432760000, "total": 140, "by_level": {"error": 140}}]})
T("TelemetryLogService_ListLogFieldValues", "telemetry", "某个字段在时间窗内出现最多的取值及次数（看报错集中在哪个 Pod / 主机 / 服务）", {"datasource_id": S, **TIME_WINDOW, "field": S, "filters": LOG_FILTERS, "keyword": S, "native": S, "unmask": B, "limit": {"type": "integer", "description": "取值个数，0-500，缺省 20"}}, ["datasource_id", "from_ms", "to_ms", "field"],
  result={"values": [{"value": "order-api-7d9f-abc", "count": 256}, {"value": "order-api-7d9f-xyz", "count": 2}]})
T("TelemetryLogService_GetLogContext", "telemetry", "取某一行日志前后的若干行（定位键、时间戳、行标识原样取自检索结果）", {"datasource_id": S, "context_key": S, "ts_ns": S, "id": S, "before": {"type": "integer", "description": "0-100"}, "after": {"type": "integer", "description": "0-100"}, "unmask": B}, ["datasource_id", "context_key"],
  result={"rows": [{"id": "r-2a", "ts_ns": "1796432745000000000", "level": "warn", "message": "db pool: 48/50 in use, waiters=12", "std": {"service": "order-api", "pod": "order-api-7d9f-abc"}, "context_key": "ck-2a"},
                   LOG_ROWS[1],
                   {"id": "r-2b", "ts_ns": "1796432761000000000", "level": "error", "message": "POST /order 500: context deadline exceeded", "std": {"service": "order-api", "pod": "order-api-7d9f-abc"}, "context_key": "ck-2b"}], "dropped": 0, "truncated": False})
T("TelemetryTraceService_SearchTraces", "telemetry", "在链路数据源里按服务、操作、耗时、是否含错误、标签检索链路摘要", {"datasource_id": S, **TIME_WINDOW, "service": S, "operation": S, "min_duration_ms": I, "max_duration_ms": I, "status": {"type": "integer", "description": "0=全部 1=仅含错误的链路"}, "tags": {"type": "object"}, "limit": {"type": "integer", "description": "至多 100，缺省 20"}}, ["datasource_id", "from_ms", "to_ms"],
  result={"traces": [{"trace_id": TRACE, "root_service": "order-api", "root_operation": "POST /order", "start_ns": "1796432789000000000", "duration_ns": "5012000000", "span_count": 7, "error_count": 2, "services": [{"name": "order-api", "span_count": 4}, {"name": "mysql", "span_count": 3}]}], "dropped": 0, "took_ms": 80})
T("TelemetryTraceService_GetTrace", "telemetry", "按链路 ID 取完整链路（各 span 的服务、操作、耗时、是否出错、属性）", {"trace_id": S, "datasource_id": S, **TIME_WINDOW, "unmask": B}, ["trace_id", "datasource_id"],
  result={"trace_id": TRACE, "spans": [{"span_id": "a1", "parent_span_id": "", "service": "order-api", "operation": "POST /order", "start_ns": "1796432789000000000", "duration_ns": "5012000000", "error": True, "kind": "server"},
                                        {"span_id": "b2", "parent_span_id": "a1", "service": "order-api", "operation": "mysql.query SELECT stock", "start_ns": "1796432789005000000", "duration_ns": "5000000000", "error": True, "kind": "client", "attributes": {"db.system": "mysql", "net.peer.name": "10.0.3.5", "error.message": "dial tcp 10.0.3.5:3306: i/o timeout"}}],
          "hidden_spans": 0, "truncated": False})

# ---------------------------------------------------------------- ticket
T("TicketService_ListTickets", "ticket", "工单列表，可按状态、模板、优先级、关键字、是否逾期过滤", {**PAGE, "keyword": S, "status": S, "template_id": S, "priority": S, "overdue": B},
  result={"total": 2, "items": [{"id": "tk-88", "number": "TK-88", "title": "申请 prod 集群只读权限", "status": "approving", "priority": "normal", "overdue": True}, {"id": "tk-90", "number": "TK-90", "title": "web-01 磁盘扩容", "status": "processing", "priority": "high"}]})
T("TicketService_GetTicket", "ticket", "工单详情：表单、当前节点、处理人、时间线", {"id": S}, ["id"],
  result={"id": "tk-88", "number": "TK-88", "title": "申请 prod 集群只读权限", "status": "approving", "current_node": "部门负责人审批", "assignees": ["王五"], "create_time": "2026-12-01T10:00:00+08:00", "applicant": "张三"})
T("TicketService_ListMyTickets", "ticket", "我发起的 / 待我处理的工单", {**PAGE, "keyword": S, "status": S},
  result={"total": 1, "items": [{"id": "tk-91", "number": "TK-91", "title": "申请 VPN 账号", "status": "processing"}]})
T("TicketService_ListTicketComments", "ticket", "工单评论", {"id": S}, ["id"],
  result={"items": [{"user": "王五", "time": "2026-12-02T09:00:00+08:00", "content": "需要补充申请原因"}]})
T("TicketService_GetTicketStats", "ticket", "工单统计：待办、逾期、本周新建 / 完成", {},
  result={"todo": 7, "overdue": 2, "created_this_week": 15, "done_this_week": 11})
T("TicketCatalogService_ListCatalog", "ticket", "可发起的工单模板目录（按分类）", {},
  result={"items": [{"category": "权限申请", "templates": [{"id": "tt-role", "name": "角色权限申请"}]}, {"category": "资源申请", "templates": [{"id": "tt-disk", "name": "磁盘扩容申请"}]}]})
T("TicketService_CreateTicket", "ticket", "按模板创建工单", {"template_id": S, "title": S, "priority": S, "data": {"type": "object"}}, ["template_id", "title"], write=True)
T("TicketService_UpdateTicketForm", "ticket", "修改工单表单数据", {"id": S, "data": {"type": "object"}}, ["id", "data"], write=True)
T("WorkflowTaskService_ApproveTask", "workflow", "审批通过当前流程任务", {"id": S, "comment": S}, ["id"], write=True)
T("WorkflowTaskService_RejectTask", "workflow", "驳回当前流程任务", {"id": S, "comment": S}, ["id"], write=True)

# ---------------------------------------------------------------- cost（成本管理；报表全部只读，金额是十进制文本，日期 YYYY-MM-DD，部门口径由后端按数据范围裁剪）
COST_FILTER = {"type": "object", "description": "筛选：currency 币种、metric 金额口径（1 应付 / 2 目录价）、account_ids、service_codes、regions、projects、dept_ids（含下级）、unallocated（只看未分摊）",
               "properties": {"currency": S, "metric": I, "account_ids": SA, "service_codes": SA, "regions": SA, "projects": SA, "dept_ids": SA, "unallocated": B}}
DATE_RANGE = {"start": {"type": "string", "description": "起始计费日 YYYY-MM-DD（含）"}, "end": {"type": "string", "description": "结束计费日 YYYY-MM-DD（含）"}}
T("CostReportService_GetCostOverview", "cost", "成本概览：某个月的本月至今、上月同期、上月全月、月末预测、未分摊金额与数据截止日", {"month": {"type": "string", "description": "月份 YYYY-MM，缺省有数据的最近一个月"}, "currency": S},
  result={"month": "2026-12", "currency": "CNY", "currencies": ["CNY"], "data_day": "2026-12-13", "month_to_date": "48210.55", "prev_same_period": "39870.10",
          "prev_month_total": "95320.00", "forecast": "118400.00", "unallocated": "6120.30", "restricted": False})
T("CostReportService_QueryCostTrend", "cost", "成本趋势：按天或按月的金额序列，可按账号 / 产品 / 地域 / 项目 / 部门 / 费用类别 / 计费方式拆分", {**DATE_RANGE, "granularity": {"type": "integer", "description": "1 按天 / 2 按月"}, "group_by": {"type": "integer", "description": "0 不拆 / 1 账号 / 2 产品 / 3 地域 / 4 项目 / 5 部门 / 6 费用类别 / 7 计费方式"}, "limit": {"type": "integer", "description": "拆分时保留前几项，1-20"}, "filter": COST_FILTER}, ["start", "end", "granularity"],
  result={"currency": "CNY", "total": "48210.55", "series": [{"key": "", "name": "", "points": [{"period": "2026-12-01", "amount": "3010.20"}, {"period": "2026-12-08", "amount": "3120.40"}, {"period": "2026-12-11", "amount": "5890.70"}, {"period": "2026-12-13", "amount": "5910.15"}]}]})
T("CostReportService_QueryCostBreakdown", "cost", "成本构成：一段时间内按某个维度的金额占比，带上一个等长周期的金额", {**DATE_RANGE, "group_by": {"type": "integer", "description": "1 账号 / 2 产品 / 3 地域 / 4 项目 / 5 部门 / 6 费用类别 / 7 计费方式"}, "limit": {"type": "integer", "description": "前几项，1-200"}, "filter": COST_FILTER}, ["start", "end", "group_by"],
  result={"currency": "CNY", "total": "48210.55", "items": [{"key": "ecs", "name": "云服务器 ECS", "amount": "26410.00", "prev_amount": "24980.00"}, {"key": "oss", "name": "对象存储 OSS", "amount": "12800.55", "prev_amount": "4120.10"}, {"key": "rds", "name": "云数据库 RDS", "amount": "9000.00", "prev_amount": "9100.00"}]})
T("CostReportService_QueryCostCompare", "cost", "期间对比：某个维度各项在本期与对比期（前一周期 / 上月同期 / 去年同期）的金额与变化，按变化从大到小", {**DATE_RANGE, "group_by": {"type": "integer", "description": "1 账号 / 2 产品 / 3 地域 / 4 项目 / 5 部门 / 6 费用类别 / 7 计费方式"}, "compare": {"type": "integer", "description": "1 前一个等长周期 / 2 上月同期 / 3 去年同期"}, "limit": I, "filter": COST_FILTER}, ["start", "end", "group_by"],
  result={"currency": "CNY", "total": "48210.55", "base_total": "39870.10", "items": [{"key": "oss", "name": "对象存储 OSS", "amount": "12800.55", "base": "4120.10"}, {"key": "ecs", "name": "云服务器 ECS", "amount": "26410.00", "base": "24980.00"}, {"key": "rds", "name": "云数据库 RDS", "amount": "9000.00", "base": "9100.00"}]})
T("CostReportService_QueryCostUnallocated", "cost", "未分摊分析：没有被任何分摊规则命中的成本来自哪些账号 / 产品 / 地域、落在哪些资源上、这些资源带什么标签键（需要查看全部成本的权限）", {**DATE_RANGE, "currency": S, "limit": {"type": "integer", "description": "每类前几项，1-50"}}, ["start", "end"],
  result={"currency": "CNY", "total": "6120.30", "all_total": "48210.55", "resources": 37, "by_service": [{"key": "oss", "name": "对象存储 OSS", "amount": "5200.00"}], "by_account": [{"key": "acct-1", "name": "阿里云-主账号", "amount": "6120.30"}],
          "top_resources": [{"id": "r-1", "resource_id": "oss-bucket-logs-archive", "service_name": "对象存储 OSS", "amount": "4980.00", "tags": {"team": "data"}}], "tags": [{"key": "team", "resources": 29}]})
T("CostReportService_ListCostResources", "cost", "资源成本排行：一段时间内各资源的金额（从高到低）、归属部门与命中的分摊规则，可按关键字搜索", {**DATE_RANGE, "filter": COST_FILTER, "keyword": S, "page": I, "page_size": {"type": "integer", "description": "每页条数，1-100"}}, ["start", "end"],
  result={"currency": "CNY", "total": 3, "items": [{"id": "r-1", "resource_id": "oss-bucket-logs-archive", "resource_name": "logs-archive", "service_name": "对象存储 OSS", "region": "cn-hangzhou", "amount": "4980.00", "dept_name": "", "tags": {"team": "data"}},
                                                    {"id": "r-2", "resource_id": "i-bp1web01", "resource_name": "web-01", "service_name": "云服务器 ECS", "region": "cn-hangzhou", "amount": "2210.00", "dept_name": "商城研发部"}]})
T("CostAnomalyService_ListCostAnomalies", "cost", "费用异常：某个计费日某个账号 / 产品 / 部门的金额明显偏离此前的基线（中位数），带偏离倍数与状态", {"status": {"type": "integer", "description": "0 不限 / 1 待处理 / 2 已处理"}, "dim": {"type": "integer", "description": "0 不限 / 1 账单账号 / 2 产品 / 5 部门"}, **DATE_RANGE, "page": I, "page_size": {"type": "integer", "description": "每页条数，1-200"}},
  result={"total": 1, "items": [{"id": "an-1", "billing_day": "2026-12-11", "dim": 2, "dim_key": "oss", "dim_name": "对象存储 OSS", "amount": "2890.00", "baseline": "410.00", "ratio": "7.05", "status": 1}]})
T("CostAnomalyService_HandleCostAnomaly", "cost", "把一条费用异常标为已处理并写处理说明", {"id": S, "note": S}, ["id"], write=True)
T("CostBudgetService_ListCostBudgets", "cost", "预算列表：每个预算的额度、周期、本期已用、期末预测与告警阈值", {},
  result={"items": [{"id": "b-1", "spec": {"name": "商城研发部-月度", "amount": "60000.00", "period": 1, "thresholds": [80, 100]}, "spent": "41200.00", "forecast": "101500.00", "period_start": "2026-12-01", "period_end": "2026-12-31", "currency": "CNY"}]})
T("CostBudgetService_UpdateCostBudget", "cost", "修改预算（额度、阈值、提醒对象；带 version 乐观锁）", {"id": S, "version": S, "spec": {"type": "object"}}, ["id", "version", "spec"], write=True)
T("CostAdvisorService_GetCostFindingSummary", "cost", "到期与闲置的汇总：即将到期 / 已过期 / 闲置资源数、闲置资源近 30 天费用、观察中与已忽略数", {},
  result={"expiring": 3, "expiring_soon": 1, "expired": 0, "idle": 4, "idle_kinds": [{"kind": 2, "count": 2}, {"kind": 5, "count": 2}], "idle_cost": "1860.00", "currency": "CNY", "observing": 1, "ignored": 0, "restricted": False})
T("CostAdvisorService_ListCostFindings", "cost", "到期或闲置的资源清单：1 即将到期（按到期时间）/ 2 闲置（按近 30 天费用；kind 2 未挂载云硬盘 / 3 未绑定 EIP / 4 已停机云主机 / 5 低利用率云主机）", {"category": {"type": "integer", "description": "1 即将到期 / 2 闲置"}, "kind": {"type": "integer", "description": "闲置的具体类型，0 不限"}, "status": {"type": "integer", "description": "1 待处理 / 2 已忽略"}, "keyword": S, "page": I, "page_size": {"type": "integer", "description": "每页条数，≤ 100"}}, ["category"],
  result={"total": 2, "items": [{"id": "f-1", "kind": 5, "ci_name": "batch-02", "model_code": "cloud_host", "external_id": "i-bp1batch02", "state": "Running", "util_percent": "2.1", "idle_days": 9, "has_cost": True, "monthly_cost": "1260.00", "currency": "CNY", "dept_name": "数据部"},
                                 {"id": "f-2", "kind": 2, "ci_name": "disk-old-01", "model_code": "cloud_disk", "external_id": "d-bp1old01", "state": "Available", "idle_days": 21, "has_cost": True, "monthly_cost": "600.00", "currency": "CNY", "dept_name": ""}]})
T("CostAllocationService_CreateCostAllocRule", "cost", "新建分摊规则：把命中条件的资源归到某个部门或按比例分给几个部门", {"spec": {"type": "object"}}, ["spec"], write=True)
