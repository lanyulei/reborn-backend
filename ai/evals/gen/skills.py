# -*- coding: utf-8 -*-
"""内置技能库的唯一事实源：由 gen_all.py 同时生成 core 的迁移（agent_skill 预置行）与 evals 里的技能评测用例，
两边永远一致。技能正文是给模型看的处置手册：适用边界、先查后判的步骤（带判断分支与具体阈值）、结论怎么写。
工具名必须是工具目录里真实存在的（<Service>_<Method>），参数名按 proto。"""

SKILLS = [
    {
        "id": "018f3e1a-5b11-7000-8000-000000000001",
        "name": "builtin_capacity_patrol",
        "title": "容量巡检",
        "description": "巡检主机 / 容器集群的 CPU、内存、磁盘容量，找出超过阈值的对象并给出处置建议；适用于定时巡检与「最近资源紧不紧张」类问题。",
        "modules": ["cmdb", "monitor", "k8s"],
        "tools": [
            "CmdbCIService_ListCIs", "CmdbCIService_SearchCIs", "MonitorDatasourceService_ListDatasources",
            "MonitorDatasourceService_QueryDatasource", "MonitorAlertService_ListAlerts", "K8sHelmReleaseService_ListNamespaceQuotas",
            "K8sInsightService_GetOverview",
        ],
        "output_schema": {
            "type": "object",
            "properties": {
                "summary": {"type": "string", "description": "一句话总结"},
                "severity": {"type": "string", "enum": ["ok", "warn", "error"]},
                "findings": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "object": {"type": "string", "description": "对象名（主机名 / 集群:命名空间）"},
                            "metric": {"type": "string", "enum": ["cpu", "memory", "disk", "quota"]},
                            "value": {"type": "string", "description": "当前值，如 92%"},
                            "threshold": {"type": "string"},
                            "severity": {"type": "string", "enum": ["warn", "error"]},
                            "suggestion": {"type": "string"},
                        },
                        "required": ["object", "metric", "value", "severity"],
                    },
                },
                "checked": {"type": "integer", "description": "检查的对象数"},
            },
            "required": ["summary", "severity", "findings", "checked"],
        },
        "body": """# 容量巡检

## 适用场景
- 定时巡检：找出 CPU / 内存 / 磁盘 / 命名空间配额接近或超过阈值的对象。
- 用户问「最近资源紧不紧张」「哪些机器磁盘快满了」「集群配额够不够」。
- 不适用：单台机器的性能瓶颈分析（那是诊断，不是巡检）；历史趋势预测。

## 阈值（没有更具体要求时按这个）
| 指标 | warn | error |
|---|---|---|
| CPU 使用率（5 分钟均值） | ≥ 80% | ≥ 90% |
| 内存使用率 | ≥ 85% | ≥ 95% |
| 磁盘使用率（任一挂载点） | ≥ 80% | ≥ 90% |
| 命名空间配额用量 | ≥ 80% | ≥ 95% |

## 步骤
1. 圈定对象。 用 `CmdbCIService_ListCIs`（`model_code` 取 `host` / `cloud_host`，`status` 只取在用的，`page_size` ≤ 20）拿到主机清单；用户指定了业务或环境时加 `env` / `keyword` 过滤。对象多于 60 台时按环境分批，先生产后测试。
2. 取指标。 用 `MonitorDatasourceService_ListDatasources` 找到 Prometheus 类数据源，再用 `MonitorDatasourceService_QueryDatasource` 按主机分别查：
   - CPU：`100 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m])) * 100`
   - 内存：`(1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes) * 100`
   - 磁盘：`max by (instance) ((1 - node_filesystem_avail_bytes{fstype!~"tmpfs|overlay"} / node_filesystem_size_bytes) * 100)`
   数据源不可用或查询报错时，退化为用 `MonitorAlertService_ListAlerts`（`keyword` 填 `磁盘` / `内存` / `CPU`，`statuses` 取活跃）看现成告警，并在结论里注明「来自告警而非实时指标」。
3. 容器集群。 用户关心集群或命名空间时，用 `K8sInsightService_GetOverview` 看集群整体，用 `K8sHelmReleaseService_ListNamespaceQuotas` 看命名空间配额用量（`cluster_id` 必填）。
4. 判定。 每个对象对照上表，取最严重的一项记一条 finding；低于 warn 的不记。
5. 建议。 磁盘：先查大文件与日志轮转，再考虑扩容；内存：确认是否缓存占用（可回收不算超限）；CPU：看是否周期性任务；配额：联系命名空间负责人调整。

## 结论
- 自主运行：按 output_schema 输出 JSON。`severity` 取 findings 里最严重的，没有 findings 为 `ok`；`checked` 为实际检查过的对象数。
- 交互式对话：用表格列 findings（对象 / 指标 / 当前值 / 阈值 / 建议），末尾一句总结。
- 查不到指标的对象单独列出，不要猜数值。

## 不要做的事
- 不要执行任何清理、扩容、重启操作；本技能只巡检。
- 不要把测试环境的超限与生产环境混在一起汇报。
""",
    },
    {
        "id": "018f3e1a-5b11-7000-8000-000000000002",
        "name": "builtin_alert_triage",
        "title": "告警初判",
        "description": "对一条或一组告警做初步判断：是否重复、是否已有故障或已知问题、影响对象、建议的处置等级与下一步；适用于「这个告警要不要管」「帮我看下这批告警」。",
        "modules": ["monitor", "incident", "cmdb", "knowledge"],
        "tools": [
            "MonitorAlertService_GetAlert", "MonitorAlertService_ListAlerts", "MonitorAlertService_AggregateAlerts",
            "IncidentService_ListIncidentsByAlert", "IncidentService_ListIncidents", "CmdbCIService_SearchCIs",
            "KnowledgeService_Search", "MonitorRuleService_GetRule", "MonitorRuleService_ListRuleEvalRecords",
        ],
        "output_schema": {
            "type": "object",
            "properties": {
                "alert_id": {"type": "string"},
                "duplicate_of": {"type": "string", "description": "重复 / 同源告警或所属故障的标识；没有为空串"},
                "known_issue": {"type": "boolean"},
                "affected_objects": {"type": "array", "items": {"type": "string"}},
                "suggested_level": {"type": "string", "enum": ["ignore", "watch", "handle", "escalate"]},
                "hypothesis": {"type": "string", "description": "最可能的原因（一句话，拿不准写「依据不足」）"},
                "next_actions": {"type": "array", "items": {"type": "string"}},
                "evidence": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["alert_id", "known_issue", "suggested_level", "hypothesis", "next_actions"],
        },
        "body": """# 告警初判

## 适用场景
- 用户给了一条告警（ID 或标题），问要不要处理、是什么原因。
- 定时任务：对过去一段时间的活跃告警逐条初判。
- 不适用：直接处置（认领、关闭、转工单是写操作，本技能只给建议，由人决定）。

## 步骤
1. 看清告警。 `MonitorAlertService_GetAlert` 取详情：标题、等级、对象标签（instance / namespace / pod 等）、首次与最近触发时间、当前状态、所属规则。
2. 是否重复或已被接管。
   - `IncidentService_ListIncidentsByAlert`（`alert_id`）：已挂到某个故障下 → `duplicate_of` 填故障编号，等级按故障走，不再单独升级。
   - `MonitorAlertService_AggregateAlerts`（`by` 取 `rule` 或 `instance`）：同一规则 / 同一对象还有多少条在响 → 判断是风暴还是孤例。
3. 是否已知问题。 `KnowledgeService_Search` 用告警标题 + 对象名检索（`query` 不超过 100 字）；命中处置手册或历史复盘则 `known_issue=true`，把文档标题记进 evidence。
4. 影响对象。 用对象标签到 `CmdbCIService_SearchCIs`（`q` 填主机名 / IP）确认对象存在、所属业务与环境；测试环境的告警等级下调一档。
5. 规则是否可信。 持续触发又无人处理的，用 `MonitorRuleService_ListRuleEvalRecords` 看最近判定记录；一直在边缘抖动的可能是阈值不合理，建议记为 `watch` 并提出调阈值。
6. 定级。
   - `escalate`：生产环境、P1/P2、影响面涉及核心业务或多个对象、且没有故障在跟。
   - `handle`：生产环境单对象，或测试环境高等级。
   - `watch`：疑似阈值抖动、已知问题且有缓解措施、非工作时间的低等级。
   - `ignore`：已确认的重复告警、已在故障内跟踪、对象已下线。

## 结论
- `hypothesis` 只写有依据的；没有依据写「依据不足」。
- `next_actions` 写人可以直接执行的动作（如「认领并联系 DBA」「把阈值从 80 调到 85 观察一周」），不超过 3 条。
- 交互式回答先给定级与一句话原因，再给依据列表。

## 不要做的事
- 不要调用认领 / 关闭 / 转工单等写工具；给出建议即可。
- 不要把「相似标题」直接当成「重复」：对象不同就不是重复。
""",
    },
    {
        "id": "018f3e1a-5b11-7000-8000-000000000003",
        "name": "builtin_pod_diagnosis",
        "title": "Pod 异常诊断",
        "description": "诊断 Pod 起不来、反复重启、就绪失败、副本不足等问题，归类为镜像 / 资源 / 配置 / 依赖 / 调度五类之一并给出修复建议；适用于「这个 Pod 怎么了」「服务为什么一直重启」。",
        "modules": ["k8s"],
        "tools": [
            "K8sClusterService_ListClusterOptions", "K8sInsightService_DiagnosePod", "K8sInsightService_DiagnoseWorkload",
            "K8sResourceService_ListResources", "K8sResourceService_GetObject", "K8sResourceService_ListObjectEvents",
            "K8sInsightService_ListEvents", "K8sWorkloadService_ListWorkloadRevisions", "K8sHelmReleaseService_ListNamespaceQuotas",
        ],
        "output_schema": {
            "type": "object",
            "properties": {
                "target": {"type": "string", "description": "集群/命名空间/名称"},
                "category": {"type": "string", "enum": ["image", "resource", "config", "dependency", "scheduling", "unknown"]},
                "symptom": {"type": "string"},
                "evidence": {"type": "array", "items": {"type": "string"}},
                "fix_suggestion": {"type": "string"},
                "needs_change": {"type": "boolean", "description": "修复是否需要走变更（改镜像 / 改配置 / 扩容）"},
                "confidence": {"type": "string", "enum": ["high", "medium", "low"]},
            },
            "required": ["target", "category", "symptom", "evidence", "fix_suggestion", "needs_change", "confidence"],
        },
        "body": """# Pod 异常诊断

## 适用场景
- Pod 处于 Pending / CrashLoopBackOff / ImagePullBackOff / Error / 就绪探针失败，或工作负载副本数不足。
- 不适用：性能慢但 Pod 正常（走指标分析）；集群层面故障（节点 NotReady 大面积出现时先看集群事件）。

## 步骤
1. 定位对象。 用户没给集群时先 `K8sClusterService_ListClusterOptions`；没给具体 Pod 名时用 `K8sResourceService_ListResources`（资源类型 pods，按命名空间与名称前缀过滤）找到目标。
2. 一键诊断。 优先 `K8sInsightService_DiagnosePod`（`cluster_id` / `namespace` / `name`），它汇总了状态、容器、探针、事件与资源请求；多个 Pod 同病时用 `K8sInsightService_DiagnoseWorkload` 看工作负载。
3. 按症状归类。
   - image：ImagePullBackOff / ErrImagePull，事件里有 `pull access denied` / `not found` / `manifest unknown` → 镜像名、tag 或仓库凭据问题。
   - resource：OOMKilled、`Insufficient cpu/memory` 调度失败、配额超限（`K8sHelmReleaseService_ListNamespaceQuotas` 核对）。
   - config：CrashLoopBackOff 且容器日志 / 事件提示配置缺失、`CreateContainerConfigError`（ConfigMap / Secret 不存在）、探针路径 404。
   - dependency：就绪探针失败但进程在跑，事件或日志显示连不上数据库 / 下游服务 / DNS。
   - scheduling：Pending 且事件为 `FailedScheduling`：节点亲和、污点、PVC 未绑定、节点不足。
   - 证据不足时 `unknown`，并说明还需要看什么。
4. 找变化点。 用 `K8sWorkloadService_ListWorkloadRevisions` 看最近是否有发布；刚发布就坏的，建议回滚到上一版本（回滚是写操作，只建议不执行）。
5. 补充证据。 需要时用 `K8sResourceService_ListObjectEvents` 看对象事件、`K8sResourceService_GetObject` 看完整对象定义（注意不要把 Secret 内容贴进结论）。

## 结论
- `evidence` 每条写「来源 + 原文片段」，如「事件：Back-off pulling image "registry/x:1.2"」。
- `needs_change` 为 true 的情况：改镜像、改资源配额、改配置、扩容节点；只是重启 Pod 不算。
- `confidence`：有直接报错原文为 high；只有间接迹象为 medium；靠推测为 low。

## 不要做的事
- 不要执行重启、回滚、改镜像、改副本数；这些都是写操作，给出建议由人走变更。
- 不要输出 Secret 的值。
""",
    },
    {
        "id": "018f3e1a-5b11-7000-8000-000000000004",
        "name": "builtin_credential_expiry",
        "title": "凭据与令牌到期检查",
        "description": "检查即将到期或长期未轮换的访问凭据：限时 kubeconfig、作业凭据、值班公开日历链接、CMDB 里登记的证书；适用于定期安全巡检与「有什么快过期了」。",
        "modules": ["k8s", "job", "oncall", "cmdb"],
        "tools": [
            "K8sGovernanceService_ListKubeTokens", "JobCredentialService_ListJobCredentials", "OncallShareService_ListShareLinks",
            "CmdbCIService_ListCIs", "CmdbCIService_SearchCIs",
        ],
        "output_schema": {
            "type": "object",
            "properties": {
                "summary": {"type": "string"},
                "severity": {"type": "string", "enum": ["ok", "warn", "error"]},
                "items": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "kind": {"type": "string", "enum": ["kubeconfig", "job_credential", "share_link", "certificate"]},
                            "name": {"type": "string"},
                            "owner": {"type": "string"},
                            "expires_at": {"type": "string", "description": "到期时间（ISO 8601）或「未设置」"},
                            "days_left": {"type": "integer"},
                            "severity": {"type": "string", "enum": ["warn", "error"]},
                            "action": {"type": "string"},
                        },
                        "required": ["kind", "name", "severity", "action"],
                    },
                },
            },
            "required": ["summary", "severity", "items"],
        },
        "body": """# 凭据与令牌到期检查

## 适用场景
- 每周安全巡检；用户问「有什么快过期了」「谁还持有集群访问权限」。
- 不适用：吊销或轮换本身（写操作，只建议）。

## 判定标准
| 对象 | warn | error |
|---|---|---|
| 证书（CMDB `certificate` 模型） | 30 天内到期 | 7 天内到期或已过期 |
| 限时 kubeconfig | 发给已离职 / 停用用户 | 已过期仍未吊销、或有效期超过 30 天 |
| 作业凭据 | 超过 180 天未更新 | 超过 365 天未更新 |
| 值班公开日历链接 | 创建超过 90 天 | 创建超过 180 天 |

## 步骤
1. 证书。 `CmdbCIService_ListCIs`（`model_code` = `certificate`，`page_size` ≤ 20，分页取完）；到期字段缺失的记为「未设置」并提示补录。关联域名可用 `CmdbCIService_SearchCIs` 核对。
2. kubeconfig。 `K8sGovernanceService_ListKubeTokens` 分页取全部，对照持有人状态与有效期。
3. 作业凭据。 `JobCredentialService_ListJobCredentials`，按更新时间判断轮换周期。
4. 公开日历链接。 `OncallShareService_ListShareLinks`（`scope_type` 按分组 / 值班表 / 全局各查一次）。
5. 汇总。 每个对象一条 item，`action` 写具体动作：「续签并更新到负载均衡」「吊销后重新签发 7 天有效期」「轮换密码并更新引用它的作业模板」「重置分享链接」。

## 结论
- `severity` 取 items 里最严重的；没有 items 为 `ok`。
- 交互式回答按 kind 分组列表，先 error 后 warn。
- 明确区分「已过期」与「即将过期」。

## 不要做的事
- 不要吊销、重置、轮换；不要在结论里输出任何凭据内容或令牌本身。
""",
    },
    {
        "id": "018f3e1a-5b11-7000-8000-000000000005",
        "name": "builtin_shift_handover",
        "title": "值班交接摘要",
        "description": "汇总一个班次期间的告警、故障、变更、作业执行与未完成事项，生成交接摘要；适用于换班前「帮我整理这一班发生了什么」与定时生成交接报告。",
        "modules": ["oncall", "monitor", "incident", "k8s", "job"],
        "tools": [
            "OncallScheduleService_GetCurrentDuty", "OncallScheduleService_ListShifts", "MonitorStatsService_GetAlertOverview",
            "MonitorAlertService_ListAlerts", "MonitorAlertService_AggregateAlerts", "IncidentService_ListIncidents",
            "K8sChangeService_ListChanges", "JobExecutionService_ListJobExecutions",
        ],
        "output_schema": {
            "type": "object",
            "properties": {
                "period": {"type": "object", "properties": {"start": {"type": "string"}, "end": {"type": "string"}}, "required": ["start", "end"]},
                "duty": {"type": "string", "description": "当班人 / 分组"},
                "alerts": {
                    "type": "object",
                    "properties": {
                        "firing": {"type": "integer"}, "acked": {"type": "integer"}, "closed": {"type": "integer"},
                        "top": {"type": "array", "items": {"type": "string"}, "description": "出现最多的规则或对象"},
                    },
                    "required": ["firing", "acked", "closed"],
                },
                "incidents": {"type": "array", "items": {"type": "object", "properties": {"number": {"type": "string"}, "title": {"type": "string"}, "status": {"type": "string"}, "severity": {"type": "string"}}, "required": ["number", "title", "status"]}},
                "changes": {"type": "array", "items": {"type": "string"}},
                "failed_jobs": {"type": "array", "items": {"type": "string"}},
                "pending_items": {"type": "array", "items": {"type": "string"}, "description": "需要下一班跟进的事"},
                "notes": {"type": "string"},
            },
            "required": ["period", "alerts", "incidents", "pending_items"],
        },
        "body": """# 值班交接摘要

## 适用场景
- 换班前整理本班次；定时在班次结束时自动生成。
- 不适用：单个事件的深入分析（那是故障背景收集或告警初判）。

## 步骤
1. 确定时间窗与当班人。 `OncallScheduleService_GetCurrentDuty` 取当前值班人与分组；`OncallScheduleService_ListShifts`（`start_time` / `end_time` 必填）取本班次的起止。用户给了时间段就按用户的。
2. 告警。 `MonitorStatsService_GetAlertOverview` 取窗口内的概览（触发 / 已认领 / 未认领 / 已关闭）；`MonitorAlertService_AggregateAlerts`（`by` = `rule`）取出现最多的规则作 `top`；`MonitorAlertService_ListAlerts` 只取仍活跃且未认领的（`statuses` 活跃、`page_size` ≤ 20），这些是交接重点。
3. 故障。 `IncidentService_ListIncidents` 取窗口内新开与仍在处理的故障（分页取完，`page_size` ≤ 20）；进行中的故障必进 `pending_items`。
4. 变更。 `K8sChangeService_ListChanges`（`scope` 按全部）取窗口内的变更单；待审批的进 `pending_items`。
5. 作业。 `JobExecutionService_ListJobExecutions` 取窗口内失败的执行，列进 `failed_jobs`。
6. 未完成事项。 来源：未认领告警、进行中故障、待审批变更、失败未重跑的作业、用户口头交代的事项。每条写「对象 + 现状 + 建议下一步」。

## 结论
- 自主运行按 output_schema 输出；`notes` 放无法归类但值得知道的事（如「数据源 X 在 02:00-02:10 不可用」）。
- 交互式回答分四段：告警、故障、变更与作业、需跟进事项；每段不超过 5 条，多的汇总成数字。

## 不要做的事
- 不要认领、关闭或转交任何告警；不要修改故障状态。
- 没有数据的段落写「本班次无」，不要省略。
""",
    },
    {
        "id": "018f3e1a-5b11-7000-8000-000000000006",
        "name": "builtin_incident_context",
        "title": "故障背景收集",
        "description": "故障开启时自动收集背景：故障详情与影响面、关联告警、近期变更、相关对象的拓扑邻居、相似历史故障与处置知识，形成一页纸材料并给出待核实假设；适用于故障触发的自主运行与「帮我梳理这个故障」。",
        "modules": ["incident", "monitor", "cmdb", "k8s", "knowledge"],
        "tools": [
            "IncidentService_GetIncident", "IncidentService_GetIncidentContext", "IncidentService_GetImpact",
            "IncidentService_ListIncidentAlerts", "IncidentService_ListChanges", "IncidentService_ListTimeline",
            "IncidentService_SearchIncidents", "CmdbCIService_SearchCIs", "CmdbRelationService_Neighbors",
            "K8sChangeService_ListChanges", "KnowledgeService_Search", "KnowledgeService_ListRelated",
        ],
        "output_schema": {
            "type": "object",
            "properties": {
                "incident": {"type": "object", "properties": {"id": {"type": "string"}, "number": {"type": "string"}, "title": {"type": "string"}, "severity": {"type": "string"}, "opened_at": {"type": "string"}}, "required": ["id", "title"]},
                "impact": {"type": "string"},
                "related_alerts": {"type": "array", "items": {"type": "string"}},
                "recent_changes": {"type": "array", "items": {"type": "string"}},
                "topology": {"type": "array", "items": {"type": "string"}, "description": "受影响对象及其直接依赖 / 被依赖"},
                "similar_incidents": {"type": "array", "items": {"type": "string"}},
                "knowledge": {"type": "array", "items": {"type": "string"}, "description": "相关手册 / 复盘的标题"},
                "hypotheses": {"type": "array", "items": {"type": "object", "properties": {"text": {"type": "string"}, "evidence": {"type": "string"}, "confidence": {"type": "string", "enum": ["high", "medium", "low"]}}, "required": ["text", "confidence"]}},
                "open_questions": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["incident", "impact", "related_alerts", "recent_changes", "hypotheses", "open_questions"],
        },
        "body": """# 故障背景收集

## 适用场景
- 故障开启后的前 10 分钟：把指挥官需要的背景一次性整理出来。
- 用户问「这个故障什么情况」「帮我梳理一下 INC-123」。
- 不适用：处置本身（改配置、回滚、扩容都是写操作，由人决定）。

## 步骤
1. 故障本身。 `IncidentService_GetIncident`（`id`）取标题、等级、业务、开启时间、指挥官；`IncidentService_GetIncidentContext` 取系统已聚合的上下文（已有摘要时以它为基础，不重复查询）。
2. 影响面。 `IncidentService_GetImpact`；`IncidentService_ListIncidentAlerts` 取关联告警，按对象去重。
3. 变更。 `IncidentService_ListChanges` 取故障域已关联的变更；再用 `K8sChangeService_ListChanges` 查故障开启前 24 小时内、涉及受影响命名空间 / 集群的容器平台变更。有变更的，时间越接近故障开始越可疑。
4. 拓扑。 对受影响对象用 `CmdbCIService_SearchCIs` 找到 CI，再 `CmdbRelationService_Neighbors`（`depth` = 1）看直接依赖与被依赖，判断是否会扩散。
5. 历史与知识。 `IncidentService_SearchIncidents` 用标题关键词找相似历史故障；`KnowledgeService_Search` 检索处置手册与复盘；`KnowledgeService_ListRelated`（`target_type` = `incident`）看已关联的文档。
6. 时间线。 `IncidentService_ListTimeline` 看已有动作，避免重复建议。

## 结论
- `hypotheses` 最多 3 条，每条带证据与置信度；没有证据的不写。
- `open_questions` 写还需要谁确认什么，如「需要 DBA 确认 02:10 的慢查询是否与发布相关」。
- 交互式回答先一段话说清「什么坏了、影响谁、最可能因为什么」，再给列表。

## 不要做的事
- 不要修改故障、添加评论、绑定告警或变更；只产出材料。
- 不要把相似故障的结论直接套到当前故障上，只能作为假设。
""",
    },
]
