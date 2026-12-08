{{/* 名称与标签 */}}
{{- define "reborn.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "reborn.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 50 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 50 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 50 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* 用法：include "reborn.labels" (dict "ctx" $ "component" "core") */}}
{{- define "reborn.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .ctx.Chart.Name .ctx.Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "reborn.selectorLabels" . }}
app.kubernetes.io/version: {{ .ctx.Values.image.tag | default .ctx.Chart.AppVersion | toString | quote }}
app.kubernetes.io/managed-by: {{ .ctx.Release.Service }}
app.kubernetes.io/part-of: reborn
{{- end -}}

{{- define "reborn.selectorLabels" -}}
app.kubernetes.io/name: {{ include "reborn.name" .ctx }}
app.kubernetes.io/instance: {{ .ctx.Release.Name }}
{{- if .component }}
app.kubernetes.io/component: {{ .component }}
{{- end }}
{{- end -}}

{{- define "reborn.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "reborn.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
应用镜像：<image.prefix>/<服务名>:<image.tag>，与 docker-compose.yml 的
${REBORN_IMAGE_PREFIX}/<服务名>:${REBORN_VERSION} 同一命名。服务自己的 image 非空时整串覆盖。
用法：include "reborn.image" (dict "ctx" $ "name" "core")
*/}}
{{- define "reborn.image" -}}
{{- $svc := index .ctx.Values .name | default dict -}}
{{- if $svc.image -}}
{{- $svc.image -}}
{{- else -}}
{{- printf "%s/%s:%s" (.ctx.Values.image.prefix | trimSuffix "/") .name (.ctx.Values.image.tag | default .ctx.Chart.AppVersion | toString) -}}
{{- end -}}
{{- end -}}

{{- define "reborn.imagePullSecrets" -}}
{{- with .Values.image.pullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/* 调度相关的公共字段（全部工作负载共用）。 */}}
{{- define "reborn.scheduling" -}}
{{- with .Values.nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.affinity }}
affinity:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/* ── Secret ─────────────────────────────────────────────────────────────── */}}

{{- define "reborn.secretName" -}}
{{- if .Values.existingSecret -}}
{{- .Values.existingSecret -}}
{{- else -}}
{{- include "reborn.fullname" . -}}
{{- end -}}
{{- end -}}

{{/*
Chart 生成的 Secret 里某个键的取值：values 里显式给的 > 集群里已有 Secret 的 > 随机生成。
随机规则与 deploy/install.sh 相同：kind=hex → 32 字节随机数的十六进制（openssl rand -hex 32）；
kind=nats → 字母 n + 24 字节随机数的十六进制（NATS 配置解析器会把纯数字样子的值当成数字）；
其它 → 不生成（空）。
用法：include "reborn.secretValue" (dict "ctx" $ "key" "POSTGRES_PASSWORD" "kind" "hex")
*/}}
{{- define "reborn.secretValue" -}}
{{- $given := get (.ctx.Values.secret.values | default dict) .key | default "" | toString -}}
{{- if $given -}}
{{- $given -}}
{{- else -}}
{{- $existing := lookup "v1" "Secret" .ctx.Release.Namespace (include "reborn.fullname" .ctx) | default dict -}}
{{- $data := get $existing "data" | default dict -}}
{{- $old := get $data .key | default "" -}}
{{- if $old -}}
{{- $old | b64dec -}}
{{- else if eq .kind "hex" -}}
{{- randBytes 32 | b64dec | printf "%x" -}}
{{- else if eq .kind "nats" -}}
{{- printf "n%x" (randBytes 24 | b64dec) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
一条取自 Secret 的环境变量。键名与 deploy/.env.production.example 里的变量名一致。
用法：include "reborn.secretEnv" (dict "ctx" $ "name" "REBORN_BUS_PASSWORD_CORE" "key" "NATS_PASSWORD_CORE" "optional" false)
optional=true：Secret 里没有这个键时不设置该变量（服务沿用配置文件里的缺省值）。
*/}}
{{- define "reborn.secretEnv" -}}
- name: {{ .name }}
  valueFrom:
    secretKeyRef:
      name: {{ include "reborn.secretName" .ctx }}
      key: {{ .key | default .name }}
      {{- if .optional }}
      optional: true
      {{- end }}
{{- end -}}

{{/* 非空才输出的明文环境变量（空串会盖掉服务配置文件里的缺省值，所以不输出）。 */}}
{{- define "reborn.plainEnv" -}}
{{- if .value }}
- name: {{ .name }}
  value: {{ .value | toString | quote }}
{{- end }}
{{- end -}}

{{/* ── 数据库 ─────────────────────────────────────────────────────────────── */}}

{{- define "reborn.postgresql.fullname" -}}
{{- printf "%s-postgresql" (include "reborn.fullname" .) -}}
{{- end -}}

{{- define "reborn.db.host" -}}
{{- if .Values.postgresql.enabled -}}
{{- include "reborn.postgresql.fullname" . -}}
{{- else -}}
{{- required "postgresql.enabled=false 时必须设置 externalDatabase.host" .Values.externalDatabase.host -}}
{{- end -}}
{{- end -}}

{{- define "reborn.db.port" -}}
{{- if .Values.postgresql.enabled -}}5432{{- else -}}{{ .Values.externalDatabase.port | default 5432 | int }}{{- end -}}
{{- end -}}

{{- define "reborn.db.user" -}}
{{- if .Values.postgresql.enabled -}}{{ .Values.postgresql.auth.username }}{{- else -}}{{ .Values.externalDatabase.user }}{{- end -}}
{{- end -}}

{{- define "reborn.db.name" -}}
{{- if .Values.postgresql.enabled -}}{{ .Values.postgresql.auth.database }}{{- else -}}{{ .Values.externalDatabase.database }}{{- end -}}
{{- end -}}

{{- define "reborn.db.sslmode" -}}
{{- if .Values.postgresql.enabled -}}disable{{- else -}}{{ .Values.externalDatabase.sslmode | default "disable" }}{{- end -}}
{{- end -}}

{{/*
DSN：与 docker-compose.yml 的 REBORN_DATA_DATABASE_SOURCE 同一格式。口令不进清单：
由同一容器里的 POSTGRES_PASSWORD（取自 Secret）经 Kubernetes 的 $(VAR) 展开拼入，所以它必须排在本变量之前。
*/}}
{{- define "reborn.dsn" -}}
host={{ include "reborn.db.host" . }} user={{ include "reborn.db.user" . }} password=$(POSTGRES_PASSWORD) dbname={{ include "reborn.db.name" . }} port={{ include "reborn.db.port" . }} sslmode={{ include "reborn.db.sslmode" . }} TimeZone={{ .Values.timezone }}
{{- end -}}

{{/*
数据库相关的环境变量（全部 Go 服务与迁移一致）。
用法：include "reborn.dbEnv" (dict "ctx" $ "secretName" "<Secret 名>" "extraEnv" <列表>)
extraEnv 里自带 REBORN_DATA_DATABASE_SOURCE 时（给某个服务换独立的数据库账号）不再输出缺省的 DSN。
*/}}
{{- define "reborn.dbEnv" -}}
{{- $override := false -}}
{{- range (.extraEnv | default list) -}}
{{- if eq (toString .name) "REBORN_DATA_DATABASE_SOURCE" -}}{{- $override = true -}}{{- end -}}
{{- end -}}
{{- if not $override }}
- name: POSTGRES_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ .secretName }}
      key: POSTGRES_PASSWORD
- name: REBORN_DATA_DATABASE_SOURCE
  value: {{ include "reborn.dsn" .ctx | quote }}
{{- end }}
{{- end -}}

{{/*
等数据库端口可连（尽力而为：超时后照常往下走，由后面的命令自己报错），然后执行迁移。
core 镜像里的 /app/bin/migrate 可重复执行，并自带 pg advisory lock 互斥（多副本同时执行也安全）。
*/}}
{{- define "reborn.migrateScript" -}}
i=0
until nc -z -w 2 {{ include "reborn.db.host" . | quote }} {{ include "reborn.db.port" . }} 2>/dev/null; do
  i=$((i+1))
  if [ "$i" -ge {{ div (.Values.migration.waitSeconds | int) 2 | max 1 }} ]; then
    echo "database port is still not reachable, running migrate anyway" >&2
    break
  fi
  sleep 2
done
exec /app/bin/migrate -conf /app/configs up
{{- end -}}

{{/* ── 事件总线 ───────────────────────────────────────────────────────────── */}}

{{- define "reborn.nats.fullname" -}}
{{- printf "%s-nats" (include "reborn.fullname" .) -}}
{{- end -}}

{{- define "reborn.bus.url" -}}
{{- if .Values.nats.enabled -}}
{{- printf "nats://%s:4222" (include "reborn.nats.fullname" .) -}}
{{- else -}}
{{- required "nats.enabled=false 时必须设置 externalNats.url" .Values.externalNats.url -}}
{{- end -}}
{{- end -}}

{{/* 是否给服务下发 NATS 用户名与口令（自带 NATS 恒为 true）。 */}}
{{- define "reborn.bus.auth" -}}
{{- if or .Values.nats.enabled .Values.externalNats.auth.enabled -}}true{{- end -}}
{{- end -}}

{{/*
某个服务的总线环境变量。用法：include "reborn.busEnv" (dict "ctx" $ "svc" "core")
变量名与 compose 一致：REBORN_BUS_URL、REBORN_BUS_USER_<SVC>、REBORN_BUS_PASSWORD_<SVC>（取 Secret 的 NATS_PASSWORD_<SVC>）。
*/}}
{{- define "reborn.busEnv" -}}
{{- $upper := upper .svc -}}
- name: REBORN_BUS_URL
  value: {{ include "reborn.bus.url" .ctx | quote }}
{{- if include "reborn.bus.auth" .ctx }}
- name: REBORN_BUS_USER_{{ $upper }}
  value: {{ if .ctx.Values.nats.enabled }}{{ .svc | quote }}{{ else }}{{ index .ctx.Values.externalNats.users .svc | quote }}{{ end }}
{{ include "reborn.secretEnv" (dict "ctx" .ctx "name" (printf "REBORN_BUS_PASSWORD_%s" $upper) "key" (printf "NATS_PASSWORD_%s" $upper)) }}
{{- end }}
{{- end -}}

{{/* ── 各 Go 服务特有的环境变量（公共的 TZ / DSN / 主密钥在 go-services.yaml 里）── */}}

{{- define "reborn.env.core" -}}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_SECURITY_JWT_SECRET") }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_K8S_INTERNAL_KEY") }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_AI_INTERNAL_KEY") }}
- name: REBORN_AI_ADDR
  value: {{ printf "http://%s-ai:8070" (include "reborn.fullname" .) | quote }}
{{ include "reborn.busEnv" (dict "ctx" . "svc" "core") }}
- name: REBORN_SECURITY_FORCE_PASSWORD_CHANGE
  value: {{ .Values.security.forcePasswordChange | toString | quote }}
{{- include "reborn.plainEnv" (dict "name" "REBORN_DATA_SCHEMA_CHECK" "value" .Values.security.schemaCheck) }}
{{- include "reborn.plainEnv" (dict "name" "REBORN_TRUSTED_PROXIES" "value" .Values.security.trustedProxies) }}
{{- include "reborn.plainEnv" (dict "name" "REBORN_MONITOR_SITE_URL" "value" .Values.features.monitorSiteUrl) }}
{{- include "reborn.plainEnv" (dict "name" "REBORN_KNOWLEDGE_EMBEDDING_BASE_URL" "value" .Values.features.knowledgeEmbedding.baseUrl) }}
{{- include "reborn.plainEnv" (dict "name" "REBORN_KNOWLEDGE_EMBEDDING_MODEL" "value" .Values.features.knowledgeEmbedding.model) }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_KNOWLEDGE_EMBEDDING_API_KEY" "optional" true) }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_KNOWLEDGE_RERANK_API_KEY" "optional" true) }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_DATA_UPLOAD_S3_ACCESS_KEY" "optional" true) }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_DATA_UPLOAD_S3_SECRET_KEY" "optional" true) }}
{{- end -}}

{{- define "reborn.env.notify" -}}
{{- end -}}

{{- define "reborn.env.cmdb" -}}
{{- end -}}

{{- define "reborn.env.monitor" -}}
{{ include "reborn.busEnv" (dict "ctx" . "svc" "monitor") }}
{{- end -}}

{{/* 只跑 engine 角色：执行节点（runner，需要 ansible）不在本 Chart 范围内。 */}}
{{- define "reborn.env.job" -}}
- name: SERVER_ROLES
  value: engine
{{ include "reborn.busEnv" (dict "ctx" . "svc" "job") }}
{{- end -}}

{{/*
core 按数据面登记的地址回连。compose 里固定为服务名（单实例）；这里缺省用 Pod 自己的地址，
这样多副本、以及滚动发布时新旧 Pod 并存的片刻，每个实例登记的都是只指向自己的地址。
*/}}
{{- define "reborn.env.k8s" -}}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_K8S_INTERNAL_KEY") }}
{{- if .Values.k8s.advertiseAddr }}
- name: REBORN_SERVER_HTTP_ADVERTISE_ADDR
  value: {{ .Values.k8s.advertiseAddr | quote }}
{{- else }}
- name: POD_IP
  valueFrom:
    fieldRef:
      fieldPath: status.podIP
- name: REBORN_SERVER_HTTP_ADVERTISE_ADDR
  value: "http://$(POD_IP):8060"
{{- end }}
{{- end -}}

{{- define "reborn.env.ai" -}}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_AI_INTERNAL_KEY") }}
- name: REBORN_AI_CORE_ADDR
  value: {{ printf "http://%s-core:8010" (include "reborn.fullname" .) | quote }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_LLM_API_KEY" "optional" true) }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_LLM_STRONG_API_KEY" "optional" true) }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_LLM_FAST_API_KEY" "optional" true) }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_LLM_FALLBACK_API_KEY" "optional" true) }}
{{ include "reborn.secretEnv" (dict "ctx" . "name" "REBORN_EMBEDDING_API_KEY" "optional" true) }}
{{- include "reborn.plainEnv" (dict "name" "REBORN_EMBEDDING_BASE_URL" "value" .Values.features.embedding.baseUrl) }}
{{- include "reborn.plainEnv" (dict "name" "REBORN_EMBEDDING_MODEL" "value" .Values.features.embedding.model) }}
{{- end -}}

{{/* ── 取值校验（渲染期失败，给出中文原因）──────────────────────────────── */}}
{{- define "reborn.validate" -}}
{{- if not .Values.postgresql.enabled -}}
{{- $_ := include "reborn.db.host" . -}}
{{- if and (not .Values.existingSecret) (not (get (.Values.secret.values | default dict) "POSTGRES_PASSWORD")) -}}
{{- fail "使用外部 PostgreSQL 时必须提供口令：设置 secret.values.POSTGRES_PASSWORD，或用 existingSecret 指向自己的 Secret" -}}
{{- end -}}
{{- end -}}
{{- if not .Values.nats.enabled -}}
{{- $_ := include "reborn.bus.url" . -}}
{{- if and .Values.externalNats.auth.enabled (not .Values.existingSecret) -}}
{{- range $k := list "NATS_PASSWORD_CORE" "NATS_PASSWORD_MONITOR" "NATS_PASSWORD_JOB" -}}
{{- if not (get ($.Values.secret.values | default dict) $k) -}}
{{- fail (printf "使用外部 NATS 且 externalNats.auth.enabled=true 时必须提供 secret.values.%s（或用 existingSecret；NATS 不需要认证时设 externalNats.auth.enabled=false）" $k) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $up := .Values.core.uploads -}}
{{- if and (gt (.Values.core.replicaCount | int) 1) $up.enabled (not $up.existingClaim) (not (has "ReadWriteMany" $up.accessModes)) -}}
{{- fail "core.replicaCount > 1 时上传目录必须是共享卷：把 core.uploads.accessModes 设为 [ReadWriteMany]（或用 core.uploads.existingClaim 指向一个 RWX 的 PVC）" -}}
{{- end -}}
{{- if not (has (.Values.security.schemaCheck | toString) (list "" "off" "warn" "strict")) -}}
{{- fail "security.schemaCheck 只能是 off / warn / strict" -}}
{{- end -}}
{{- end -}}
