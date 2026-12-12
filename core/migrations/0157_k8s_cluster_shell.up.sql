-- 0157 容器平台：集群终端。在集群列表上打开一个带 kubectl 的终端——平台在目标集群的 reborn-system 里临时起一个
-- 工具容器组并进入；容器里的 kubectl 用会话令牌经平台的集群代理访问集群（与限时 kubeconfig 同一条路径）。
-- 状态字面量的唯一事实源是 kit/k8scontract（api_exec.go、governance.go）。约定同 0072。

-- 集群上的终端设置：都可空，空 = 用全局配置（core 的 k8s.shell.image、k8s.kubeconfig.server_url）。
-- 同一个平台可能同时管着能访问外网和只能访问内网仓库的集群，所以镜像与平台地址要能按集群覆盖。
ALTER TABLE k8s_cluster ADD COLUMN IF NOT EXISTS shell_image varchar(255) NOT NULL DEFAULT '';
ALTER TABLE k8s_cluster ADD COLUMN IF NOT EXISTS shell_pull_secret varchar(253) NOT NULL DEFAULT '';
ALTER TABLE k8s_cluster ADD COLUMN IF NOT EXISTS shell_server_url varchar(512) NOT NULL DEFAULT '';
COMMENT ON COLUMN k8s_cluster.shell_image IS '集群终端的工具镜像；空 = 用全局配置';
COMMENT ON COLUMN k8s_cluster.shell_pull_secret IS '拉取工具镜像用的 Secret 名称（位于 reborn-system）；空 = 不带';
COMMENT ON COLUMN k8s_cluster.shell_server_url IS '集群终端里的 kubectl 访问平台用的地址；空 = 用全局配置';

-- 会话令牌：与限时 kubeconfig 同表，kind = 2。它只在对应的终端会话进行期间有效（见 kube_token_id），
-- 不计入每用户的令牌数上限，也不出现在「访问凭证」列表里。
ALTER TABLE k8s_kube_token ADD COLUMN IF NOT EXISTS kind smallint NOT NULL DEFAULT 1;
ALTER TABLE k8s_kube_token DROP CONSTRAINT IF EXISTS ck_k8s_kube_token_kind;
ALTER TABLE k8s_kube_token ADD CONSTRAINT ck_k8s_kube_token_kind CHECK (kind IN (1, 2));
COMMENT ON COLUMN k8s_kube_token.kind IS '类型：1=限时 kubeconfig 2=集群终端的会话令牌';

-- 终端会话：新增类型 3（集群终端），并记下会话令牌。令牌校验按它判断会话是否还在进行。
ALTER TABLE k8s_exec_session DROP CONSTRAINT IF EXISTS ck_k8s_exec_session_kind;
ALTER TABLE k8s_exec_session ADD CONSTRAINT ck_k8s_exec_session_kind CHECK (kind IN (1, 2, 3));
ALTER TABLE k8s_exec_session ADD COLUMN IF NOT EXISTS kube_token_id uuid NULL;
COMMENT ON COLUMN k8s_exec_session.kind IS '类型：1=容器终端 2=调试容器 3=集群终端';
COMMENT ON COLUMN k8s_exec_session.kube_token_id IS '集群终端的会话令牌（k8s_kube_token.id）；其余类型为 NULL';
CREATE INDEX IF NOT EXISTS idx_k8s_exec_session_kube_token ON k8s_exec_session (kube_token_id) WHERE kube_token_id IS NOT NULL;
