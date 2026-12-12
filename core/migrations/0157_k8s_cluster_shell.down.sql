DROP INDEX IF EXISTS idx_k8s_exec_session_kube_token;
ALTER TABLE k8s_exec_session DROP COLUMN IF EXISTS kube_token_id;
-- 集群终端的会话记录在旧版本里没有对应的类型：连同录制一并删除，才能恢复原来的约束。
DELETE FROM k8s_exec_record WHERE session_id IN (SELECT id FROM k8s_exec_session WHERE kind = 3);
DELETE FROM k8s_exec_session WHERE kind = 3;
ALTER TABLE k8s_exec_session DROP CONSTRAINT IF EXISTS ck_k8s_exec_session_kind;
ALTER TABLE k8s_exec_session ADD CONSTRAINT ck_k8s_exec_session_kind CHECK (kind IN (1, 2));
COMMENT ON COLUMN k8s_exec_session.kind IS '类型：1=容器终端 2=调试容器';
DELETE FROM k8s_kube_token WHERE kind = 2;
ALTER TABLE k8s_kube_token DROP CONSTRAINT IF EXISTS ck_k8s_kube_token_kind;
ALTER TABLE k8s_kube_token DROP COLUMN IF EXISTS kind;
ALTER TABLE k8s_cluster DROP COLUMN IF EXISTS shell_server_url;
ALTER TABLE k8s_cluster DROP COLUMN IF EXISTS shell_pull_secret;
ALTER TABLE k8s_cluster DROP COLUMN IF EXISTS shell_image;
