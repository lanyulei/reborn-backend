-- 代码平台账号绑定的归属验证：
--   - 代码源可选登记一个 OAuth 应用（client id + 加密的 client secret）；登记后，用户绑定代码平台账号时要到代码平台
--     登录授权，平台据此取到不可变的用户 ID 与登录名（verified），不再接受手填的登录名；
--   - 授权跳转的中间状态（一次性、十分钟过期）；
--   - 绑定变更记录（绑定 / 验证 / 顶替 / 解绑 / 管理员解除），供事后追查谁在何时拿走或解除了哪条绑定。
ALTER TABLE cicd_scm_source ADD COLUMN IF NOT EXISTS oauth_client_id varchar(255) NOT NULL DEFAULT '';
ALTER TABLE cicd_scm_source ADD COLUMN IF NOT EXISTS oauth_client_secret bytea NULL;
COMMENT ON COLUMN cicd_scm_source.oauth_client_id IS '账号绑定验证用的 OAuth 应用 ID；空 = 未配置（绑定只能手填，标为未验证）';
COMMENT ON COLUMN cicd_scm_source.oauth_client_secret IS 'OAuth 应用密钥（密文，只写不读）；未配置为 NULL';

ALTER TABLE cicd_identity ADD COLUMN IF NOT EXISTS verified boolean NOT NULL DEFAULT false;
COMMENT ON COLUMN cicd_identity.verified IS '是否经代码平台授权登录验证过归属（此时 external_id 必有值）；已有的绑定都是未验证';
-- 一个代码平台账号（不可变的用户 ID）在一个代码源下至多一条已验证的绑定。
CREATE UNIQUE INDEX IF NOT EXISTS uk_cicd_identity_verified_external ON cicd_identity (source_id, external_id) WHERE verified;

CREATE TABLE IF NOT EXISTS cicd_identity_state (
    state_hash    bytea        PRIMARY KEY,
    source_id     uuid         NOT NULL,
    user_id       uuid         NOT NULL,
    code_verifier varchar(128) NOT NULL DEFAULT '',
    expire_time   timestamptz  NOT NULL
);
COMMENT ON TABLE cicd_identity_state IS '代码平台账号授权绑定的中间状态：一次性（回调时删除并取回），十分钟过期';
COMMENT ON COLUMN cicd_identity_state.state_hash IS 'state 原文的 SHA-256；原文不落库';
COMMENT ON COLUMN cicd_identity_state.source_id IS '发起绑定的代码源';
COMMENT ON COLUMN cicd_identity_state.user_id IS '发起绑定的平台用户；回调时必须是同一个人';
COMMENT ON COLUMN cicd_identity_state.code_verifier IS 'PKCE 校验串（只在服务端保存，不经浏览器）；不支持 PKCE 的代码平台为空';
CREATE INDEX IF NOT EXISTS idx_cicd_identity_state_expire ON cicd_identity_state (expire_time);

CREATE TABLE IF NOT EXISTS cicd_identity_log (
    id           uuid         PRIMARY KEY,
    source_id    uuid         NOT NULL,
    login        varchar(255) NOT NULL,
    external_id  varchar(64)  NULL,
    action       varchar(16)  NOT NULL,
    user_id      uuid         NULL,
    prev_user_id uuid         NULL,
    actor        uuid         NULL,
    create_time  timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_cicd_identity_log_action CHECK (action IN ('bind', 'verify', 'takeover', 'unbind', 'release'))
);
COMMENT ON TABLE cicd_identity_log IS '代码平台账号绑定的变更记录（只增）';
COMMENT ON COLUMN cicd_identity_log.action IS 'bind 手填绑定 / verify 授权验证绑定 / takeover 已验证的归属人顶替了别人未验证的绑定 / unbind 本人解绑 / release 管理员解除';
COMMENT ON COLUMN cicd_identity_log.user_id IS '变更后持有这条绑定的平台用户；解绑 / 解除时为原持有人';
COMMENT ON COLUMN cicd_identity_log.prev_user_id IS '被顶替的原持有人（仅 takeover）';
COMMENT ON COLUMN cicd_identity_log.actor IS '操作人';
CREATE INDEX IF NOT EXISTS idx_cicd_identity_log_source ON cicd_identity_log (source_id, create_time DESC);

GRANT SELECT, INSERT, DELETE ON cicd_identity_state TO cicd_core_role;
GRANT SELECT, INSERT ON cicd_identity_log TO cicd_core_role;
