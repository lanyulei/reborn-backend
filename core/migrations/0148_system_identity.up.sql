-- 0148 三方登录：身份源、外部身份绑定、授权中间状态。
--
-- system_identity_provider：一行一个身份源（OIDC / LDAP / 飞书 / 钉钉 / 企业微信）。缺省停用；密钥（客户端密钥 /
-- 企业微信应用 Secret / LDAP 绑定口令）只写不读，密文存 secret。非密钥配置存 config（jsonb）。
-- system_user_identity：本地用户与外部账号的绑定。一个外部账号（身份源 + 外部唯一标识）只能绑一个本地用户；一个本地
-- 用户在同一身份源下只能绑一个外部账号。登录时先按绑定找人，找不到再看身份源是否允许按邮箱关联 / 自动建号。
-- system_auth_state：跳转授权的中间状态（state 的 SHA-256、PKCE 校验串、nonce、回调地址、绑定模式下的发起人）。
-- 一次性：回调时删除并取回；十分钟过期，新建时顺手清理过期行。原文只在浏览器与身份源之间流转，库里不存。

CREATE TABLE system_identity_provider (
    id           uuid         PRIMARY KEY,
    code         varchar(32)  NOT NULL,
    name         varchar(64)  NOT NULL,
    type         varchar(16)  NOT NULL,
    enabled      boolean      NOT NULL DEFAULT false,
    sort         integer      NOT NULL DEFAULT 0,
    auto_create  boolean      NOT NULL DEFAULT false,
    match_email  boolean      NOT NULL DEFAULT false,
    config       jsonb        NOT NULL DEFAULT '{}',
    secret       bytea        NULL,
    create_user  uuid         NULL,
    update_user  uuid         NULL,
    create_time  timestamptz  NOT NULL DEFAULT now(),
    update_time  timestamptz  NOT NULL DEFAULT now(),
    delete_time  timestamptz  NULL,
    CONSTRAINT ck_system_identity_provider_code CHECK (code ~ '^[a-z][a-z0-9_-]{1,31}$'),
    CONSTRAINT ck_system_identity_provider_type CHECK (type IN ('oidc', 'ldap', 'feishu', 'dingtalk', 'wecom')),
    CONSTRAINT ck_system_identity_provider_config CHECK (jsonb_typeof(config) = 'object')
);

COMMENT ON TABLE system_identity_provider IS '三方登录身份源：OIDC / LDAP / 飞书 / 钉钉 / 企业微信；缺省停用，密钥只写不读';
COMMENT ON COLUMN system_identity_provider.code IS '身份源编码：小写字母开头、≤ 32 字符；未删除的里全局唯一；出现在登录页与接口入参里';
COMMENT ON COLUMN system_identity_provider.name IS '显示名（登录页按钮文案）';
COMMENT ON COLUMN system_identity_provider.type IS '类型：oidc / ldap / feishu / dingtalk / wecom';
COMMENT ON COLUMN system_identity_provider.enabled IS '是否启用；停用的不出现在登录页，也不能用来登录或绑定';
COMMENT ON COLUMN system_identity_provider.sort IS '登录页上的排序，小的在前';
COMMENT ON COLUMN system_identity_provider.auto_create IS '外部账号没有绑定本地用户时是否自动建号（缺省否：要先由本人登录后绑定）';
COMMENT ON COLUMN system_identity_provider.match_email IS '没有绑定时是否按已验证的邮箱关联已有本地用户（缺省否；超级管理员永不按邮箱关联）';
COMMENT ON COLUMN system_identity_provider.config IS '非密钥配置（jsonb 对象）：客户端 ID、签发方、企业 ID、LDAP 地址与查询条件等';
COMMENT ON COLUMN system_identity_provider.secret IS '密钥密文（kit/secretbox，主密钥 notify.master.key）；只写不读';
COMMENT ON COLUMN system_identity_provider.delete_time IS '软删时间；NULL 表示未删除';

CREATE UNIQUE INDEX uk_system_identity_provider_code ON system_identity_provider (code) WHERE delete_time IS NULL;

CREATE TABLE system_user_identity (
    id              uuid         PRIMARY KEY,
    user_id         uuid         NOT NULL,
    provider_id     uuid         NOT NULL REFERENCES system_identity_provider (id) ON DELETE CASCADE,
    subject         varchar(255) NOT NULL,
    display_name    varchar(128) NOT NULL DEFAULT '',
    create_time     timestamptz  NOT NULL DEFAULT now(),
    last_login_time timestamptz  NULL
);

COMMENT ON TABLE system_user_identity IS '本地用户与外部账号的绑定；解绑 / 删号时物理删除';
COMMENT ON COLUMN system_user_identity.user_id IS '本地用户（system_user.id）';
COMMENT ON COLUMN system_user_identity.provider_id IS '身份源';
COMMENT ON COLUMN system_user_identity.subject IS '外部唯一标识：OIDC 的 sub、LDAP 的登录名属性、飞书 union_id、钉钉 unionId、企业微信 userid';
COMMENT ON COLUMN system_user_identity.display_name IS '外部账号的显示名（绑定页展示用，绑定与每次登录时刷新）';
COMMENT ON COLUMN system_user_identity.last_login_time IS '最近一次用它登录的时间';

CREATE UNIQUE INDEX uk_system_user_identity_subject ON system_user_identity (provider_id, subject);
CREATE UNIQUE INDEX uk_system_user_identity_user ON system_user_identity (user_id, provider_id);

CREATE TABLE system_auth_state (
    state_hash    bytea        PRIMARY KEY,
    provider_id   uuid         NOT NULL REFERENCES system_identity_provider (id) ON DELETE CASCADE,
    redirect_uri  varchar(512) NOT NULL,
    nonce         varchar(64)  NOT NULL DEFAULT '',
    code_verifier varchar(128) NOT NULL DEFAULT '',
    bind_user_id  uuid         NULL,
    expire_time   timestamptz  NOT NULL,
    create_time   timestamptz  NOT NULL DEFAULT now()
);

COMMENT ON TABLE system_auth_state IS '跳转授权的中间状态：一次性（回调时删除并取回），十分钟过期';
COMMENT ON COLUMN system_auth_state.state_hash IS 'state 原文的 SHA-256；原文不落库';
COMMENT ON COLUMN system_auth_state.redirect_uri IS '发起授权时用的回调地址；换取令牌时原样带上';
COMMENT ON COLUMN system_auth_state.nonce IS 'OIDC nonce（核对 ID Token 用）；其它类型为空';
COMMENT ON COLUMN system_auth_state.code_verifier IS 'PKCE 校验串（只在服务端保存，不经浏览器）；不支持 PKCE 的类型为空';
COMMENT ON COLUMN system_auth_state.bind_user_id IS '绑定模式下发起绑定的本地用户；NULL 表示登录模式';

CREATE INDEX idx_system_auth_state_expire ON system_auth_state (expire_time);
