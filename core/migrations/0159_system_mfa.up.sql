-- 0159 登录二次验证：动态口令（TOTP）、通行密钥（WebAuthn）、恢复码与一次性票据。
--
-- system_mfa_totp：一个用户至多一行。confirm_time 为空 = 还在等用户提交第一次验证码确认（未生效，可被重新发起覆盖）；
-- 非空 = 已生效。密钥只存密文（kit/secretbox，主密钥 notify.master.key）。last_step 是最近一次通过校验的时间步
-- （Unix 秒 / 30）：只接受更大的时间步，同一个验证码用过即失效，多实例靠这一列的条件更新收口。
-- system_mfa_passkey：一行一个通行密钥 / 安全密钥。credential 是凭据记录（公钥、签名计数、标志位等）的 JSON；
-- credential_id 单独成列并全局唯一（一个凭据只能登记给一个用户）。
-- system_mfa_recovery_code：恢复码只存 SHA-256；用掉的行保留 used_time（不删，便于区分「用过」与「不存在」的排查），
-- 重新生成 / 关闭二次验证时整组删除。
-- system_mfa_challenge：一次性票据，原文只在应答里出现一次，库里存 SHA-256。purpose：1 = 登录第二步（attempts 计
-- 试错次数，到上限即作废）、2 = 登记通行密钥、3 = 管理前的通行密钥验证、4 = 管理票据（有效期内可多次使用）。
-- session 是 WebAuthn 仪式的服务端状态（挑战值等）。过期行在新建票据时顺手清理。
--
-- 四张表都不建外键到 system_user：用户是软删，删号 / 重置二次验证时由应用在同一事务里清理。

CREATE TABLE system_mfa_totp (
    user_id      uuid         PRIMARY KEY,
    secret       bytea        NOT NULL,
    confirm_time timestamptz  NULL,
    last_step    bigint       NOT NULL DEFAULT 0,
    create_time  timestamptz  NOT NULL DEFAULT now()
);

COMMENT ON TABLE system_mfa_totp IS '登录二次验证：动态口令（TOTP，RFC 6238）；一个用户至多一行';
COMMENT ON COLUMN system_mfa_totp.user_id IS '用户（system_user.id）';
COMMENT ON COLUMN system_mfa_totp.secret IS '密钥密文（kit/secretbox，主密钥 notify.master.key）；明文是 Base32 文本，只在绑定时返回一次';
COMMENT ON COLUMN system_mfa_totp.confirm_time IS '生效时间；NULL 表示还没有用验证码确认（未生效）';
COMMENT ON COLUMN system_mfa_totp.last_step IS '最近一次通过校验的时间步（Unix 秒 / 30）；只接受更大的时间步，防同一验证码重放';
COMMENT ON COLUMN system_mfa_totp.create_time IS '发起绑定的时间';

CREATE TABLE system_mfa_passkey (
    id             uuid         PRIMARY KEY,
    user_id        uuid         NOT NULL,
    name           varchar(64)  NOT NULL,
    credential_id  bytea        NOT NULL,
    credential     jsonb        NOT NULL,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    last_used_time timestamptz  NULL,
    CONSTRAINT ck_system_mfa_passkey_credential CHECK (jsonb_typeof(credential) = 'object')
);

COMMENT ON TABLE system_mfa_passkey IS '登录二次验证：通行密钥 / 安全密钥（WebAuthn）；一个用户至多 10 个';
COMMENT ON COLUMN system_mfa_passkey.user_id IS '用户（system_user.id）';
COMMENT ON COLUMN system_mfa_passkey.name IS '用户登记时起的名字';
COMMENT ON COLUMN system_mfa_passkey.credential_id IS 'WebAuthn 凭据 ID（原始字节）；全局唯一';
COMMENT ON COLUMN system_mfa_passkey.credential IS '凭据记录的 JSON：公钥、签名计数、标志位、传输方式等；每次通过验证后写回（签名计数前进）';
COMMENT ON COLUMN system_mfa_passkey.last_used_time IS '最近一次用它通过验证的时间';

CREATE UNIQUE INDEX uk_system_mfa_passkey_credential ON system_mfa_passkey (credential_id);
CREATE INDEX idx_system_mfa_passkey_user ON system_mfa_passkey (user_id, create_time);

CREATE TABLE system_mfa_recovery_code (
    user_id     uuid         NOT NULL,
    code_hash   bytea        NOT NULL,
    used_time   timestamptz  NULL,
    create_time timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, code_hash)
);

COMMENT ON TABLE system_mfa_recovery_code IS '登录二次验证：一次性恢复码；只存哈希，重新生成 / 关闭二次验证时整组删除';
COMMENT ON COLUMN system_mfa_recovery_code.user_id IS '用户（system_user.id）';
COMMENT ON COLUMN system_mfa_recovery_code.code_hash IS '恢复码（去掉分隔符、转小写后）的 SHA-256；原文只在生成时返回一次';
COMMENT ON COLUMN system_mfa_recovery_code.used_time IS '使用时间；NULL 表示还没用过';

CREATE TABLE system_mfa_challenge (
    token_hash     bytea        PRIMARY KEY,
    user_id        uuid         NOT NULL,
    purpose        smallint     NOT NULL,
    password_stamp varchar(32)  NOT NULL DEFAULT '',
    session        jsonb        NULL,
    attempts       smallint     NOT NULL DEFAULT 0,
    expire_time    timestamptz  NOT NULL,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_system_mfa_challenge_purpose CHECK (purpose IN (1, 2, 3, 4))
);

COMMENT ON TABLE system_mfa_challenge IS '登录二次验证的一次性票据：登录第二步、登记通行密钥、管理前验证、管理票据；过期行在新建时清理';
COMMENT ON COLUMN system_mfa_challenge.token_hash IS '票据原文的 SHA-256；原文不落库';
COMMENT ON COLUMN system_mfa_challenge.user_id IS '票据属于哪个用户（system_user.id）';
COMMENT ON COLUMN system_mfa_challenge.purpose IS '用途：1=登录第二步 2=登记通行密钥 3=管理前的通行密钥验证 4=管理票据';
COMMENT ON COLUMN system_mfa_challenge.password_stamp IS '登录第一步通过时的口令指纹（仅 purpose=1）：第二步时口令已被改过则票据作废';
COMMENT ON COLUMN system_mfa_challenge.session IS 'WebAuthn 仪式的服务端状态（挑战值、允许的凭据等）；没有发起通行密钥验证时为 NULL';
COMMENT ON COLUMN system_mfa_challenge.attempts IS '已试错次数（purpose=1、3）：先计数后校验，到上限票据作废';
COMMENT ON COLUMN system_mfa_challenge.expire_time IS '过期时间';

CREATE INDEX idx_system_mfa_challenge_expire ON system_mfa_challenge (expire_time);
CREATE INDEX idx_system_mfa_challenge_user ON system_mfa_challenge (user_id);

COMMENT ON COLUMN system_login_log.result IS '登录结果：1=成功 2=用户不存在 3=密码错误 4=账号禁用 5=签发令牌失败 6=登录被锁定 7=三方登录未完成 8=二次验证未通过；对外登录接口 2/3 统一口径防枚举';
