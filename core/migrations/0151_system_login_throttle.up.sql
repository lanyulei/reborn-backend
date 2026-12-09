-- 登录失败计数（防爆破）：多实例共用一份。此前计数在各实例的内存里，N 个实例时攻击者的尝试额度放大 N 倍，
-- 一个实例上的锁定也挡不住打到别的实例的请求。只在登录失败时写入；行在计数窗口与锁定期都过去后清理。
CREATE TABLE system_login_throttle (
    key               varchar(80)  PRIMARY KEY,
    failures          integer      NOT NULL DEFAULT 0,
    last_failure_time timestamptz  NOT NULL DEFAULT now(),
    locked_until      timestamptz  NULL,
    lock_logged       boolean      NOT NULL DEFAULT false
);
COMMENT ON TABLE system_login_throttle IS '登录失败计数与短时锁定（多实例共用）';
COMMENT ON COLUMN system_login_throttle.key IS '计数键的摘要：p: 用户名+来源地址 / u: 用户名 / i: 来源地址（不落原文）';
COMMENT ON COLUMN system_login_throttle.failures IS '当前窗口内的连续失败次数；达到阈值即锁定并清零';
COMMENT ON COLUMN system_login_throttle.last_failure_time IS '最近一次失败的时间；超过计数窗口后重新累计';
COMMENT ON COLUMN system_login_throttle.locked_until IS '锁定到何时；NULL 或已过 = 未锁定';
COMMENT ON COLUMN system_login_throttle.lock_logged IS '本轮锁定是否已记过一条「登录被锁定」的登录日志';
CREATE INDEX idx_system_login_throttle_last_failure ON system_login_throttle (last_failure_time);
