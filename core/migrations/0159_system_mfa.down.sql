-- 0159 回滚：删登录二次验证的四张表（已开启二次验证的账号回到只凭口令登录）。
DROP TABLE IF EXISTS system_mfa_challenge;
DROP TABLE IF EXISTS system_mfa_recovery_code;
DROP TABLE IF EXISTS system_mfa_passkey;
DROP TABLE IF EXISTS system_mfa_totp;
