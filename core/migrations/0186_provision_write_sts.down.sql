-- 0186 回滚：去掉临时凭据签发的列。write_fenceable / allow_production 保留当前值（回滚后 write_fenceable 重新成为人工填写的声明）。

ALTER TABLE provision_run DROP COLUMN IF EXISTS cred_expire_time;
ALTER TABLE provision_account DROP COLUMN IF EXISTS write_sts;
COMMENT ON COLUMN provision_account.write_fenceable IS '写凭据是否是可按租约续取的短时临时凭据；长期密钥为假，节点失联后只能靠运行时限兜底';
