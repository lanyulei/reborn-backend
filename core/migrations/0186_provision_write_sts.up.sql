-- 0186 资源编排：写凭据的临时凭据签发（凭据围栏）。
--
-- 0184 的云账号只能保存长期密钥：执行节点与引擎失联、与云仍通时，节点手里的密钥一直有效，平台只能靠运行时限兜底。
-- 这里加上临时凭据签发：
--   provision_account.write_sts        签发配置（kit/provisioncontract.WriteSTS：方式、角色、最大会话时长、接入地域）。
--                                      配置之后，写凭据的长期密钥只由引擎用来调云厂商的 STS，下发给节点的是只覆盖这一次
--                                      运行的临时凭据。
--   provision_run.cred_expire_time     这次运行拿到的临时凭据最迟何时失效：引擎在调用 STS 之前、与「置为执行中」同一事务
--                                      写入（数据库时钟 + 申请的有效期 + 余量）。节点失联时，栈的围栏期覆盖到它为止。
--
-- write_fenceable 自此由配置推导（配了签发 = 真），不再由人填写：0184 里它是一个无法核实的声明。新版本读取时一律按
-- 「write_sts 非空」判断，写入时把本列同步成同一个值；本列保留只为滚动升级期间旧版本实例还在读写它，不加约束
-- （加了约束旧版本实例的保存会失败）。
-- 存量行里填了真而没有签发配置的：把它当时起到的作用（生产环境的栈可以用本账号执行）原样转到 allow_production 上，
-- 升级前后能执行的栈不变，只是如实标成「长期密钥、已显式放行」。
-- 幂等：列已存在时跳过；数据修正只命中尚未处理的行。

ALTER TABLE provision_account ADD COLUMN IF NOT EXISTS write_sts jsonb NULL;
COMMENT ON COLUMN provision_account.write_sts IS '写凭据的临时凭据签发配置（kit/provisioncontract.WriteSTS）；NULL = 不签发，执行类运行直接拿到长期密钥';

ALTER TABLE provision_run ADD COLUMN IF NOT EXISTS cred_expire_time timestamptz NULL;
COMMENT ON COLUMN provision_run.cred_expire_time IS '本次运行拿到的临时凭据最迟失效时间（签发前写入）；节点失联后栈的 fence_until 不早于它。NULL = 没有签发过临时凭据';

UPDATE provision_account SET write_fenceable = false, allow_production = true
WHERE write_fenceable AND write_sts IS NULL;

COMMENT ON COLUMN provision_account.write_fenceable IS '写凭据是否可围栏：与「write_sts 非空」同步，仅为旧版本实例保留；新版本只认 write_sts';

-- 引擎在领取事务里写凭据到期时间；云账号整表已有只读授权（0184），新列随表。
GRANT UPDATE (cred_expire_time) ON provision_run TO provision_engine_role;
