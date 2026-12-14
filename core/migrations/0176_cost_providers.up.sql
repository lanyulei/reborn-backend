-- 成本管理：账单账号新增两家按接口拉取的云厂商——AWS（Cost Explorer）与华为云（费用中心）。只放宽枚举，不动数据。
ALTER TABLE cost_account
    DROP CONSTRAINT ck_cost_account_provider,
    ADD CONSTRAINT ck_cost_account_provider CHECK (provider IN ('aliyun', 'tencent', 'aws', 'huawei', 'file'));
COMMENT ON COLUMN cost_account.provider IS '云厂商：aliyun / tencent / aws / huawei 按接口拉取；file 只接受账单文件导入';
