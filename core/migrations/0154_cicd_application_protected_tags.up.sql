-- 应用的受保护标签规则：哪些标签上的运行算「受保护引用」（能拿到受保护凭据、读写受保护缓存、通过来源证明的受保护判定）。
-- NULL = 未配置，所有标签都受保护（与加列之前一致，存量应用全部如此）；空数组 = 没有标签受保护；
-- 非空 = 只有匹配其中任一通配的标签受保护。标签可以打在任何提交上，能推标签的人不一定能改缺省分支：
-- 需要收紧时由项目管理档在应用上配置，并在代码平台上对这些标签开启保护。
ALTER TABLE cicd_application ADD COLUMN IF NOT EXISTS protected_tags text[];
COMMENT ON COLUMN cicd_application.protected_tags IS '受保护标签的通配清单；NULL = 所有标签受保护（缺省），空数组 = 没有标签受保护';
