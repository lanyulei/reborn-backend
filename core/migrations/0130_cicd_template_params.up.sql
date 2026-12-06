-- 模板参数：流水线记下渲染模板时用的参数，升级模板版本时沿用（R2 模板版本）。
ALTER TABLE cicd_pipeline ADD COLUMN IF NOT EXISTS template_params jsonb NOT NULL DEFAULT '{}';
COMMENT ON COLUMN cicd_pipeline.template_params IS '渲染模板时用的参数（升级模板版本时沿用）；手写流水线为 {}';
CREATE INDEX IF NOT EXISTS idx_cicd_pipeline_template_ref ON cicd_pipeline (template_ref) WHERE template_ref <> '' AND delete_time IS NULL;
