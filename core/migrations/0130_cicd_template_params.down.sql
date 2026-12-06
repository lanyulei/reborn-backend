DROP INDEX IF EXISTS idx_cicd_pipeline_template_ref;
ALTER TABLE cicd_pipeline DROP COLUMN IF EXISTS template_params;
