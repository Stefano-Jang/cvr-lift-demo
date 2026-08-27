-- Experiment/feature catalog — pass-through from raw parquet for Genie/Lakebase search.
CREATE OR REFRESH MATERIALIZED VIEW raw_experiments
AS
SELECT
  experiment_id,
  experiment_name,
  variant,
  feature_area,
  tested_cohort,
  tested_platform,
  won,
  observed_lift,
  description,
  is_active
FROM read_files('/Volumes/${catalog}/${schema}/raw_data/experiments/');
