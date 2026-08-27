-- Current feature-flag state per (segment, feature_area).
CREATE OR REFRESH STREAMING TABLE silver_flags
AS
SELECT
  flag_id,
  segment_id,
  feature_area,
  flag_key,
  variant,
  rollout_pct,
  updated_date
FROM STREAM read_files('/Volumes/${catalog}/${schema}/raw_data/feature_flags/');
