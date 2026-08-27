-- Segment cohort master — pass-through from raw parquet for Genie/dashboard queries.
CREATE OR REFRESH MATERIALIZED VIEW raw_segments
AS
SELECT
  segment_id,
  cohort,
  platform,
  region,
  mau,
  segment_summary,
  is_active
FROM read_files('/Volumes/${catalog}/${schema}/raw_data/segments/');
