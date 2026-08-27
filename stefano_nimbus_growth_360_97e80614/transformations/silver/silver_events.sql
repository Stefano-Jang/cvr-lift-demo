-- Per cohort×day conversion rollup from raw_events, enriched with segment dimensions.
CREATE OR REFRESH STREAMING TABLE silver_events
CLUSTER BY (event_date)
AS
SELECT
  e.segment_id,
  e.event_date,
  s.cohort,
  s.platform,
  s.region,
  COUNT(1) AS sessions,
  SUM(CASE WHEN e.converted THEN 1 ELSE 0 END) AS conversions,
  SUM(CASE WHEN e.converted THEN 1 ELSE 0 END) / COUNT(1) AS conversion_rate,
  SUM(e.revenue_usd) AS revenue
FROM STREAM read_files('/Volumes/${catalog}/${schema}/raw_data/events/') e
JOIN read_files('/Volumes/${catalog}/${schema}/raw_data/segments/') s
  ON e.segment_id = s.segment_id
GROUP BY ALL;
