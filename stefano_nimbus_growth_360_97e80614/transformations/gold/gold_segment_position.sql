-- The heart of the pipeline: one row per cohort reflecting its CURRENT conversion position vs. a ~3-week baseline.
CREATE OR REFRESH MATERIALIZED VIEW gold_segment_position
AS
WITH current_pos AS (
  SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY segment_id ORDER BY snapshot_date DESC) AS rn
    FROM silver_conv
  )
  WHERE rn = 1
),
baseline_pos AS (
  SELECT segment_id, conversion_rate_3w_ago FROM (
    SELECT segment_id, conversion_rate AS conversion_rate_3w_ago,
      ROW_NUMBER() OVER (PARTITION BY segment_id ORDER BY snapshot_date ASC) AS rn
    FROM silver_conv
  )
  WHERE rn = 1
),
events_recent AS (
  SELECT segment_id, SUM(sessions) AS sessions_recent
  FROM silver_events
  WHERE event_date >= date_sub(current_date(), 7)
  GROUP BY ALL
),
banded AS (
  SELECT
    cp.segment_id,
    cp.cohort,
    cp.platform,
    cp.region,
    cp.segment_summary,
    cp.mau,
    cp.conversion_rate,
    bp.conversion_rate_3w_ago,
    (bp.conversion_rate_3w_ago - cp.conversion_rate) AS conversion_drop,
    COALESCE(er.sessions_recent, cp.sessions) AS sessions,
    cp.slide_signal_score,
    CASE
      WHEN (bp.conversion_rate_3w_ago - cp.conversion_rate) >= 0.01 AND cp.conversion_rate < 0.032 THEN 'sliding'
      WHEN (bp.conversion_rate_3w_ago - cp.conversion_rate) >= 0.005 THEN 'watch'
      ELSE 'healthy'
    END AS conv_band
  FROM current_pos cp
  JOIN baseline_pos bp ON cp.segment_id = bp.segment_id
  LEFT JOIN events_recent er ON cp.segment_id = er.segment_id
)
SELECT
  segment_id,
  cohort,
  platform,
  region,
  segment_summary,
  mau,
  conversion_rate,
  conversion_rate_3w_ago,
  conversion_drop,
  sessions,
  slide_signal_score,
  conv_band,
  CASE WHEN conv_band IN ('sliding', 'watch')
    THEN mau * conversion_drop * 8 * 12
    ELSE 0
  END AS conversion_at_risk_usd
FROM banded;
