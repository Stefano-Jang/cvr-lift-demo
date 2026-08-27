-- Sliding + watch cohorts enriched with matching-experiment and neighbor-flag context — the model/heuristic scoring input.
CREATE OR REFRESH MATERIALIZED VIEW gold_open_sliding
AS
WITH best_experiment AS (
  SELECT tested_cohort, tested_platform, experiment_id, observed_lift FROM (
    SELECT
      tested_cohort,
      tested_platform,
      experiment_id,
      observed_lift,
      ROW_NUMBER() OVER (PARTITION BY tested_cohort, tested_platform ORDER BY observed_lift DESC) AS rn
    FROM read_files('/Volumes/${catalog}/${schema}/raw_data/experiments/')
    WHERE feature_area = 'checkout' AND won = true
  )
  WHERE rn = 1
),
flags_with_cohort AS (
  SELECT sf.flag_key, sf.rollout_pct, s.cohort
  FROM silver_flags sf
  JOIN read_files('/Volumes/${catalog}/${schema}/raw_data/segments/') s
    ON sf.segment_id = s.segment_id
  WHERE sf.feature_area = 'checkout' AND sf.rollout_pct > 0
),
neighbor_flag AS (
  SELECT cohort, flag_key FROM (
    SELECT cohort, flag_key,
      ROW_NUMBER() OVER (PARTITION BY cohort ORDER BY rollout_pct DESC) AS rn
    FROM flags_with_cohort
  )
  WHERE rn = 1
)
SELECT
  gp.segment_id,
  gp.cohort,
  gp.platform,
  gp.region,
  gp.mau,
  gp.conversion_rate,
  gp.conversion_drop,
  gp.conversion_at_risk_usd,
  be.experiment_id IS NOT NULL AS has_matching_experiment,
  be.experiment_id AS matching_experiment_id,
  be.observed_lift AS matching_experiment_lift,
  nf.flag_key AS neighbor_flag_key
FROM gold_segment_position gp
LEFT JOIN best_experiment be
  ON gp.cohort = be.tested_cohort AND gp.platform = be.tested_platform
LEFT JOIN neighbor_flag nf
  ON gp.cohort = nf.cohort
WHERE gp.conv_band IN ('sliding', 'watch');
