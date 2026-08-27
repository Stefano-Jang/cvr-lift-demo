-- The ranked feature action per sliding cohort, built by a pipeline heuristic:
-- net_value = conversion_lift × mau × per_conversion_revenue($8) × 12 (annualized) − ship_cost.
CREATE OR REFRESH MATERIALIZED VIEW gold_action_recommendations
AS
WITH candidates AS (
  SELECT segment_id, mau,
    'ship_proven_variant' AS action_type,
    CASE WHEN has_matching_experiment THEN matching_experiment_lift * 0.7 ELSE 0.003 END AS conversion_lift,
    5000.0 AS ship_cost_usd
  FROM gold_open_sliding
  UNION ALL
  SELECT segment_id, mau,
    'rollout_existing_flag' AS action_type,
    0.006 AS conversion_lift,
    500.0 AS ship_cost_usd
  FROM gold_open_sliding
  UNION ALL
  SELECT segment_id, mau,
    'ship_alt_variant' AS action_type,
    0.004 AS conversion_lift,
    5000.0 AS ship_cost_usd
  FROM gold_open_sliding
),
scored AS (
  SELECT
    segment_id,
    action_type,
    conversion_lift,
    ship_cost_usd,
    (conversion_lift * mau * 8 * 12) - ship_cost_usd AS net_value_usd
  FROM candidates
),
ranked_top AS (
  SELECT segment_id, action_type, conversion_lift, net_value_usd FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY segment_id ORDER BY net_value_usd DESC) AS rn
    FROM scored
  )
  WHERE rn = 1
),
ranking_json AS (
  SELECT
    segment_id,
    TO_JSON(
      SORT_ARRAY(
        COLLECT_LIST(STRUCT(net_value_usd, action_type, conversion_lift, ship_cost_usd)),
        FALSE
      )
    ) AS action_ranking
  FROM scored
  GROUP BY ALL
)
SELECT
  rt.segment_id,
  rt.action_type AS recommended_action,
  rt.conversion_lift AS predicted_conversion_lift,
  rt.net_value_usd AS predicted_net_value_usd,
  rj.action_ranking,
  current_timestamp() AS scored_at
FROM ranked_top rt
JOIN ranking_json rj ON rt.segment_id = rj.segment_id;
