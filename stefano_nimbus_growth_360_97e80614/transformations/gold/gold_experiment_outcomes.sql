-- Pass-through ship-outcome history — the heuristic's coefficient source (and optional ML training table).
CREATE OR REFRESH MATERIALIZED VIEW gold_experiment_outcomes
AS
SELECT
  outcome_id,
  segment_id,
  cohort,
  platform,
  region,
  action_type,
  had_matching_experiment,
  conversion_at_action,
  ship_cost_usd,
  conversion_lift,
  users_recovered,
  initiated_date
FROM silver_experiment_outcomes;
