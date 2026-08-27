-- Ship-outcome history denormalized with cohort/platform dims — training signal for the action heuristic.
CREATE OR REFRESH STREAMING TABLE silver_experiment_outcomes
AS
SELECT
  eo.outcome_id,
  eo.segment_id,
  s.cohort,
  s.platform,
  s.region,
  eo.action_type,
  eo.had_matching_experiment,
  eo.conversion_at_action,
  eo.initiated_date,
  eo.ship_cost_usd,
  eo.conversion_lift,
  eo.users_recovered
FROM STREAM read_files('/Volumes/${catalog}/${schema}/raw_data/experiment_outcomes/') eo
JOIN read_files('/Volumes/${catalog}/${schema}/raw_data/segments/') s
  ON eo.segment_id = s.segment_id;
