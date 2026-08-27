-- The ai_classify showcase, deduped: one AI classification call per distinct PM note.
-- silver_conv joins back on pm_note_text to attach slide_signal_score to every snapshot row.
CREATE OR REFRESH MATERIALIZED VIEW note_slide_flags
AS
WITH distinct_notes AS (
  SELECT DISTINCT pm_note_text
  FROM read_files('/Volumes/${catalog}/${schema}/raw_data/conv_snapshots/')
  WHERE pm_note_text IS NOT NULL
),
classified AS (
  SELECT
    pm_note_text,
    ai_classify(
      pm_note_text,
      '["sliding","at_risk","healthy"]',
      MAP('version', '2.1')
    ):response[0].value::STRING AS slide_label
  FROM distinct_notes
)
SELECT
  pm_note_text,
  CASE slide_label
    WHEN 'sliding' THEN 1.0
    WHEN 'at_risk' THEN 0.6
    WHEN 'healthy' THEN 0.1
    ELSE 0.3
  END AS slide_signal_score
FROM classified;
