-- Current + recent conversion position per cohort, enriched with segment dims and the ai_classify slide signal.
CREATE OR REFRESH STREAMING TABLE silver_conv
CLUSTER BY (snapshot_date)
AS
SELECT
  cs.segment_id,
  cs.snapshot_date,
  cs.conversion_rate,
  cs.sessions,
  cs.pm_note_text,
  s.cohort,
  s.platform,
  s.region,
  s.segment_summary,
  s.mau,
  nsf.slide_signal_score
FROM STREAM read_files('/Volumes/${catalog}/${schema}/raw_data/conv_snapshots/') cs
JOIN read_files('/Volumes/${catalog}/${schema}/raw_data/segments/') s
  ON cs.segment_id = s.segment_id
LEFT JOIN note_slide_flags nsf
  ON cs.pm_note_text = nsf.pm_note_text;
