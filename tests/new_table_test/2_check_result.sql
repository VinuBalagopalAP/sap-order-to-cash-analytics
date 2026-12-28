-- Databricks SQL Editor, after the pipeline has succeeded. Run one query at a time.

-- 1. Expect 20 rows, all Succeeded, including zz_test_table with 3 rows.
--    zz_test_table shows FULL the first time, because a first load is always full.
SELECT table_name, load_type, reason, status, file_rows, rows_written, table_rows, logged_at
FROM databricks_sdotc.bronze_delta.load_log
WHERE run_id = (
  SELECT run_id FROM databricks_sdotc.bronze_delta.load_log ORDER BY logged_at DESC LIMIT 1
)
ORDER BY table_name DESC;

-- 2. Expect 3 rows, with test_id 0001 to 0003
SELECT mandt, test_id, test_text FROM databricks_sdotc.bronze_delta.zz_test_table ORDER BY test_id;
