package builtindialects

// OracleStandaloneTablePredicate requires t to be a row from ALL_TABLES. A storage table of a
// nested collection, secondary index, index-organized table, materialized
// view or materialized view log goes with its owner on cleanup. A table a
// view borrows through ON PREBUILT TABLE remains a table in its own right.
const OracleStandaloneTablePredicate = `
  AND NVL(t.nested, 'NO') <> 'YES'
  AND NVL(t.secondary, 'N') <> 'Y'
  AND NVL(t.iot_type, ' ') NOT IN ('IOT_OVERFLOW', 'IOT_MAPPING')
  AND NOT EXISTS (
        SELECT 1 FROM all_mview_logs ml
        WHERE ml.log_owner = t.owner AND ml.log_table = t.table_name)
  AND NOT EXISTS (
        SELECT 1 FROM all_mviews m
        WHERE m.owner = t.owner AND m.container_name = t.table_name
          AND m.build_mode <> 'PREBUILT')`
