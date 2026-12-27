package builtindialects

// OracleKeptTable is a condition over a row t of ALL_TABLES that holds for a table
// Oracle keeps for another object of the schema, and is never NULL. The four
// queries that list a user's tables read it: the schema reader's, the
// cleanup's, the seed fence's and the dev database check's.
//
// The catalog lists such a table beside the user's own. Read as one, a plan
// for an unchanged schema drops it, and the server refuses the drop or takes
// away what another object needs. A cleanup that names it stops, because the
// table went with the object it belongs to. Measured on Oracle Free 23.26.4:
//
//   - the storage table of a nested table column, whose name the user chooses,
//     has NESTED 'YES'. DROP TABLE answers ORA-22914.
//   - a table of a domain index, such as an Oracle Text index, has SECONDARY
//     'Y'.
//   - the overflow segment and the mapping table of an index-organized table
//     have IOT_TYPE 'IOT_OVERFLOW' and 'IOT_MAPPING'.
//   - the log of a materialized view, MLOG$_<master>, is a LOG_TABLE of
//     ALL_MVIEW_LOGS. Oracle 19c also creates a temporary RUPD$_ table
//     for a primary key log. Match its suffix to the log in the same
//     schema, since a user table can have the same prefix.
//   - a materialized view keeps its rows in its CONTAINER_NAME, and that table
//     goes with the view. A table a view was made of with ON PREBUILT TABLE is
//     the user's: DROP MATERIALIZED VIEW leaves it in place. A view created
//     FOR UPDATE has a second table, USLOG$_<view>, its UPDATE_LOG.
//   - a vector index keeps its data in tables named after it,
//     VECTOR$<index>$<number>..., which no column of the catalog marks.
const OracleKeptTable = `(NVL(t.nested, 'NO') = 'YES'
   OR NVL(t.secondary, 'N') = 'Y'
   OR NVL(t.iot_type, 'IOT') <> 'IOT'
   OR EXISTS (
        SELECT 1 FROM all_mviews m
        WHERE m.owner = t.owner AND (m.container_name = t.table_name AND m.build_mode <> 'PREBUILT' OR m.update_log = t.table_name))
   OR EXISTS (
        SELECT 1 FROM all_mview_logs l
        WHERE l.log_owner = t.owner AND (l.log_table = t.table_name
          OR t.temporary = 'Y' AND l.primary_key = 'YES' AND t.table_name = 'RUPD$_' || SUBSTR(l.log_table, 7)))
   OR EXISTS (
        SELECT 1 FROM all_indexes x
        WHERE x.owner = t.owner AND x.index_type = 'VECTOR'
          AND INSTR(t.table_name, 'VECTOR$' || x.index_name || '$') = 1))`

// OracleViewContainer is a condition over a row t of ALL_TABLES that holds for the table
// a materialized view keeps its rows in, a prebuilt one included. A list of
// the schema's tables leaves it out, because the view of its name is what the
// schema holds.
const OracleViewContainer = `EXISTS (
        SELECT 1 FROM all_mviews m
        WHERE m.owner = t.owner AND m.container_name = t.table_name)`
