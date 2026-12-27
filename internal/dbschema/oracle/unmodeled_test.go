package oracle_test

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/oracle"
	"ptah.run/internal/readscope"
)

// unmodeledCatalog is accountTablesCatalog with a property the model does not
// hold on its table, its columns, its index, its sequence, its materialized
// view and its function, and on objects the read does not describe: a table
// Oracle keeps, the sequence of an identity column and a view. The values are
// what Oracle 23.26.4 gives.
func unmodeledCatalog(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	folded := strings.ToLower(query)
	switch {
	case strings.Contains(folded, "from all_tables ut"):
		return dbtest.QueryResult{Columns: []string{"TABLE_NAME", "PARTITIONED", "IOT_TYPE", "EXTERNAL", "CLUSTER_NAME"}, Rows: [][]driver.Value{
			{"SYS_IOT_OVER_1", "NO", "IOT_OVERFLOW", "NO", " "},
			{"T1", "YES", "IOT", "NO", " "},
			{"T2", "NO", " ", "NO", "CL"},
		}}, nil
	case strings.Contains(folded, "from all_tab_cols uc"):
		return dbtest.QueryResult{Columns: []string{"TABLE_NAME", "COLUMN_NAME", "HIDDEN_COLUMN"}, Rows: [][]driver.Value{
			{"T1", "LEGACY", "YES"}, {"T1", "STATUS", "NO"}, {"VV", "SECRET", "YES"},
		}}, nil
	case strings.Contains(folded, "from all_indexes ui"):
		return dbtest.QueryResult{Columns: []string{"INDEX_NAME", "TABLE_NAME", "INDEX_TYPE", "PARTITIONED"}, Rows: [][]driver.Value{
			{"I_MLOG$_T1", "MLOG$_T1", "BITMAP", "NO"}, {"T2_NOTE", "T2", "NORMAL/REV", "YES"},
		}}, nil
	case strings.Contains(folded, "from all_sequences us"):
		return dbtest.QueryResult{Columns: []string{"SEQUENCE_NAME", "ORDER_FLAG", "SESSION_FLAG", "SCALE_FLAG", "KEEP_VALUE"}, Rows: [][]driver.Value{
			{"ISEQ$$_1", "Y", "N", "N", "N"}, {"S1", "Y", "N", "Y", "N"},
		}}, nil
	case strings.Contains(folded, "from all_mviews um"):
		return dbtest.QueryResult{Columns: []string{"MVIEW_NAME", "BUILD_MODE", "REFRESH_METHOD", "REFRESH_MODE", "REWRITE_ENABLED", "UPDATABLE", "INTERVAL"},
			Rows: [][]driver.Value{
				{"MV0", "IMMEDIATE", "FORCE", "DEMAND", "N", "N", nil},
				{"MV1", "DEFERRED", "FAST", "COMMIT", "Y", "N", nil},
				{"MV2", "PREBUILT", "NEVER", "NEVER", "N", "Y", nil},
				{"MV3", "IMMEDIATE", "FORCE", "DEMAND", "N", "N", "SYSDATE + 1"},
			}}, nil
	case strings.Contains(folded, "from all_arguments"):
		return dbtest.QueryResult{Columns: []string{
			"OBJECT_NAME", "POSITION", "ARGUMENT_NAME", "DATA_TYPE", "IN_OUT", "TYPE_OWNER", "TYPE_NAME", "TYPE_SUBNAME", "DEFAULTED",
		}, Rows: [][]driver.Value{
			{"RP", int64(1), "A", "NUMBER", "IN", " ", " ", " ", "Y"},
			{"RT", int64(0), " ", "NUMBER", "OUT", " ", " ", " ", "N"},
			{"RT", int64(1), "X", "NUMBER", "IN", " ", " ", " ", "Y"},
		}}, nil
	case strings.Contains(folded, "from all_source"):
		return dbtest.QueryResult{Columns: []string{"NAME", "TYPE", "TEXT"}, Rows: [][]driver.Value{
			{"RP", "PROCEDURE", "PROCEDURE rp wrapped \na000000\n1\nabcd\n"},
			{"RT", "FUNCTION", "FUNCTION rt(x NUMBER DEFAULT 1) RETURN NUMBER RESULT_CACHE IS\n"},
			{"RT", "FUNCTION", "BEGIN RETURN x; END;\n"},
		}}, nil
	}
	return accountTablesCatalog(query, args)
}

// TestReader_RecordsThePropertiesItDoesNotDescribe names each property the
// model does not hold, with its object and a reason, and names none of an
// object the read leaves out. The objects are described as before.
func TestReader_RecordsThePropertiesItDoesNotDescribe(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, unmodeledCatalog)

	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())

	c.Assert(err, qt.IsNil)
	var got []string
	for _, object := range read.UnmodeledObjects {
		option, _, _ := strings.Cut(strings.TrimPrefix(object.Reason, "Ptah does not model "), ",")
		got = append(got, strings.Join([]string{object.Kind, object.Name, object.Table, object.PropertyOf, option}, "|"))
	}
	c.Assert(got, qt.DeepEquals, []string{
		"procedure clause|RP||function|the default value of a parameter",
		"function clause|RT||function|RESULT_CACHE",
		"table partitioning|T1|T1||the partitions of an Oracle table",
		"table organization|T1|T1||ORGANIZATION INDEX",
		"table organization|T2|T2||the cluster CL the table is stored in",
		"invisible column|T1.LEGACY|T1||INVISIBLE",
		"column default|T1.STATUS|T1||DEFAULT ON NULL",
		"index type|T2_NOTE|T2||an index of type NORMAL/REV",
		"index partitioning|T2_NOTE|T2||the partitions of an Oracle index",
		"sequence option|S1||sequence|ORDER",
		"sequence option|S1||sequence|SCALE",
		"materialized view option|MV1||materialized_view|BUILD DEFERRED",
		"materialized view option|MV1||materialized_view|REFRESH FAST ON COMMIT",
		"materialized view option|MV1||materialized_view|ENABLE QUERY REWRITE",
		"materialized view option|MV2||materialized_view|ON PREBUILT TABLE",
		"materialized view option|MV2||materialized_view|NEVER REFRESH",
		"materialized view option|MV2||materialized_view|FOR UPDATE",
		"materialized view option|MV3||materialized_view|REFRESH NEXT SYSDATE + 1",
	})
	c.Assert(accountObjectNames(c, read), qt.DeepEquals, accountObjectNames(c, readAccountTables(c)))
}

// TestReader_AnAuthoredReadRecordsNoProperty reads the same account as a run
// reads the objects it created itself, which no source could declare with such
// a property.
func TestReader_AnAuthoredReadRecordsNoProperty(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, unmodeledCatalog)

	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(readscope.Authored(context.Background()))

	c.Assert(err, qt.IsNil)
	c.Assert(read.UnmodeledObjects, qt.DeepEquals, []catalog.UnmodeledObject(nil))
}
