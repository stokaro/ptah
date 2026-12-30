package clickhouse_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

func TestDistributedDDLRequiresEveryHost(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows [][]driver.Value
		want string
	}{
		{"success", [][]driver.Value{{"a", int64(0), "", int64(1)}, {"b", int64(0), "", int64(0)}}, ""},
		{"timeout", [][]driver.Value{{"a", int64(0), "", int64(1)}, {"b", nil, nil, int64(0)}}, "unknown or partial"},
		{"failed host", [][]driver.Value{{"a", int64(0), "", int64(1)}, {"b", int64(42), "failed", int64(0)}}, "unknown or partial"},
		{"unfinished", [][]driver.Value{{"a", int64(0), "", int64(1)}}, "unknown or partial"},
		{"no receipt", nil, "unknown or partial"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(c, func(_ string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
				return dbtest.QueryResult{Columns: []string{"host", "status", "error", "num_hosts_remaining"}, Rows: tc.rows}, nil
			})
			err := clickhouse.NewClickHouseWriter(db.SQL, "app").ExecuteSQL(t.Context(), "DROP TABLE t ON CLUSTER 'prod' SYNC")
			c.Assert(distributedFailure(err), qt.Equals, tc.want)
		})
	}
}

func distributedFailure(err error) string {
	if err == nil {
		return ""
	}
	if strings.Contains(err.Error(), "unknown or partial") {
		return "unknown or partial"
	}
	return err.Error()
}
