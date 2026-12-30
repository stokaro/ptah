package profiling_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/migration/internal/profiling"
)

// A driver can return an empty Go string as the first value in a row.
// Its representation in a shared byte buffer depends on prior scans.
func TestFingerprintNullableStrings(t *testing.T) {
	c := qt.New(t)
	scan := func(rows ...[]driver.Value) string {
		db := dbtest.Open(t, func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
			return dbtest.QueryResult{Columns: []string{"name", "id"}, Rows: rows}, nil
		})
		conn, err := db.SQL.Conn(t.Context())
		c.Assert(err, qt.IsNil)
		defer func() { c.Assert(conn.Close(), qt.IsNil) }()
		data, err := profiling.FingerprintTable(t.Context(), &profiling.ObserverSession{Conn: conn}, "t")
		c.Assert(err, qt.IsNil)
		return data.Fingerprint
	}
	empty, nonempty := []driver.Value{"", int64(1)}, []driver.Value{"a", int64(2)}
	c.Assert(scan(empty, nonempty), qt.Equals, scan(nonempty, empty))
	c.Assert(scan(empty), qt.Not(qt.Equals), scan([]driver.Value{nil, int64(1)}))
}
