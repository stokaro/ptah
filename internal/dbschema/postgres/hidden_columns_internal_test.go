package postgres

// White-box testing required: the hidden-column preflight uses the PostgreSQL reader’s private connection facts.

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/readscope"
)

func TestCockroachHiddenColumnPreflightNamesTheUserColumn(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		c.Check(query, qt.Contains, "a.attishidden")
		c.Check(query, qt.Contains, "unique_rowid()")
		c.Check(query, qt.Contains, "ttl_expire_after")
		c.Check(query, qt.Contains, "fnv32")
		return dbtest.QueryResult{Columns: []string{"table", "column"}, Rows: [][]driver.Value{{"accounts", "hidden_label"}}}, nil
	})
	reader := &Reader{db: db.SQL, schema: "public", dialect: platform.CockroachDB, caps: capability.ForDialect(platform.CockroachDB)}

	err := reader.refuseUserHiddenColumns(t.Context())
	c.Assert(err, qt.ErrorMatches, ".*hidden_label.*accounts.*NOT VISIBLE.*")
	excluded := readscope.Selecting(t.Context(), func(readscope.Read) []bool { return []bool{false} })
	c.Assert(reader.refuseUserHiddenColumns(excluded), qt.IsNil)
}
