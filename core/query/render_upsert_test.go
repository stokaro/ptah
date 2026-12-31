package query_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/query"
)

// UPSERT INTO is YDB's statement. The refusal recommends OnConflictDoUpdate only
// where the dialect has it, in the form the dialect takes.
func TestRenderInsert_FailurePath_UpsertOutsideYDB(t *testing.T) {
	const (
		namesKey = ", and here an upsert names the key it watches; use OnConflictDoUpdate"
		everyKey = ", and here an upsert fires for every unique key; use OnConflictDoUpdate without naming a key"
	)
	for _, tt := range []struct{ dialect, advice string }{
		{platform.Postgres, namesKey},
		{platform.CockroachDB, namesKey},
		{platform.SQLite, namesKey},
		{platform.MySQL, everyKey},
		{platform.MariaDB, everyKey},
		{platform.SQLServer, ", and this builder emits no upsert for sqlserver"},
		{platform.Oracle, ", and this builder emits no upsert for oracle"},
		{platform.ClickHouse, ", and this builder emits no upsert for clickhouse"},
	} {
		t.Run(tt.dialect, func(t *testing.T) {
			c := qt.New(t)
			got, args, err := query.RenderInsert(
				query.UpsertInto("users").Columns("id", "name").Values(int64(1), "a").Build(), tt.dialect)
			c.Assert(err, qt.ErrorMatches,
				"renderer: "+tt.dialect+" has no UPSERT statement: UPSERT INTO is YDB's"+tt.advice)
			c.Assert(got, qt.Equals, "")
			c.Assert(args, qt.IsNil)
		})
	}
}

// RETURNING follows the target's key on every dialect: SQLite takes it from
// 3.35, and a caller that names the older line is refused.
func TestRenderInsertWithCapabilities_FailurePath_ReturningOnOldSQLite(t *testing.T) {
	c := qt.New(t)
	got, args, err := query.RenderInsertWithCapabilities(
		query.InsertInto("t").Columns("a").Values(int64(1)).Returning("id").Build(),
		platform.SQLite, capability.SQLite324())
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, "renderer: RETURNING, which requires target capability returning_clause, "+
		"unavailable on this sqlite target")
	c.Assert(got, qt.Equals, "")
	c.Assert(args, qt.IsNil)
}
