package planner_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestDiffStatementClauses(t *testing.T) {
	rt := must.Must(builtin.New())
	for _, tc := range []struct {
		name    string
		view    string
		clauses planext.StatementClauses
	}{
		{"every requested clause", "SELECT id FROM t", planext.StatementClauses{AddTableIfNotExists: true, AddColumnIfNotExists: true, AddIndexIfNotExists: true, DropTableIfExists: true, DropTableCascade: true, MaterializedWithNoData: true}},
		{"existing clause", "SELECT id FROM t WITH NO DATA", planext.StatementClauses{MaterializedWithNoData: true}},
		{"quoted text", "SELECT 'WITH NO DATA' AS label", planext.StatementClauses{MaterializedWithNoData: true}},
		{"no requests", "SELECT id FROM t", planext.StatementClauses{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			read := sqlschema.Options{Owners: rt.SQL()}
			current, _, err := sqlschema.ReadWith(t.Context(), []byte("CREATE TABLE t(id integer); CREATE TABLE old_t(id integer);"), "postgres", nil, read)
			c.Assert(err, qt.IsNil)
			desired, _, err := sqlschema.ReadWith(t.Context(), []byte("CREATE TABLE t(id integer, b integer); CREATE TABLE u(id integer); CREATE INDEX i ON t(id); CREATE MATERIALIZED VIEW m AS "+tc.view+";"), "postgres", nil, read)
			c.Assert(err, qt.IsNil)
			db, err := goschematodb.ToDBSchema(t.Context(), &current, "postgres", rt)
			c.Assert(err, qt.IsNil)
			opts := config.DefaultCompareOptions()
			opts.Dialect = "postgres"
			diff, err := schemadiff.CompareWithOptions(t.Context(), &desired, db, opts, rt)
			c.Assert(err, qt.IsNil)
			sql, err := planner.GenerateSchemaDiffSQLWithOptions(t.Context(), rt, diff, "postgres", planext.Options{Statements: planext.StatementStyleExact, Clauses: tc.clauses})
			c.Assert(err, qt.IsNil)
			for phrase, want := range map[string]bool{
				"CREATE TABLE IF NOT EXISTS": tc.clauses.AddTableIfNotExists,
				"ADD COLUMN IF NOT EXISTS":   tc.clauses.AddColumnIfNotExists,
				"CREATE INDEX IF NOT EXISTS": tc.clauses.AddIndexIfNotExists,
				"DROP TABLE IF EXISTS":       tc.clauses.DropTableIfExists,
				" CASCADE;":                  tc.clauses.DropTableCascade,
			} {
				c.Assert(strings.Contains(sql, phrase), qt.Equals, want, qt.Commentf("%s in %s", phrase, sql))
			}
			count := strings.Count(sql, "WITH NO DATA")
			expected := strings.Count(tc.view, "'WITH NO DATA'")
			expected += map[bool]int{true: 1}[tc.clauses.MaterializedWithNoData]
			c.Assert(count, qt.Equals, expected, qt.Commentf("%s", sql))
		})
	}
}

func TestDiffStatementClausesRefuseUnavailable(t *testing.T) {
	rt := must.Must(builtin.New())
	for _, tc := range []struct {
		dialect, key string
		policy       planext.StatementClauses
	}{
		{"sqlite", "add_column.if_not_exists", planext.StatementClauses{AddColumnIfNotExists: true}},
		{"mysql", "add_index.if_not_exists", planext.StatementClauses{AddIndexIfNotExists: true}},
		{"mysql", "drop_table.cascade", planext.StatementClauses{DropTableCascade: true}},
		{"sqlserver", "add_table.if_not_exists", planext.StatementClauses{AddTableIfNotExists: true}},
		{"sqlite", "materialized.with_no_data", planext.StatementClauses{MaterializedWithNoData: true}},
	} {
		t.Run(tc.dialect+" "+tc.key, func(t *testing.T) {
			c := qt.New(t)
			_, err := planner.GenerateSchemaDiffASTWithOptions(t.Context(), rt, &difftypes.SchemaDiff{}, tc.dialect, planext.Options{Clauses: tc.policy})
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err.Error(), qt.Contains, "diff."+tc.key)
			c.Assert(err.Error(), qt.Contains, tc.dialect)
		})
	}
	c := qt.New(t)
	err := planner.ValidateStatementClauses("oracle", capability.Capabilities{}, planext.StatementClauses{DropTableIfExists: true})
	c.Assert(err, qt.ErrorMatches, ".*diff.drop_table.if_exists.*oracle")
}

func TestDiffStatementClausesDialects(t *testing.T) {
	rt := must.Must(builtin.New())
	tables := planext.StatementClauses{AddTableIfNotExists: true, DropTableIfExists: true}
	indexes := tables
	indexes.AddIndexIfNotExists = true
	columns := indexes
	columns.AddColumnIfNotExists = true
	const before = "CREATE TABLE t(id integer); CREATE TABLE old_t(id integer);"
	const after = "CREATE TABLE t(id integer,b integer); CREATE TABLE u(id integer); CREATE INDEX i ON t(id);"
	for _, tc := range []struct {
		dialect       string
		clauses       planext.StatementClauses
		before, after string
	}{
		{"mariadb", columns, before, after},
		{"mysql", tables, before, after},
		{"sqlite", indexes, before, after},
		{"sqlserver", planext.StatementClauses{DropTableIfExists: true}, before, "CREATE TABLE t(id integer);"},
		{"cockroachdb", columns, before, after},
		{"yugabytedb", columns, before, after},
		{"clickhouse", columns,
			"CREATE TABLE t(id UInt32) ENGINE=MergeTree ORDER BY id; CREATE TABLE old_t(id UInt32) ENGINE=MergeTree ORDER BY id;",
			"CREATE TABLE t(id UInt32,b UInt32, INDEX i id TYPE minmax GRANULARITY 1) ENGINE=MergeTree ORDER BY id; CREATE TABLE u(id UInt32) ENGINE=MergeTree ORDER BY id;"},
	} {
		t.Run(tc.dialect, func(t *testing.T) {
			c := qt.New(t)
			read := sqlschema.Options{Owners: rt.SQL()}
			current, _, err := sqlschema.ReadWith(t.Context(), []byte(tc.before), tc.dialect, nil, read)
			c.Assert(err, qt.IsNil)
			desired, _, err := sqlschema.ReadWith(t.Context(), []byte(tc.after), tc.dialect, nil, read)
			c.Assert(err, qt.IsNil)
			db, err := goschematodb.ToDBSchema(t.Context(), &current, tc.dialect, rt)
			c.Assert(err, qt.IsNil)
			opts := config.DefaultCompareOptions()
			opts.Dialect = tc.dialect
			diff, err := schemadiff.CompareWithOptions(t.Context(), &desired, db, opts, rt)
			c.Assert(err, qt.IsNil)
			sql, err := planner.GenerateSchemaDiffSQLWithOptions(t.Context(), rt, diff, tc.dialect, planext.Options{Statements: planext.StatementStyleExact, Clauses: tc.clauses})
			c.Assert(err, qt.IsNil)
			for phrase, want := range map[string]bool{
				"CREATE TABLE IF NOT EXISTS": tc.clauses.AddTableIfNotExists,
				"ADD COLUMN IF NOT EXISTS":   tc.clauses.AddColumnIfNotExists,
				"INDEX IF NOT EXISTS":        tc.clauses.AddIndexIfNotExists,
				"DROP TABLE IF EXISTS":       tc.clauses.DropTableIfExists,
			} {
				c.Assert(strings.Contains(sql, phrase), qt.Equals, want, qt.Commentf("%s in %s", phrase, sql))
			}
		})
	}
}
