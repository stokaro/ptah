package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// TestOwnerStatementsReportTheirChanges pins that a statement an owner reads
// counts as the change its operation reports: a PostgreSQL CREATE EXTENSION
// adds the extension, and COMMENT ON EXTENSION modifies it. Each statement
// is read alone, so the comment counts though nothing before it in its own
// read declares the extension.
func TestOwnerStatementsReportTheirChanges(t *testing.T) {
	c := qt.New(t)
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_extension.sql": "CREATE EXTENSION IF NOT EXISTS pg_trgm;\nCOMMENT ON EXTENSION pg_trgm IS 'trigrams';",
	}), lint.Options{DirFormat: migrationfile.DirFormatAtlas, Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(projectChanges(fileByName(c, analysis, "1_extension.sql").Changes), qt.DeepEquals, []changeProjection{
		{Kind: lint.SchemaChangeAdd, Object: "pg_trgm"},
		{Kind: lint.SchemaChangeModify, Object: "pg_trgm"},
	})
}

// TestExtensionChangesReportTheirChanges pins that DROP EXTENSION and ALTER
// EXTENSION, read through the extension owner, count as the drop and the
// change their operations report, in each spelling the owner reads. A
// statement the parse cannot model contributes no change, so these
// statements reach the count and the review scope only through the owner.
func TestExtensionChangesReportTheirChanges(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []changeProjection
	}{
		{name: "a drop", sql: "DROP EXTENSION pg_trgm;", want: []changeProjection{{Kind: lint.SchemaChangeDrop, Object: "pg_trgm"}}},
		{name: "a guarded drop with its dependents", sql: "DROP EXTENSION IF EXISTS pg_trgm CASCADE;",
			want: []changeProjection{{Kind: lint.SchemaChangeDrop, Object: "pg_trgm"}}},
		{name: "an update", sql: "ALTER EXTENSION hstore UPDATE TO '1.8';", want: []changeProjection{{Kind: lint.SchemaChangeModify, Object: "hstore"}}},
		{name: "a move", sql: "ALTER EXTENSION citext SET SCHEMA ext;", want: []changeProjection{{Kind: lint.SchemaChangeModify, Object: "citext"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{"1_change.sql": test.sql}),
				lint.Options{DirFormat: migrationfile.DirFormatAtlas, Dialect: "postgres"})

			c.Assert(err, qt.IsNil)
			c.Assert(projectChanges(fileByName(c, analysis, "1_change.sql").Changes), qt.DeepEquals, test.want)
		})
	}
}

// TestExtensionDropsAreDestructive pins that a drop the owner reads still
// meets destructive/drop-object, CASCADE included, with and without a named target.
func TestExtensionDropsAreDestructive(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
	}{
		{name: "a drop", dialect: "postgres", sql: "DROP EXTENSION pg_trgm;"},
		{name: "a drop with its dependents", dialect: "postgres", sql: "DROP EXTENSION IF EXISTS pg_trgm CASCADE;"},
		{name: "a drop in a run that names no target", sql: "DROP EXTENSION pg_trgm CASCADE;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(lintOneDialect(c, test.dialect, test.sql), qt.DeepEquals, []string{"destructive/drop-object"})
		})
	}
}

// TestOwnerCommandsReportTheirChanges pins that the ALTER and DROP statements
// Ptah writes for a named collection, a settings profile and an aggregate are
// read, count as the changes they make, and meet destructive/drop-object where
// they drop.
func TestOwnerCommandsReportTheirChanges(t *testing.T) {
	dropped, none := []string{"destructive/drop-object"}, make([]string, 0)
	tests := []struct {
		name, dialect, sql string
		want               changeProjection
		rules              []string
	}{
		{"a dropped named collection", "clickhouse", "DROP NAMED COLLECTION source;", changeProjection{Kind: lint.SchemaChangeDrop, Object: "source"}, dropped},
		{"a guarded drop of a named collection", "clickhouse", "DROP NAMED COLLECTION IF EXISTS source;", changeProjection{Kind: lint.SchemaChangeDrop, Object: "source"}, dropped},
		{"a changed named collection", "clickhouse", "ALTER NAMED COLLECTION source SET password = $PTAH_SECRET_X NOT OVERRIDABLE DELETE port, host;",
			changeProjection{Kind: lint.SchemaChangeModify, Object: "source"}, none},
		{"a dropped settings profile", "clickhouse", "DROP SETTINGS PROFILE analyst;", changeProjection{Kind: lint.SchemaChangeDrop, Object: "analyst"}, dropped},
		{"a changed settings profile", "clickhouse", "ALTER SETTINGS PROFILE analyst SETTINGS INHERIT default, max_threads = 8 MAX 16 CONST TO ALL EXCEPT admin;",
			changeProjection{Kind: lint.SchemaChangeModify, Object: "analyst"}, none},
		{"a settings profile without settings and users", "clickhouse", "ALTER SETTINGS PROFILE analyst SETTINGS NONE TO NONE;", changeProjection{Kind: lint.SchemaChangeModify, Object: "analyst"}, none},
		{"a dropped aggregate", "postgres", `DROP AGGREGATE "app"."sumsq"(double precision);`, changeProjection{Kind: lint.SchemaChangeDrop, Object: "app.sumsq(double precision)"}, dropped},
		{"a comment on an aggregate", "postgres", `COMMENT ON AGGREGATE "app"."sumsq"(double precision) IS 'sum';`, changeProjection{Kind: lint.SchemaChangeModify, Object: "app.sumsq(double precision)"}, none},
		{"a guarded drop of an aggregate", "postgres", "DROP AGGREGATE IF EXISTS total(*) CASCADE;", changeProjection{Kind: lint.SchemaChangeDrop, Object: "total(*)"}, dropped},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{"1_change.sql": test.sql}),
				lint.Options{DirFormat: migrationfile.DirFormatAtlas, Dialect: test.dialect})

			c.Assert(err, qt.IsNil)
			c.Assert(projectChanges(fileByName(c, analysis, "1_change.sql").Changes), qt.DeepEquals, []changeProjection{test.want})
			c.Assert(lintOneDialect(c, test.dialect, test.sql), qt.DeepEquals, test.rules)
		})
	}
}

// TestOwnerCommandsOutsideTheGrammar_FailurePath pins that lint says it did not
// read a statement whose form the owner does not know, and quotes no value of a
// named collection.
func TestOwnerCommandsOutsideTheGrammar_FailurePath(t *testing.T) {
	tests := []struct{ name, dialect, sql, want string }{
		{"a drop on a cluster", "clickhouse", "DROP NAMED COLLECTION source ON CLUSTER main;", "ON CLUSTER is not supported"},
		{"a value without quotes", "clickhouse", "ALTER NAMED COLLECTION source SET password = hunter2;", "expected a number, a string, true or false"},
		{"an ALTER without a change", "clickhouse", "ALTER NAMED COLLECTION source;", "expected SET or DELETE"},
		{"a renamed profile", "clickhouse", "ALTER SETTINGS PROFILE analyst RENAME TO reader;", "expected SETTINGS or TO"},
		{"two dropped profiles", "clickhouse", "DROP SETTINGS PROFILE analyst, reader;", "unexpected text after the statement"},
		{"two dropped aggregates", "postgres", "DROP AGGREGATE total(*), sumsq(float8);", "after DROP AGGREGATE total"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			findings := ofRule(analyzeUnparsed(c, test.dialect, test.sql, "SELECT 1;", lint.UnparsedAll), "coverage/unparsed-statement")

			c.Assert(findings, qt.HasLen, 1)
			c.Assert(findings[0].Message, qt.Contains, test.want)
			c.Assert(findings[0].Message, qt.Not(qt.Contains), "hunter2")
		})
	}
}
