package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

func TestViewComparisonPreservesOutputNamesAndExpressionGrouping(t *testing.T) {
	tests := []struct {
		name, dialect, current, desired string
		changed                         bool
	}{
		{"SQLite aggregate output", "sqlite", "SELECT count(id) FROM t", "SELECT count(id) AS count FROM t", true},
		{"MySQL aggregate output", "mysql", "SELECT count(id) AS count FROM t", "SELECT count(id) FROM t", true},
		{"SQLite computed output", "sqlite", "SELECT a - b FROM t", "SELECT a - b AS b FROM t", true},
		{"qualified column default", "sqlite", "SELECT t.b FROM t", "SELECT t.b AS b FROM t", false},
		{"PostgreSQL aggregate default", "postgres", "SELECT count(*) AS count FROM t", "SELECT count(*) FROM t", false},
		{"SQLite multiplication", "sqlite", "SELECT sum(a = 1 * b) AS n FROM t", "SELECT sum((a = 1) * b) AS n FROM t", true},
		{"MySQL addition", "mysql", "SELECT 1 + (a = b) AS n FROM t", "SELECT 1 + a = b AS n FROM t", true},
		{"PostgreSQL cast", "postgres", "SELECT (a = 1)::integer AS n FROM t", "SELECT a = 1::integer AS n FROM t", true},
		{"SQLite redundant predicate group", "sqlite", "SELECT id FROM t WHERE (a = 1) AND (b = 2)", "SELECT id FROM t WHERE a = 1 AND b = 2", false},
		{"SQLite apostrophe in a comment", "sqlite", "SELECT -- don't touch\n 'Active' AS n FROM t", "SELECT -- don't touch\n 'ACTIVE' AS n FROM t", true},
		{"SQLite comment and formatting", "sqlite", "SELECT /* don't touch */ 'Active' AS n FROM t", "select 'Active' as n from t", false},
		{"SQLite comment marker in a string", "sqlite", "SELECT '-- Active' AS n", "SELECT '-- ACTIVE' AS n", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := compare.ViewDefinitionsWithDialect(
				schemamodel.View{Name: "v", Body: test.desired},
				catalog.View{Name: "v", Body: test.current},
				test.dialect,
			)
			c.Assert(diff.Changes["body"] != "", qt.Equals, test.changed)
		})
	}
}

func TestTriggerComparisonPreservesStatementsAndExpressionGrouping(t *testing.T) {
	tests := []struct {
		name, dialect, current, desired string
	}{
		{"SQLite apostrophe in a comment", platform.SQLite, "BEGIN -- don't touch\n UPDATE t SET s = 'Active'; END", "BEGIN -- don't touch\n UPDATE t SET s = 'ACTIVE'; END"},
		{"SQLite moved statement", platform.SQLite, "BEGIN -- purge: DELETE FROM log;\n SELECT 1; END", "BEGIN -- purge:\n DELETE FROM log;\n SELECT 1; END"},
		{"MySQL parentheses", platform.MySQL, "SET NEW.a = 1 + NEW.a = NEW.b", "SET NEW.a = 1 + (NEW.a = NEW.b)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := compare.TriggerDefinitions(
				schemamodel.Trigger{Name: "tr", Table: "t", Timing: "AFTER", Event: "INSERT", ForEach: "ROW", Body: test.desired},
				catalog.Trigger{Name: "tr", Table: "t", Timing: "AFTER", Event: "INSERT", ForEach: "ROW", Body: test.current},
				test.dialect,
				identifier.ForDialect(test.dialect),
			)
			c.Assert(diff.Changes["body"], qt.Not(qt.Equals), "")
		})
	}
}
