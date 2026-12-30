package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

func TestClickHouseIndexAdditionReportsTheIndex(t *testing.T) {
	c := qt.New(t)
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_index.sql": "ALTER TABLE events ADD INDEX idx_source source TYPE minmax GRANULARITY 1;",
	}), lint.Options{DirFormat: migrationfile.DirFormatAtlas, Dialect: "clickhouse"})
	c.Assert(err, qt.IsNil)
	c.Assert(projectChanges(fileByName(c, analysis, "1_index.sql").Changes), qt.DeepEquals,
		[]changeProjection{{Kind: lint.SchemaChangeAdd, Object: "idx_source"}})
}

func TestClickHouseExistingParts(t *testing.T) {
	for _, test := range []struct{ name, sql, rule, message string }{
		{"type", "ALTER TABLE shop.events MODIFY COLUMN id UInt64;", "rewrite/mutate-column", "every existing part"},
		{"nullable", "ALTER TABLE events MODIFY COLUMN id Nullable(UInt64);", "rewrite/mutate-column", "mutation"},
		{"swap", "EXCHANGE TABLES events AND events_tmp;", "rewrite/exchange-tables", "are lost"},
		{"index", "ALTER TABLE events MATERIALIZE INDEX idx;", "rewrite/materialize-parts", "every existing part"},
		{"projection", "ALTER TABLE events MATERIALIZE PROJECTION p;", "rewrite/materialize-parts", "every existing part"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{"1_change.sql": test.sql}), lint.Options{DirFormat: migrationfile.DirFormatAtlas, Dialect: "clickhouse"})
			c.Assert(err, qt.IsNil)
			c.Assert(messageOf(analysis.Findings(), test.rule), qt.Contains, test.message)
		})
	}
}

func TestClickHouseEmptyParts(t *testing.T) {
	c := qt.New(t)
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{"1_change.sql": `CREATE TABLE events (id UInt32) ENGINE=MergeTree ORDER BY id;
 ALTER TABLE events MODIFY COLUMN id UInt64;
 ALTER TABLE events MATERIALIZE INDEX idx;
 ALTER TABLE other MODIFY COLUMN id REMOVE DEFAULT;`}), lint.Options{DirFormat: migrationfile.DirFormatAtlas, Dialect: "clickhouse"})
	c.Assert(err, qt.IsNil)
	codes := rulesOf(analysis.Findings())
	c.Assert(codes, qt.Not(qt.Contains), "data-dependent/alter-column-type")
	c.Assert(codes, qt.Not(qt.Contains), "rewrite/mutate-column")
	c.Assert(codes, qt.Not(qt.Contains), "rewrite/materialize-parts")
}
