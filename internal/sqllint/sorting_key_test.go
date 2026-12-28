package sqllint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqllint"
)

func TestLintSource_EngineKeys(t *testing.T) {
	for _, tt := range []struct {
		name, dialect, sql string
		want               int
	}{
		{name: "sort key", dialect: "clickhouse", sql: "CREATE TABLE t (id UInt32) ENGINE = MergeTree ORDER BY id;"},
		{name: "explicit", dialect: "clickhouse", sql: "CREATE TABLE t (id UInt32) ENGINE = MergeTree PRIMARY KEY id ORDER BY id;"},
		{name: "replacing", dialect: "clickhouse", sql: "CREATE TABLE t (id UInt32) ENGINE = ReplacingMergeTree ORDER BY (id);"},
		{name: "without keys", dialect: "clickhouse", sql: "CREATE TABLE t (id UInt32) ENGINE = Log;"},
		{name: "empty", dialect: "clickhouse", sql: "CREATE TABLE t (id UInt32) ENGINE = MergeTree ORDER BY tuple();", want: 1},
		{name: "different engine grammar", dialect: "mysql", sql: "CREATE TABLE t (id INT) ENGINE = InnoDB;", want: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			findings, err := sqllint.LintSource(c.Context(), sqllint.Source{SQL: tt.sql}, sqllint.Options{SQL: builtintest.Runtime().SQL(), Dialect: tt.dialect})
			c.Assert(err, qt.IsNil)
			c.Assert(findings, qt.HasLen, tt.want)
			for _, finding := range findings {
				c.Assert(finding.Rule, qt.Equals, sqllint.RuleTableWithoutPrimaryKey)
			}
		})
	}
}

func TestLintSource_EmptyMergeTreeKeyAdvice(t *testing.T) {
	c := qt.New(t)
	findings, err := sqllint.LintSource(c.Context(), sqllint.Source{SQL: "CREATE TABLE t (id UInt32) ENGINE = MergeTree ORDER BY tuple();"}, sqllint.Options{SQL: builtintest.Runtime().SQL(), Dialect: "clickhouse"})
	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].SuggestedFix, qt.Contains, "ORDER BY")
	c.Assert(findings[0].SuggestedFix, qt.Not(qt.Contains), "constraint")
}
