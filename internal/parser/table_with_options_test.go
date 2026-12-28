package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// A table's WITH list keeps each value as the statement means it: a string
// literal by its content, a doubled quote inside it as one quote, and a word
// or a number, a negative one included, as written. A YAML or Go declaration
// states the same option by its content, so the owner that reads the option
// sees one spelling whichever source declared it (stokaro/ptah#6607).
func TestParser_TableWithOptions_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want map[string]string
	}{
		{
			name: "bare boolean option",
			sql:  "CREATE TABLE t (a int) WITH (autovacuum_enabled, fillfactor=80);",
			want: map[string]string{"autovacuum_enabled": "true", "fillfactor": "80"},
		},
		{
			name: "string literals",
			sql:  "CREATE TABLE events (id INT8 PRIMARY KEY) WITH (ttl_expire_after = '3 days', ttl_job_cron = '@hourly');",
			want: map[string]string{"ttl_expire_after": "3 days", "ttl_job_cron": "@hourly"},
		},
		{
			name: "a doubled quote inside a literal",
			sql:  "CREATE TABLE events (id INT8 PRIMARY KEY, at TIMESTAMPTZ) WITH (ttl_expiration_expression = '(at + INTERVAL ''1 day'')');",
			want: map[string]string{"ttl_expiration_expression": "(at + INTERVAL '1 day')"},
		},
		{
			name: "words and numbers",
			sql:  "CREATE TABLE events (id INT8 PRIMARY KEY) WITH (fillfactor = 70, autovacuum_enabled = false, ttl_select_batch_size = -1);",
			want: map[string]string{"fillfactor": "70", "autovacuum_enabled": "false", "ttl_select_batch_size": "-1"},
		},
	}
	for _, dialect := range []string{platform.Postgres, platform.CockroachDB} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				statements, err := parser.NewParser(test.sql, parser.WithDialect(dialect)).Parse()

				c.Assert(err, qt.IsNil)
				c.Assert(statements.Statements, qt.HasLen, 1)
				table, isTable := statements.Statements[0].(*ast.CreateTableNode)
				c.Assert(isTable, qt.IsTrue)
				c.Assert(table.Options, qt.DeepEquals, test.want)
			})
		}
	}
}

func TestParser_TableWithOptions_FailurePath(t *testing.T) {
	c := qt.New(t)

	statements, err := parser.NewParser("CREATE TABLE events (id INT8 PRIMARY KEY) WITH (fillfactor = );",
		parser.WithDialect(platform.Postgres)).Parse()

	c.Assert(err, qt.ErrorMatches, `.*expected a value after 'fillfactor =' in WITH clause`)
	c.Assert(statements, qt.IsNil)
}

func TestParser_BareIndexOption_HappyPath(t *testing.T) {
	c := qt.New(t)
	statements, err := parser.NewParser("CREATE INDEX i ON t USING gin (a) WITH (fastupdate);", parser.WithDialect(platform.Postgres)).Parse()
	c.Assert(err, qt.IsNil)
	index, ok := statements.Statements[0].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(index.StorageParams, qt.DeepEquals, map[string]string{"fastupdate": "true"})
}

func TestParser_ToastOption_FailurePath(t *testing.T) {
	c := qt.New(t)
	_, err := parser.NewParser("CREATE TABLE t (a int) WITH (toast.autovacuum_enabled=false);", parser.WithDialect(platform.Postgres)).Parse()
	c.Assert(err, qt.ErrorMatches, `line 1, column \d+: .*toast\.autovacuum_enabled.*TOAST.*`)
}
