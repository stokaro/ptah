package clickhouse_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// firstCodeLines are the first code line of each statement, without the
// semicolon that ends it. A statement that is a comment has none.
func firstCodeLines(statements []string) []string {
	var lines []string
	for _, statement := range statements {
		for line := range strings.Lines(statement) {
			if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "--") {
				lines = append(lines, strings.TrimSuffix(line, ";"))
				break
			}
		}
	}
	return lines
}

func serverObjectSchema(c *qt.C, text string) *schemamodel.Database {
	c.Helper()
	source, _, err := sqlschema.ReadWith(c.Context(), []byte(text), "clickhouse", nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	return &source
}

// serverObjectPlan compares a declared document with a held one and returns the
// first line of each planned statement, both ways.
func serverObjectPlan(c *qt.C, held, declared string) (up, down []string) {
	c.Helper()
	runtime := builtintest.Runtime()
	desired := serverObjectSchema(c, declared)
	current, err := goschematodb.ToDBSchema(c.Context(), serverObjectSchema(c, held), "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	up, err = planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, "clickhouse")
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: "clickhouse",
	})
	c.Assert(err, qt.IsNil)
	for _, node := range plan.Reverse.Nodes {
		sql, err := builtin.RenderSQL("clickhouse", node)
		c.Assert(err, qt.IsNil)
		down = append(down, sql)
	}
	return firstCodeLines(up), firstCodeLines(down)
}

// A collection stands ahead of the table that names it and a profile after the
// role it applies to and the profile it inherits, whatever order the document
// has, and a rollback drops them the other way round.
func TestPlan_ServerObjects(t *testing.T) {
	const (
		table      = "CREATE TABLE t (id UInt64) ENGINE = MySQL(db, table = 't');\n"
		collection = "CREATE NAMED COLLECTION db AS host = 'h', password = 'hunter2';\n"
		profiles   = "CREATE SETTINGS PROFILE analyst SETTINGS INHERIT limits TO reader;\nCREATE SETTINGS PROFILE limits SETTINGS max_threads = 1;\n"
		role       = "CREATE ROLE reader;\n"
	)
	tests := []struct {
		name, held, declared string
		up, down             []string
	}{
		{
			name:     "created together",
			declared: profiles + table + collection + role,
			up: []string{
				"CREATE NAMED COLLECTION db AS host = $PTAH_SECRET_COLLECTION_DB_HOST, password = $PTAH_SECRET_COLLECTION_DB_PASSWORD",
				"CREATE TABLE `t` (",
				"CREATE ROLE IF NOT EXISTS `reader`",
				"CREATE SETTINGS PROFILE limits SETTINGS max_threads = 1",
				"CREATE SETTINGS PROFILE analyst SETTINGS INHERIT limits TO reader",
			},
			down: []string{
				"DROP SETTINGS PROFILE analyst",
				"DROP SETTINGS PROFILE limits",
				"DROP TABLE IF EXISTS `t`",
				"DROP NAMED COLLECTION db",
			},
		},
		{
			name:     "changed",
			held:     role + "CREATE NAMED COLLECTION db AS host = 'h', port = 1;\nCREATE SETTINGS PROFILE limits SETTINGS max_threads = 1;\n",
			declared: role + "CREATE SETTINGS PROFILE limits SETTINGS max_threads = 2;\n" + table + "CREATE NAMED COLLECTION db AS host = 'h', user = 'u';\n",
			up: []string{
				"ALTER NAMED COLLECTION db SET user = $PTAH_SECRET_COLLECTION_DB_USER",
				"CREATE TABLE `t` (",
				"ALTER SETTINGS PROFILE limits SETTINGS max_threads = 2",
				"ALTER NAMED COLLECTION db DELETE port",
			},
			down: []string{
				"ALTER NAMED COLLECTION db SET port = $PTAH_SECRET_COLLECTION_DB_PORT",
				"ALTER SETTINGS PROFILE limits SETTINGS max_threads = 1",
				"DROP TABLE IF EXISTS `t`",
				"ALTER NAMED COLLECTION db DELETE user",
			},
		},
		{
			name: "left out of the declaration",
			held: collection + profiles + role, declared: role,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			up, down := serverObjectPlan(c, test.held, test.declared)
			c.Assert(up, qt.DeepEquals, test.up)
			c.Assert(down, qt.DeepEquals, test.down)
		})
	}
}

// A whole-schema render orders the same objects the same way.
func TestRender_ServerObjects(t *testing.T) {
	c := qt.New(t)
	schema := serverObjectSchema(c, "CREATE SETTINGS PROFILE analyst SETTINGS INHERIT limits TO reader;\nCREATE SETTINGS PROFILE limits;\n"+
		"CREATE TABLE t (id UInt64) ENGINE = MySQL(db, table = 't');\nCREATE NAMED COLLECTION db AS host = 'h';\nCREATE ROLE reader;\n")
	statements, err := builtin.GetOrderedCreateStatements(schema, "clickhouse")
	c.Assert(err, qt.IsNil)
	c.Assert(firstCodeLines(statements), qt.DeepEquals, []string{
		"CREATE NAMED COLLECTION db AS host = $PTAH_SECRET_COLLECTION_DB_HOST",
		"CREATE ROLE IF NOT EXISTS `reader`",
		"CREATE SETTINGS PROFILE limits",
		"CREATE SETTINGS PROFILE analyst SETTINGS INHERIT limits TO reader",
		"CREATE TABLE `t` (",
	})
}
