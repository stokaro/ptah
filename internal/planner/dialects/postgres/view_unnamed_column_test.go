package postgres_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// A column whose expression has no alias has the name the server gives it, so a
// view that adds or drops an alias renames the column. PostgreSQL 17 answers a
// CREATE OR REPLACE VIEW that does so with `cannot change name of view column
// "b" to "?column?"` (42P16), as CockroachDB 26.4 does, so the view is dropped
// and created. A view that keeps the name is replaced in place.
func TestViewColumnWithNoAliasDecidesTheReplacement(t *testing.T) {
	const replaced = "CREATE OR REPLACE VIEW"
	const recreated = "DROP VIEW, CREATE VIEW"
	tests := []struct {
		name             string
		current, desired string
		want             string
	}{
		{name: "an operation loses its alias", current: "SELECT id, a - b AS b FROM t", desired: "SELECT id, a - b FROM t", want: recreated},
		{name: "an operation gains an alias", current: "SELECT id, a - b AS \"?column?\" FROM t", desired: "SELECT id, a - b AS b FROM t", want: recreated},
		{name: "an aggregate gains an alias", current: "SELECT count(id) AS count FROM t", desired: "SELECT count(id) AS n FROM t", want: recreated},
		{name: "an aggregate loses another alias", current: "SELECT count(id) AS n FROM t", desired: "SELECT count(id) FROM t", want: recreated},
		{name: "an aggregate with no alias keeps its name", current: "SELECT count(id) AS count FROM t", desired: "SELECT count(id), max(a) AS top FROM t", want: replaced},
		{name: "an operation on aggregates gains an alias", current: "SELECT count(id)+sum(a) AS \"?column?\" FROM t", desired: "SELECT count(id)+sum(a) AS count FROM t", want: recreated},
		{name: "an operation on aggregates loses an alias", current: "SELECT count(id)+sum(a) AS count FROM t", desired: "SELECT count(id)+sum(a) FROM t", want: recreated},
		{name: "an operation with no alias keeps its name", current: "SELECT id, a - b AS \"?column?\" FROM t", desired: "SELECT id, a - b, a FROM t", want: replaced},
	}
	for _, dialect := range []string{"postgres", "cockroachdb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				fields := []schemamodel.Field{
					{StructName: "T", Name: "id", Type: "bigint", Nullable: true},
					{StructName: "T", Name: "a", Type: "bigint", Nullable: true},
					{StructName: "T", Name: "b", Type: "bigint", Nullable: true},
				}
				column := func(name string) catalog.Column {
					return catalog.Column{Name: name, DataType: "bigint", UDTName: "int8", IsNullable: "YES"}
				}
				desired := &schemamodel.Database{
					Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
					Fields: fields,
					Views:  []schemamodel.View{{Name: "v", Body: test.desired}},
				}
				current := &catalog.Database{
					Tables: []catalog.Table{{Name: "t", Type: "BASE TABLE", Columns: []catalog.Column{column("id"), column("a"), column("b")}}},
					Views:  []catalog.View{{Name: "v", Schema: "public", Body: test.current}},
				}
				runtime := must.Must(builtin.New())
				diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, dialect, runtime)
				c.Assert(err, qt.IsNil)
				c.Assert(diff.ViewsModified, qt.HasLen, 1)

				statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, dialect)

				c.Assert(err, qt.IsNil)
				var verbs []string
				for _, statement := range statements {
					verb, _, found := strings.Cut(statement, " VIEW")
					c.Assert(found, qt.IsTrue, qt.Commentf("%s", statement))
					verbs = append(verbs, verb+" VIEW")
				}
				c.Assert(strings.Join(verbs, ", "), qt.Equals, test.want)
			})
		}
	}
}
