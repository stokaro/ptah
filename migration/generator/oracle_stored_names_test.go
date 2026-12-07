package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// storedNamesPlan plans declared, an Oracle SQL file, against a database that
// holds a table with one NUMBER column id under each name in stored, as the
// catalog reports the names.
func storedNamesPlan(c *qt.C, declared string, stored []string) string {
	c.Helper()
	runtime := must.Must(builtin.New())
	current := &catalog.Database{StoredNames: true, Tables: make([]catalog.Table, 0, len(stored))}
	for _, name := range stored {
		current.Tables = append(current.Tables, catalog.Table{Name: name, Columns: []catalog.Column{
			{Name: "ID", DataType: "NUMBER", IsNullable: "YES", OrdinalPosition: 1},
		}})
	}
	desired, _, err := sqlschema.Read([]byte(declared), "oracle")
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &desired, current,
		catalog.ServerInfo{Dialect: "oracle"}, nil, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: &desired, CurrentSchema: current, Dialect: "oracle",
	})
	c.Assert(err, qt.IsNil)
	forward, err := builtin.RenderSQL("oracle", plan.Forward.Nodes...)
	c.Assert(err, qt.IsNil)
	return forward
}

// Oracle stores a name it does not fold exactly as written and compares it
// exactly, so two such names that differ only in case are two tables.
// Measured on Oracle Free 23.26.4, `"a b"` and `"A B"`, `"Comment"` and
// `"COMMENT"`, and `"_a"` and `"_A"` are two tables each: a space, a keyword
// and a leading underscore are never written bare, so neither name of a pair
// is folded (stokaro/ptah#7125). Declared together, the plan creates both, and
// against a database holding both, with t and "t" beside them, it plans
// nothing.
func TestPlanBidirectionalSchemaDiff_OracleKeepsNamesThatDifferOnlyInCaseApart(t *testing.T) {
	declared := `CREATE TABLE "a b" (id NUMBER);
CREATE TABLE "A B" (id NUMBER);
CREATE TABLE "Comment" (id NUMBER);
CREATE TABLE "COMMENT" (id NUMBER);
CREATE TABLE "_a" (id NUMBER);
CREATE TABLE "_A" (id NUMBER);
CREATE TABLE t (id NUMBER);
CREATE TABLE "t" (id NUMBER);
`
	tests := []struct {
		name   string
		stored []string
		want   string
	}{
		{
			name:   "an empty database",
			stored: nil,
			want: `CREATE TABLE "t" (
  id NUMBER
);
CREATE TABLE "A B" (
  id NUMBER
);
CREATE TABLE "COMMENT" (
  id NUMBER
);
CREATE TABLE "Comment" (
  id NUMBER
);
CREATE TABLE "_A" (
  id NUMBER
);
CREATE TABLE "_a" (
  id NUMBER
);
CREATE TABLE "a b" (
  id NUMBER
);
CREATE TABLE t (
  id NUMBER
);
`,
		},
		{
			name:   "a database holding every table",
			stored: []string{"a b", "A B", "Comment", "COMMENT", "_a", "_A", "T", "t"},
			want:   "",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(storedNamesPlan(c, declared, test.stored), qt.Equals, test.want)
		})
	}
}
