package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// keyIndex is the index behind the key or the UNIQUE name of the table a, as a read
// lists it beside the other indexes.
func keyIndex(current *catalog.Database, name, column string, primary bool) catalog.Index {
	return catalog.Index{
		Name: name, TableName: current.Tables[0].Name, Schema: current.Tables[0].Schema, Columns: []string{column}, IsPrimary: primary, IsUnique: true,
	}
}

// keyRenamePlan is the plan from held to declared and its rollback, over a read that
// lists the indexes of indexes beside the constraints of held.
func keyRenamePlan(c *qt.C, dialect, held, declared string, indexes func(*catalog.Database) []catalog.Index) (up, down string) {
	c.Helper()
	runtime := builtintest.Runtime()
	read := func(text string) *schemamodel.Database {
		schema, _, err := sqlschema.ReadWith(c.Context(), []byte(text), dialect, nil, sqlschema.Options{Owners: runtime.SQL()})
		c.Assert(err, qt.IsNil)
		return &schema
	}
	desired := read(declared)
	current, err := goschematodb.ToDBSchema(c.Context(), read(held), dialect, runtime)
	c.Assert(err, qt.IsNil)
	current.Indexes = append(current.Indexes, indexes(current)...)
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, dialect, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: dialect,
	})
	c.Assert(err, qt.IsNil)
	up, err = builtin.RenderSQL(dialect, plan.Forward.Nodes...)
	c.Assert(err, qt.IsNil)
	down, err = builtin.RenderSQL(dialect, plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	return up, down
}

// The server renames the index behind a primary key with the key, so an index can
// take the name the key gives up. A read lists that index beside the others, and the
// rollback gives the name back to the key once the index is gone.
func TestPlanBidirectionalSchemaDiff_AnIndexTakesTheNameARenamedKeyGivesUp(t *testing.T) {
	for _, dialect := range []string{"postgres", "yugabytedb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			up, down := keyRenamePlan(c, dialect, "CREATE TABLE a (id int, u int, CONSTRAINT q1 PRIMARY KEY (id));",
				"CREATE TABLE a (id int, u int, CONSTRAINT k1 PRIMARY KEY (id));\nCREATE INDEX q1 ON a (u);",
				func(current *catalog.Database) []catalog.Index {
					return []catalog.Index{keyIndex(current, "q1", "id", true)}
				})

			c.Assert(up, qt.Matches, `(?s)ALTER TABLE "a" RENAME CONSTRAINT "q1" TO "k1";\n+CREATE INDEX .*"q1" ON "a" .*`)
			c.Assert(down, qt.Matches, `(?s)DROP INDEX .*"q1";\n+ALTER TABLE "a" RENAME CONSTRAINT "k1" TO "q1";\s+`)
		})
	}
}

// A UNIQUE the plan drops takes its index along, and the key takes the name of both.
func TestPlanBidirectionalSchemaDiff_AKeyTakesTheNameOfADroppedUnique(t *testing.T) {
	for _, dialect := range []string{"postgres", "yugabytedb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			up, down := keyRenamePlan(c, dialect, "CREATE TABLE a (id int, u int, CONSTRAINT k1 PRIMARY KEY (id), CONSTRAINT q1 UNIQUE (u));",
				"CREATE TABLE a (id int, u int, CONSTRAINT q1 PRIMARY KEY (id));",
				func(current *catalog.Database) []catalog.Index {
					return []catalog.Index{keyIndex(current, "k1", "id", true), keyIndex(current, "q1", "u", false)}
				})

			c.Assert(up, qt.Matches, `(?s)ALTER TABLE "a" DROP CONSTRAINT .*"q1";\n+ALTER TABLE "a" RENAME CONSTRAINT "k1" TO "q1";\s+`)
			c.Assert(down, qt.Matches, `(?s)ALTER TABLE "a" RENAME CONSTRAINT "q1" TO "k1";\n+ALTER TABLE "a" ADD CONSTRAINT "q1" UNIQUE \("u"\);\s+`)
		})
	}
}
