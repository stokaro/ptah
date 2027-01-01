package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// unnamedConstraintPlan plans the SQL file after against a database that holds
// the file before.
func unnamedConstraintPlan(c *qt.C, dialect, before, after string) (up, down string, err error) {
	c.Helper()
	runtime := builtintest.Runtime()
	prior, _, err := sqlschema.Read([]byte(before), dialect)
	c.Assert(err, qt.IsNil)
	current, err := goschematodb.ToDBSchema(c.Context(), &prior, dialect, runtime)
	c.Assert(err, qt.IsNil)
	desired, _, err := sqlschema.Read([]byte(after), dialect)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &desired, current, catalog.ServerInfo{Dialect: dialect}, nil, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: &desired, CurrentSchema: current, Dialect: dialect,
	})
	if err != nil {
		return "", "", err
	}
	return must.Must(builtin.RenderSQL(dialect, plan.Forward.Nodes...)), must.Must(builtin.RenderSQL(dialect, plan.Reverse.Nodes...)), nil
}

const (
	unnamedConstraintTable = "CREATE TABLE t (id int NOT NULL PRIMARY KEY, a int, b int"
	unnamedConstraintOther = "CREATE TABLE o (id int NOT NULL PRIMARY KEY);\n"
)

// A new table takes its unnamed constraints with it, and the rollback drops
// the table, so neither direction needs a name. A checkpoint is such a plan:
// SQLite reports an unnamed UNIQUE of the history without a name.
func TestPlanBidirectionalSchemaDiff_NewTableWithUnnamedConstraints_HappyPath(t *testing.T) {
	for _, dialect := range []string{platform.SQLite, platform.Oracle, platform.CockroachDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			up, down, err := unnamedConstraintPlan(c, dialect, unnamedConstraintOther,
				unnamedConstraintOther+unnamedConstraintTable+", UNIQUE (a, b), UNIQUE (b, a));")

			c.Assert(err, qt.IsNil)
			c.Assert(up, qt.Matches, `(?s).*UNIQUE \("?a"?, "?b"?\).*UNIQUE \("?b"?, "?a"?\).*`)
			c.Assert(down, qt.Contains, "DROP TABLE")
		})
	}
}

// SQLite changes a constraint of a table that exists by a rebuild, so the
// rollback of an unnamed one creates the table again without it.
func TestPlanBidirectionalSchemaDiff_SQLiteUnnamedConstraintIsRolledBack_HappyPath(t *testing.T) {
	for _, constraint := range []string{"UNIQUE (a, b)", "UNIQUE (a)", "UNIQUE (a, b), UNIQUE (b, a)", "CHECK (a > b)"} {
		t.Run(constraint, func(t *testing.T) {
			c := qt.New(t)

			up, down, err := unnamedConstraintPlan(c, platform.SQLite, unnamedConstraintTable+");", unnamedConstraintTable+", "+constraint+");")

			c.Assert(err, qt.IsNil)
			c.Assert(up, qt.Contains, `INSERT INTO "new_t" ("id", "a", "b") SELECT "id", "a", "b" FROM "t";`)
			c.Assert(down, qt.Contains, `INSERT INTO "new_t" ("id", "a", "b") SELECT "id", "a", "b" FROM "t";`)
			c.Assert(down, qt.Not(qt.Contains), "UNIQUE")
			c.Assert(down, qt.Not(qt.Contains), "CHECK")
		})
	}
}

// Where ALTER TABLE names the constraint it drops, a rollback cannot find one
// nobody named, and a down file without the statement would leave it.
func TestPlanBidirectionalSchemaDiff_UnnamedConstraintOnATableThatExists_FailurePath(t *testing.T) {
	for _, dialect := range []string{platform.Oracle, platform.CockroachDB} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			_, _, err := unnamedConstraintPlan(c, dialect, unnamedConstraintTable+");", unnamedConstraintTable+", UNIQUE (a, b));")

			c.Assert(err, qt.ErrorMatches, `reverse table preparation: the migration adds a UNIQUE constraint without a name to table "?t"?, `+
				`and its rollback cannot name the constraint it drops: give the constraint a name`)
		})
	}
}
