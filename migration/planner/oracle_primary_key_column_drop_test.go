package planner_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// TestOraclePrimaryKeyColumnDrop_NamedKeyLeavesFirst pins where Oracle drops a primary
// key the author named when the table drops a column the key lists: ahead of the column.
// Oracle Free 23.26 answers `DROP COLUMN created` with ORA-12991 while the key lists
// created beside id, and drops a key with its only column, so a `DROP CONSTRAINT` after
// that drop answers ORA-02443.
func TestOraclePrimaryKeyColumnDrop_NamedKeyLeavesFirst(t *testing.T) {
	tests := []struct {
		name          string
		held, desired string
		want          []string
	}{
		{
			name:    "a key over two columns narrowed to the one the table keeps",
			held:    `CREATE TABLE pc (id int NOT NULL, created date NOT NULL, CONSTRAINT pc_pk PRIMARY KEY (id, created));`,
			desired: `CREATE TABLE pc (id int NOT NULL, CONSTRAINT pc_pk PRIMARY KEY (id));`,
			want: []string{
				"ALTER TABLE pc DROP CONSTRAINT pc_pk",
				"ALTER TABLE pc DROP COLUMN created",
				"ALTER TABLE pc ADD CONSTRAINT pc_pk PRIMARY KEY (id)",
			},
		},
		{
			name:    "a key moved off the column the plan drops",
			held:    `CREATE TABLE pc (id int NOT NULL, code int NOT NULL, CONSTRAINT pc_pk PRIMARY KEY (id));`,
			desired: `CREATE TABLE pc (code int NOT NULL, CONSTRAINT pc_pk PRIMARY KEY (code));`,
			want: []string{
				"ALTER TABLE pc DROP CONSTRAINT pc_pk",
				"ALTER TABLE pc DROP COLUMN id",
				"ALTER TABLE pc ADD CONSTRAINT pc_pk PRIMARY KEY (code)",
			},
		},
		{
			name:    "a key dropped with its only column",
			held:    `CREATE TABLE pc (id int NOT NULL, code int, CONSTRAINT pc_pk PRIMARY KEY (id));`,
			desired: `CREATE TABLE pc (code int);`,
			want:    []string{"ALTER TABLE pc DROP CONSTRAINT pc_pk", "ALTER TABLE pc DROP COLUMN id"},
		},
		{
			name:    "a key over two columns dropped with one of them",
			held:    `CREATE TABLE pc (id int NOT NULL, created date NOT NULL, note int, CONSTRAINT pc_pk PRIMARY KEY (id, created));`,
			desired: `CREATE TABLE pc (id int NOT NULL, note int);`,
			want:    []string{"ALTER TABLE pc DROP CONSTRAINT pc_pk", "ALTER TABLE pc DROP COLUMN created"},
		},
		{
			name:    "control: a column outside the key",
			held:    `CREATE TABLE pc (id int NOT NULL, note int, CONSTRAINT pc_pk PRIMARY KEY (id));`,
			desired: `CREATE TABLE pc (id int NOT NULL, CONSTRAINT pc_pk PRIMARY KEY (id));`,
			want:    []string{"ALTER TABLE pc DROP COLUMN note"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(columnKeyPlan(c, platform.Oracle, test.held, test.desired), qt.DeepEquals, test.want)
		})
	}
}

// TestOraclePrimaryKeyColumnDrop_ServerNamedKeyLeavesFirst is the same order for a
// primary key Oracle named itself, which the read carries only on its columns' flags.
// The diff then removes no constraint, and the plan drops the key with
// `DROP PRIMARY KEY` ahead of the column.
func TestOraclePrimaryKeyColumnDrop_ServerNamedKeyLeavesFirst(t *testing.T) {
	tests := []struct {
		name          string
		held, desired string
		want          []string
	}{
		{
			name:    "a key over two columns narrowed to the one the table keeps",
			held:    `CREATE TABLE pc (id int NOT NULL, created date NOT NULL, PRIMARY KEY (id, created));`,
			desired: `CREATE TABLE pc (id int NOT NULL, PRIMARY KEY (id));`,
			want: []string{
				"ALTER TABLE pc DROP PRIMARY KEY",
				"ALTER TABLE pc DROP COLUMN created",
				"ALTER TABLE pc ADD CONSTRAINT pc_pkey PRIMARY KEY (id)",
			},
		},
		{
			name:    "a key moved off the column the plan drops",
			held:    `CREATE TABLE pc (id int NOT NULL, code int NOT NULL, PRIMARY KEY (id));`,
			desired: `CREATE TABLE pc (code int NOT NULL, PRIMARY KEY (code));`,
			want: []string{
				"ALTER TABLE pc DROP PRIMARY KEY",
				"ALTER TABLE pc DROP COLUMN id",
				"ALTER TABLE pc ADD CONSTRAINT pc_pkey PRIMARY KEY (code)",
			},
		},
		{
			name:    "a key dropped with its only column",
			held:    `CREATE TABLE pc (id int NOT NULL, code int, PRIMARY KEY (id));`,
			desired: `CREATE TABLE pc (code int);`,
			want:    []string{"ALTER TABLE pc DROP PRIMARY KEY", "ALTER TABLE pc DROP COLUMN id"},
		},
		{
			name:    "a key over two columns dropped with one of them",
			held:    `CREATE TABLE pc (id int NOT NULL, created date NOT NULL, note int, PRIMARY KEY (id, created));`,
			desired: `CREATE TABLE pc (id int NOT NULL, note int);`,
			want:    []string{"ALTER TABLE pc DROP PRIMARY KEY", "ALTER TABLE pc DROP COLUMN created"},
		},
		{
			name:    "control: a column outside the key",
			held:    `CREATE TABLE pc (id int NOT NULL, note int, PRIMARY KEY (id));`,
			desired: `CREATE TABLE pc (id int NOT NULL, PRIMARY KEY (id));`,
			want:    []string{"ALTER TABLE pc DROP COLUMN note"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(serverNamedKeyColumnPlan(c, test.held, test.desired), qt.DeepEquals, test.want)
		})
	}
}

// serverNamedKeyColumnPlan plans on Oracle the change from the SQL schema held to the
// SQL schema desired, with the held primary keys read as Oracle reads a key it named
// itself: on the columns' flags, with no constraint.
func serverNamedKeyColumnPlan(c *qt.C, held, desired string) []string {
	c.Helper()
	runtime := builtintest.Runtime()
	read := func(sql string) schemamodel.Database {
		schema, _, err := sqlschema.ReadWith(c.Context(), []byte(sql), platform.Postgres, nil, sqlschema.Options{Owners: runtime.SQL()})
		c.Assert(err, qt.IsNil, qt.Commentf("%s", sql))
		return schema
	}
	heldSchema, desiredSchema := read(held), read(desired)
	current, err := goschematodb.ToDBSchema(c.Context(), &heldSchema, platform.Oracle, runtime)
	c.Assert(err, qt.IsNil)
	current.Constraints = slices.DeleteFunc(current.Constraints, func(constraint catalog.Constraint) bool {
		return constraint.Type == "PRIMARY KEY"
	})
	diff, err := schemadiff.CompareWithDialect(c.Context(), &desiredSchema, current, platform.Oracle, runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), must.Must(builtin.New()), diff, platform.Oracle,
		planext.Options{Capabilities: capability.ForDialect(platform.Oracle), Statements: planext.StatementStyleExact, Shape: planext.StatementShapePlanned})
	c.Assert(err, qt.IsNil)
	return statements
}
