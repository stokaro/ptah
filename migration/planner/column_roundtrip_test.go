package planner_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/planrefusal"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func columnTransition(c *qt.C, dialect, held, desired string) *difftypes.SchemaDiff {
	c.Helper()
	runtime := builtintest.Runtime()
	read := func(body string) schemamodel.Database {
		c.Helper()
		db, _, err := sqlschema.ReadWith(c.Context(), []byte("CREATE TABLE t ("+body+");"), dialect, nil,
			sqlschema.Options{Owners: runtime.SQL()})
		c.Assert(err, qt.IsNil)
		return db
	}
	from, to := read(held), read(desired)
	current, err := goschematodb.ToDBSchema(c.Context(), &from, dialect, runtime)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDialect(c.Context(), &to, current, dialect, runtime)
	c.Assert(err, qt.IsNil)
	return diff
}

func TestGenerateSchemaDiffSQL_GeneratedColumnTransitions(t *testing.T) {
	const (
		plain          = "id int, g int"
		stored         = "id int, g int GENERATED ALWAYS AS (id * 2) STORED"
		virtual        = "id int, g int GENERATED ALWAYS AS (id * 2) VIRTUAL"
		plainWithEdits = "id int, g bigint DEFAULT 5 NOT NULL"
	)
	tests := []struct {
		name, dialect, held, desired, sql string
	}{
		{name: "mysql removes stored generation", dialect: platform.MySQL, held: stored, desired: plain, sql: "MODIFY COLUMN `g` int"},
		{name: "mysql removes stored generation and changes other properties", dialect: platform.MySQL, held: stored, desired: plainWithEdits,
			sql: "MODIFY COLUMN `g` bigint NOT NULL DEFAULT 5"},
		{name: "mysql makes a plain column stored", dialect: platform.MySQL, held: plain, desired: stored, sql: "GENERATED ALWAYS AS"},
		{name: "postgres removes stored generation", dialect: platform.Postgres, held: stored, desired: plain,
			sql: `ALTER COLUMN "g" DROP EXPRESSION`},
		{name: "postgres removes stored generation and alters the type", dialect: platform.Postgres, held: stored, desired: plainWithEdits,
			sql: `ALTER COLUMN "g" TYPE bigint`},
		{name: "sqlite rebuild preserves the generated values", dialect: platform.SQLite, held: stored, desired: plain,
			sql: `SELECT "id", "g" FROM`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := columnTransition(c, test.dialect, test.held, test.desired)
			c.Assert(diff.HasChanges(), qt.IsTrue)
			sql, err := planner.GenerateSchemaDiffSQL(c.Context(), builtintest.Runtime(), diff, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, test.sql)
		})
	}
}

func TestGenerateSchemaDiffSQL_RefusesUnsupportedMySQLGeneratedTransitions(t *testing.T) {
	const (
		plain   = "id int, g int"
		stored  = "id int, g int GENERATED ALWAYS AS (id * 2) STORED"
		virtual = "id int, g int GENERATED ALWAYS AS (id * 2) VIRTUAL"
	)
	tests := []struct{ name, held, desired string }{
		{"removing generation from a virtual column", virtual, plain},
		{"stored to virtual", stored, virtual},
		{"virtual to stored", virtual, stored},
		{"plain to virtual", plain, virtual},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := columnTransition(c, platform.MySQL, test.held, test.desired)
			c.Assert(diff.HasChanges(), qt.IsTrue)
			sql, err := planner.GenerateSchemaDiffSQL(c.Context(), builtintest.Runtime(), diff, platform.MySQL)

			var refusal *planrefusal.GeneratedKindError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(refusal.Columns, qt.HasLen, 1)
			c.Assert(refusal.Columns[0].Column, qt.Equals, "g")
			c.Assert(sql, qt.Equals, "")
		})
	}
}

func TestCompareWithDialect_SQLServerSequenceTypeAliases(t *testing.T) {
	tests := []struct{ held, declared string }{
		{"int", "integer"},
		{"smallint", "int2"},
		{"bigint", "int8"},
	}
	for _, test := range tests {
		t.Run(test.held, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			desired := &schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "tickets", AsType: test.declared}}}
			current := &catalog.Database{Sequences: []catalog.Sequence{{Name: "tickets", DataType: test.held}}}

			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, platform.SQLServer, runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(diff.SequencesModified, qt.HasLen, 0)
		})
	}
}

func TestGenerateSchemaDiffSQL_SQLServerSequenceTypeChangeIsRefused(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	desired := &schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "tickets", AsType: "bigint"}}}
	current := &catalog.Database{Sequences: []catalog.Sequence{{Name: "tickets", DataType: "int"}}}
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, platform.SQLServer, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.SequencesModified, qt.HasLen, 1)
	c.Assert(diff.SequencesModified[0].Changes["as"], qt.Equals, "int -> bigint")

	sql, err := planner.GenerateSchemaDiffSQL(c.Context(), runtime, diff, platform.SQLServer)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Contains, "tickets")
	c.Assert(sql, qt.Equals, "")
}
