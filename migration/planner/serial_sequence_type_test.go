package planner_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// serialColumn is t.id as a read of PostgreSQL finds it: a column of columnType whose default
// draws from t_id_seq, which it owns. sequenceType is the sequence's type where it is not the
// column's.
func serialColumn(columnType, udt, sequenceType string) catalog.Column {
	return catalog.Column{
		Name: "id", DataType: columnType, UDTName: udt, ColumnType: columnType, IsNullable: "NO",
		IsAutoIncrement: true, OwnedSequence: "t_id_seq", OwnedSequenceType: sequenceType,
		ColumnDefault: new("nextval('t_id_seq'::regclass)"),
	}
}

// excluded is column under a selection that takes its sequence out of the run.
func excluded(column catalog.Column) catalog.Column {
	column.OwnedSequenceExcluded = true
	return column
}

// serialDiff compares t.id declared as field with the column held of the table t in schema.
func serialDiff(c *qt.C, dialect, schema string, field schemamodel.Field, held catalog.Column) *difftypes.SchemaDiff {
	c.Helper()
	field.StructName, field.Name = "T", "id"
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(),
		&schemamodel.Database{Tables: []schemamodel.Table{{StructName: "T", Name: "t", Schema: schema}}, Fields: []schemamodel.Field{field}},
		&catalog.Database{Tables: []catalog.Table{{Name: "t", Schema: schema, Type: "BASE TABLE", Columns: []catalog.Column{held}}}},
		catalog.ServerInfo{Dialect: dialect, Schema: "public"}, nil, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	return diff
}

// serialPlan is the statements that apply diff on dialect.
func serialPlan(c *qt.C, dialect string, diff *difftypes.SchemaDiff) []string {
	c.Helper()
	statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), must.Must(builtin.New()), diff, dialect,
		planext.Options{Capabilities: capability.ForDialect(dialect), Statements: planext.StatementStyleExact})
	c.Assert(err, qt.IsNil)
	return statements
}

// TestSerialSequenceType_HappyPath changes the type of the sequence a serial column owns with
// the column. A wider type goes to the column first and a narrower one to the sequence first,
// so the sequence never gives a value the column cannot hold.
func TestSerialSequenceType_HappyPath(t *testing.T) {
	const quoted = `Odd "Seq"`
	renamed := serialColumn("integer", "int4", "")
	renamed.OwnedSequence, renamed.ColumnDefault = quoted, new(`nextval('"Odd ""Seq"""'::regclass)`)
	identity := serialColumn("integer", "int4", "")
	identity.IdentityGeneration, identity.ColumnDefault = "BY DEFAULT", nil
	tests := []struct {
		name     string
		schema   string
		declared schemamodel.Field
		held     catalog.Column
		want     []string
	}{
		{
			name:     "SERIAL to BIGSERIAL",
			declared: schemamodel.Field{Type: "BIGSERIAL"}, held: serialColumn("integer", "int4", ""),
			want: []string{`ALTER TABLE "t" ALTER COLUMN "id" TYPE bigint`, `ALTER SEQUENCE "t_id_seq" AS bigint`},
		},
		{
			name:     "BIGSERIAL to SERIAL",
			declared: schemamodel.Field{Type: "SERIAL"}, held: serialColumn("bigint", "int8", ""),
			want: []string{`ALTER SEQUENCE "t_id_seq" AS integer`, `ALTER TABLE "t" ALTER COLUMN "id" TYPE integer`},
		},
		{
			name:     "SMALLSERIAL to SERIAL",
			declared: schemamodel.Field{Type: "SERIAL"}, held: serialColumn("smallint", "int2", ""),
			want: []string{`ALTER TABLE "t" ALTER COLUMN "id" TYPE integer`, `ALTER SEQUENCE "t_id_seq" AS integer`},
		},
		{
			name:     "a numbered alias",
			declared: schemamodel.Field{Type: "serial2"}, held: serialColumn("integer", "int4", ""),
			want: []string{`ALTER SEQUENCE "t_id_seq" AS smallint`, `ALTER TABLE "t" ALTER COLUMN "id" TYPE smallint`},
		},
		{
			name:     "a sequence left behind by its column",
			declared: schemamodel.Field{Type: "BIGSERIAL"}, held: serialColumn("bigint", "int8", "integer"),
			want: []string{`ALTER SEQUENCE "t_id_seq" AS bigint`},
		},
		{
			name:     "a column left behind by its sequence",
			declared: schemamodel.Field{Type: "BIGSERIAL"}, held: serialColumn("integer", "int4", "bigint"),
			want: []string{`ALTER TABLE "t" ALTER COLUMN "id" TYPE bigint`},
		},
		{
			name:     "a schema read from a database whose own sequence was left behind",
			declared: schemamodel.Field{Type: "BIGSERIAL", OwnedSequenceType: "integer"}, held: serialColumn("integer", "int4", ""),
			want: []string{`ALTER TABLE "t" ALTER COLUMN "id" TYPE bigint`, `ALTER SEQUENCE "t_id_seq" AS bigint`},
		},
		{
			name:     "sequences left behind with different types",
			declared: schemamodel.Field{Type: "BIGSERIAL", OwnedSequenceType: "integer"}, held: serialColumn("bigint", "int8", "smallint"),
			want: []string{`ALTER SEQUENCE "t_id_seq" AS bigint`},
		},
		{
			name:     "a sequence an exclude selector names",
			declared: schemamodel.Field{Type: "BIGSERIAL"}, held: excluded(serialColumn("integer", "int4", "")),
			want: []string{`ALTER TABLE "t" ALTER COLUMN "id" TYPE bigint`},
		},
		{
			name: "a table of another schema", schema: "app",
			declared: schemamodel.Field{Type: "BIGSERIAL"}, held: serialColumn("integer", "int4", ""),
			want: []string{`ALTER TABLE "app"."t" ALTER COLUMN "id" TYPE bigint`, `ALTER SEQUENCE "app"."t_id_seq" AS bigint`},
		},
		{
			name:     "a renamed sequence",
			declared: schemamodel.Field{Type: "BIGSERIAL"}, held: renamed,
			want: []string{`ALTER TABLE "t" ALTER COLUMN "id" TYPE bigint`, `ALTER SEQUENCE "Odd ""Seq""" AS bigint`},
		},
		{
			name:     "a serial declaration over a live identity, whose sequence the server changes",
			declared: schemamodel.Field{Type: "BIGSERIAL"}, held: identity,
			want: []string{`ALTER TABLE "t" ALTER COLUMN "id" TYPE bigint`},
		},
		{
			name:     "an identity that compares equal to the serial column",
			declared: schemamodel.Field{Type: "BIGINT", IdentityGeneration: "BY DEFAULT"}, held: serialColumn("bigint", "int8", "integer"),
			want: []string{`ALTER SEQUENCE "t_id_seq" AS bigint`},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := serialDiff(c, platform.Postgres, test.schema, test.declared, test.held)

			c.Assert(serialPlan(c, platform.Postgres, diff), qt.DeepEquals, test.want)
		})
	}
}

// TestSerialSequenceType_NothingToChange leaves the sequence alone where it has the declared
// type, where the server keeps it at the column's type, where the declaration does not draw
// from it, and on an engine whose sequences have no type to change.
func TestSerialSequenceType_NothingToChange(t *testing.T) {
	identity := serialColumn("bigint", "int8", "integer")
	identity.IdentityGeneration, identity.ColumnDefault = "BY DEFAULT", nil
	unowned := serialColumn("bigint", "int8", "")
	unowned.OwnedSequence, unowned.IsAutoIncrement = "", false
	tests := []struct {
		name     string
		dialect  string
		declared schemamodel.Field
		held     catalog.Column
	}{
		{name: "one type for both", dialect: platform.Postgres, declared: schemamodel.Field{Type: "BIGSERIAL"}, held: serialColumn("bigint", "int8", "")},
		{
			name: "a schema read with the same difference", dialect: platform.Postgres,
			declared: schemamodel.Field{Type: "BIGSERIAL", OwnedSequenceType: "integer"}, held: serialColumn("bigint", "int8", "integer"),
		},
		{
			name: "a schema read whose sequence was left behind, over a database where it was not", dialect: platform.Postgres,
			declared: schemamodel.Field{Type: "BIGSERIAL", OwnedSequenceType: "integer"}, held: serialColumn("bigint", "int8", ""),
		},
		{
			name: "a sequence wider than its column, as CREATE SEQUENCE makes it", dialect: platform.Postgres,
			declared: schemamodel.Field{Type: "SERIAL"}, held: serialColumn("integer", "int4", "bigint"),
		},
		{
			name: "a sequence left behind that an exclude selector names", dialect: platform.Postgres,
			declared: schemamodel.Field{Type: "BIGSERIAL"}, held: excluded(serialColumn("bigint", "int8", "integer")),
		},
		{
			name: "a live identity", dialect: platform.Postgres,
			declared: schemamodel.Field{Type: "BIGINT", IdentityGeneration: "BY DEFAULT"}, held: identity,
		},
		{
			name: "a default that names the sequence", dialect: platform.Postgres,
			declared: schemamodel.Field{Type: "BIGINT", DefaultExpr: "nextval('t_id_seq'::regclass)"}, held: serialColumn("bigint", "int8", "integer"),
		},
		{
			name: "a sequence of its own", dialect: platform.Postgres,
			declared: schemamodel.Field{Type: "BIGINT", DefaultExpr: "nextval('t_id_seq'::regclass)"}, held: unowned,
		},
		{name: "YugabyteDB", dialect: platform.YugabyteDB, declared: schemamodel.Field{Type: "BIGSERIAL"}, held: serialColumn("bigint", "int8", "integer")},
		{name: "CockroachDB", dialect: platform.CockroachDB, declared: schemamodel.Field{Type: "BIGSERIAL"}, held: serialColumn("bigint", "int8", "integer")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.declared.Nullable = false

			diff := serialDiff(c, test.dialect, "", test.declared, test.held)

			c.Assert(diff.SequencesRemoved, qt.HasLen, 0)
			c.Assert(serialPlan(c, test.dialect, diff), qt.HasLen, 0)
		})
	}
}

// TestSerialSequenceType_BesideOtherColumns changes a serial column between two others. The
// changes of the table stay together, since a plan that joins them into one ALTER TABLE has the
// server rewrite the table once, and a rewrite of a large table takes long.
func TestSerialSequenceType_BesideOtherColumns(t *testing.T) {
	widerColumn := func(name string) difftypes.ColumnDiff {
		return difftypes.ColumnDiff{
			ColumnName: name, Changes: map[string]string{"type": "integer -> bigint"},
			Desired: schemamodel.Field{Name: name, Type: "bigint", Nullable: true},
		}
	}
	const a = `ALTER TABLE "t" ALTER COLUMN "a" TYPE bigint`
	const z = `ALTER TABLE "t" ALTER COLUMN "z" TYPE bigint`
	tests := []struct {
		name     string
		declared string
		held     catalog.Column
		want     []string
	}{
		{
			name: "wider", declared: "BIGSERIAL", held: serialColumn("integer", "int4", ""),
			want: []string{a, `ALTER TABLE "t" ALTER COLUMN "id" TYPE bigint`, z, `ALTER SEQUENCE "t_id_seq" AS bigint`},
		},
		{
			name: "narrower", declared: "SERIAL", held: serialColumn("bigint", "int8", ""),
			want: []string{`ALTER SEQUENCE "t_id_seq" AS integer`, a, `ALTER TABLE "t" ALTER COLUMN "id" TYPE integer`, z},
		},
		{
			name: "only the sequence", declared: "BIGSERIAL", held: serialColumn("bigint", "int8", "integer"),
			want: []string{a, z, `ALTER SEQUENCE "t_id_seq" AS bigint`},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := serialDiff(c, platform.Postgres, "", schemamodel.Field{Type: test.declared}, test.held)
			table := &diff.TablesModified[0]
			table.ColumnsModified = slices.Concat([]difftypes.ColumnDiff{widerColumn("a")}, table.ColumnsModified, []difftypes.ColumnDiff{widerColumn("z")})

			c.Assert(serialPlan(c, platform.Postgres, diff), qt.DeepEquals, test.want)
		})
	}
}

// TestSerialSequenceType_AnArrivingSequenceIsNoChange makes a plain integer column BIGSERIAL.
// The plan creates the sequence with its type, so the column records no change of one.
func TestSerialSequenceType_AnArrivingSequenceIsNoChange(t *testing.T) {
	c := qt.New(t)
	plain := serialColumn("integer", "int4", "")
	plain.OwnedSequence, plain.IsAutoIncrement, plain.ColumnDefault = "", false, nil

	diff := serialDiff(c, platform.Postgres, "", schemamodel.Field{Type: "BIGSERIAL"}, plain)

	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes["sequence_type"], qt.Equals, "")
	c.Assert(diff.SequencesAdded, qt.HasLen, 1)
	c.Assert(diff.SequencesAdded[0].AsType, qt.Equals, "bigint")
}

// TestSerialSequenceType_ALeavingSequenceKeepsItsType removes the sequence of a serial column
// declared as a plain type. The removal carries the sequence's own type, which a rollback
// creates it with, and none on an engine that compares no such type.
func TestSerialSequenceType_ALeavingSequenceKeepsItsType(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		held    catalog.Column
		want    string
	}{
		{name: "the column's type", dialect: platform.Postgres, held: serialColumn("integer", "int4", ""), want: "integer"},
		{name: "a type of its own", dialect: platform.Postgres, held: serialColumn("bigint", "int8", "integer"), want: "integer"},
		{name: "YugabyteDB", dialect: platform.YugabyteDB, held: serialColumn("integer", "int4", ""), want: ""},
		{name: "CockroachDB", dialect: platform.CockroachDB, held: serialColumn("integer", "int4", ""), want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := serialDiff(c, test.dialect, "", schemamodel.Field{Type: test.held.DataType}, test.held)

			c.Assert(diff.SequencesRemoved, qt.HasLen, 1)
			c.Assert(diff.SequencesRemoved[0].AsType, qt.Equals, test.want)
		})
	}
}

// TestSerialSequenceType_AnExcludedSequenceStays declares a serial column as a plain integer. The
// plan drops the sequence with the default, unless a selector takes the sequence out of the run.
func TestSerialSequenceType_AnExcludedSequenceStays(t *testing.T) {
	const dropDefault = `ALTER TABLE "public"."t" ALTER COLUMN "id" DROP DEFAULT`
	tests := []struct {
		name string
		held catalog.Column
		want []string
	}{
		{
			name: "in the run", held: serialColumn("integer", "int4", ""),
			want: []string{dropDefault, `DROP SEQUENCE "public"."t_id_seq"`},
		},
		{name: "excluded", held: excluded(serialColumn("integer", "int4", "")), want: []string{dropDefault}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := serialDiff(c, platform.Postgres, "public", schemamodel.Field{Type: "integer"}, test.held)

			c.Assert(serialPlan(c, platform.Postgres, diff), qt.DeepEquals, test.want)
		})
	}
}

// TestSerialSequenceType_AnAnnotatedPlanDescribesEachStatement plans the sequence alone in the
// style that says what each statement does. The column has no statement, so nothing describes one.
func TestSerialSequenceType_AnAnnotatedPlanDescribesEachStatement(t *testing.T) {
	c := qt.New(t)
	diff := serialDiff(c, platform.Postgres, "public", schemamodel.Field{Type: "BIGSERIAL"}, serialColumn("bigint", "int8", "integer"))

	statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), must.Must(builtin.New()), diff, platform.Postgres,
		planext.Options{Capabilities: capability.ForDialect(platform.Postgres), Statements: planext.StatementStyleAnnotated})

	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{"-- Add/modify columns for table: public.t\n" +
		"-- Modify column public.t.id: sequence_type: integer -> bigint\n" +
		`ALTER SEQUENCE "public"."t_id_seq" AS bigint`})
}
