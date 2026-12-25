package sqlschema_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// serialColumnShape describes the first column of the table t of database, and
// the sequences the schema declares.
func serialColumnShape(c *qt.C, database schemamodel.Database) []string {
	c.Helper()
	table := slices.IndexFunc(database.Tables, func(table schemamodel.Table) bool {
		return strings.EqualFold(table.Name, "t")
	})
	c.Assert(table >= 0, qt.IsTrue)
	column := slices.IndexFunc(database.Fields, func(field schemamodel.Field) bool {
		return field.StructName == database.Tables[table].StructName
	})
	c.Assert(column >= 0, qt.IsTrue)
	field := database.Fields[column]
	nullability := "NOT NULL"
	if field.Nullable {
		nullability = "NULL"
	}
	shape := []string{fmt.Sprintf("%s %s %s default=%q expr=%q",
		field.Name, field.Type, nullability, field.Default, field.DefaultExpr)}
	for _, sequence := range database.Sequences {
		shape = append(shape, fmt.Sprintf("sequence %s %s OWNED BY %s",
			schemamodel.QualifyTableName(sequence.Schema, sequence.Name), sequence.AsType, sequence.OwnedBy))
	}
	return shape
}

// ALTER COLUMN changes what a serial type builds: PostgreSQL 16.16 keeps the
// default and the integer sequence when the column changes its type, and keeps
// the sequence when the default goes. Read as the type alone, the column lost
// its default, and a plan against the database the same statements built
// dropped the default and the sequence (stokaro/ptah#7687).
func TestRead_AlterColumnOfASerialColumn_HappyPath(t *testing.T) {
	const table = "CREATE TABLE t (id serial, a int);\n"
	const drawn = `expr="nextval('t_id_seq'::regclass)"`
	for _, test := range []struct {
		name, dialect, sql string
		want               []string
	}{
		{
			name:    "a wider type keeps the default and the integer sequence",
			dialect: platform.Postgres,
			sql:     table + "ALTER TABLE t ALTER COLUMN id TYPE bigint;",
			want:    []string{`id bigint NOT NULL default="" ` + drawn, "sequence t_id_seq integer OWNED BY t.id"},
		},
		{
			name:    "a USING clause changes the same",
			dialect: platform.Postgres,
			sql:     table + "ALTER TABLE t ALTER COLUMN id TYPE bigint USING id::bigint;",
			want:    []string{`id bigint NOT NULL default="" ` + drawn, "sequence t_id_seq integer OWNED BY t.id"},
		},
		{
			name:    "a dropped default leaves the sequence with the column",
			dialect: platform.Postgres,
			sql:     table + "ALTER TABLE t ALTER COLUMN id DROP DEFAULT;",
			want:    []string{`id integer NOT NULL default="" expr=""`, "sequence t_id_seq integer OWNED BY t.id"},
		},
		{
			name:    "a dropped NOT NULL keeps the default",
			dialect: platform.Postgres,
			sql:     table + "ALTER TABLE t ALTER COLUMN id DROP NOT NULL;",
			want:    []string{`id integer NULL default="" ` + drawn, "sequence t_id_seq integer OWNED BY t.id"},
		},
		{
			name:    "a constant default replaces the sequence's",
			dialect: platform.Postgres,
			sql:     table + "ALTER TABLE t ALTER COLUMN id SET DEFAULT 5;",
			want:    []string{`id integer NOT NULL default="5" expr=""`, "sequence t_id_seq integer OWNED BY t.id"},
		},
		{
			name:    "its own default set again is the serial column",
			dialect: platform.Postgres,
			sql:     table + "ALTER TABLE t ALTER COLUMN id SET DEFAULT nextval('t_id_seq');",
			want:    []string{`id serial NOT NULL default="" expr=""`},
		},
		{
			name:    "a type changed and changed back is the serial column",
			dialect: platform.Postgres,
			sql:     table + "ALTER TABLE t ALTER COLUMN id TYPE int8;\nALTER TABLE t ALTER COLUMN id TYPE int4;",
			want:    []string{`id serial NOT NULL default="" expr=""`},
		},
		{
			name:    "a smallserial column made integer keeps its smallint sequence",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t (id serial2);\nALTER TABLE t ALTER COLUMN id TYPE integer;",
			want:    []string{`id integer NOT NULL default="" ` + drawn, "sequence t_id_seq smallint OWNED BY t.id"},
		},
		{
			name:    "a column ADD COLUMN adds",
			dialect: platform.Postgres,
			sql: "CREATE TABLE t ();\nALTER TABLE t ADD COLUMN id serial8;\n" +
				"ALTER TABLE t ALTER COLUMN id TYPE numeric;",
			want: []string{`id numeric NOT NULL default="" ` + drawn, "sequence t_id_seq bigint OWNED BY t.id"},
		},
		{
			name:    "a renamed column keeps the sequence it was built with",
			dialect: platform.Postgres,
			sql:     table + "ALTER TABLE t RENAME COLUMN id TO k;\nALTER TABLE t ALTER COLUMN k TYPE bigint;",
			want:    []string{`k bigint NOT NULL default="" ` + drawn, "sequence t_id_seq integer OWNED BY t.k"},
		},
		{
			name:    "a column renamed after its type changed",
			dialect: platform.Postgres,
			sql:     table + "ALTER TABLE t ALTER COLUMN id TYPE bigint;\nALTER TABLE t RENAME COLUMN id TO k;",
			want:    []string{`k bigint NOT NULL default="" ` + drawn, "sequence t_id_seq integer OWNED BY t.k"},
		},
		{
			// The server numbers the new column's sequence, since the renamed
			// column still holds the plain name.
			name:    "a column added under a renamed column's old name",
			dialect: platform.Postgres,
			sql: "CREATE TABLE t (id serial);\nALTER TABLE t RENAME COLUMN id TO k;\nALTER TABLE t ADD COLUMN id serial;\n" +
				"ALTER TABLE t ALTER COLUMN id TYPE bigint;\nALTER TABLE t ALTER COLUMN k TYPE bigint;",
			want: []string{
				`k bigint NOT NULL default="" ` + drawn,
				"sequence t_id_seq1 integer OWNED BY t.id",
				"sequence t_id_seq integer OWNED BY t.k",
			},
		},
		{
			name:    "a column added under a name two renames left",
			dialect: platform.Postgres,
			sql: "CREATE TABLE t (id serial);\nALTER TABLE t RENAME COLUMN id TO k;\nALTER TABLE t RENAME COLUMN k TO m;\n" +
				"ALTER TABLE t ADD COLUMN k serial;\nALTER TABLE t ALTER COLUMN k TYPE bigint;\nALTER TABLE t ALTER COLUMN m TYPE bigint;",
			want: []string{
				`m bigint NOT NULL default="" ` + drawn,
				"sequence t_k_seq integer OWNED BY t.k",
				"sequence t_id_seq integer OWNED BY t.m",
			},
		},
		{
			name:    "a column added again after a rename takes its own sequence",
			dialect: platform.Postgres,
			sql: "CREATE TABLE t (id serial);\nALTER TABLE t RENAME COLUMN id TO k;\nALTER TABLE t DROP COLUMN k;\n" +
				"ALTER TABLE t ADD COLUMN k serial;\nALTER TABLE t ALTER COLUMN k TYPE bigint;",
			want: []string{
				`k bigint NOT NULL default="" expr="nextval('t_k_seq'::regclass)"`,
				"sequence t_k_seq integer OWNED BY t.k",
			},
		},
		{
			name:    "a table created again after a rename takes its own sequence",
			dialect: platform.Postgres,
			sql: "CREATE TABLE t (id serial);\nALTER TABLE t RENAME COLUMN id TO k;\nDROP TABLE t;\n" +
				"CREATE TABLE t (k serial);\nALTER TABLE t ALTER COLUMN k TYPE bigint;",
			want: []string{
				`k bigint NOT NULL default="" expr="nextval('t_k_seq'::regclass)"`,
				"sequence t_k_seq integer OWNED BY t.k",
			},
		},
		{
			name:    "a dropped column takes the sequence with it",
			dialect: platform.Postgres,
			sql: table + "ALTER TABLE t ALTER COLUMN id TYPE bigint;\n" +
				"ALTER TABLE t DROP COLUMN id;",
			want: []string{`a int NULL default="" expr=""`},
		},
		{
			name:    "the numbered name of a sequence whose plain name a table holds",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t_id_seq (x int);\n" + table + "ALTER TABLE t ALTER COLUMN id TYPE bigint;",
			want: []string{
				`id bigint NOT NULL default="" expr="nextval('t_id_seq1'::regclass)"`,
				"sequence t_id_seq1 integer OWNED BY t.id",
			},
		},
		{
			name:    "a quoted name in another schema",
			dialect: platform.Postgres,
			sql: "CREATE SCHEMA app;\nCREATE TABLE app.\"T\" (\"Id\" serial);\n" +
				"ALTER TABLE app.\"T\" ALTER COLUMN \"Id\" TYPE bigint;",
			want: []string{
				`Id bigint NOT NULL default="" expr="nextval('app.\"T_Id_seq\"'::regclass)"`,
				"sequence app.T_Id_seq integer OWNED BY T.Id",
			},
		},
		{
			name:    "YugabyteDB owns the sequence as PostgreSQL does",
			dialect: platform.YugabyteDB,
			sql:     table + "ALTER TABLE t ALTER COLUMN id TYPE bigint;",
			want:    []string{`id bigint NOT NULL default="" ` + drawn, "sequence t_id_seq integer OWNED BY t.id"},
		},
		{
			name:    "CockroachDB keeps unique_rowid under a new type",
			dialect: platform.CockroachDB,
			sql:     table + "ALTER TABLE t ALTER COLUMN id TYPE int4;",
			want:    []string{`id int4 NOT NULL default="" expr="unique_rowid()"`},
		},
		{
			name:    "a dropped default on CockroachDB",
			dialect: platform.CockroachDB,
			sql:     table + "ALTER TABLE t ALTER COLUMN id DROP DEFAULT;",
			want:    []string{`id int8 NOT NULL default="" expr=""`},
		},
		{
			name:    "a dropped NOT NULL on CockroachDB",
			dialect: platform.CockroachDB,
			sql:     table + "ALTER TABLE t ALTER COLUMN id DROP NOT NULL;",
			want:    []string{`id int8 NULL default="" expr="unique_rowid()"`},
		},
		{
			name:    "CockroachDB reads a serial type in ALTER COLUMN as its integer type",
			dialect: platform.CockroachDB,
			sql:     "CREATE TABLE t (id int2);\nALTER TABLE t ALTER COLUMN id TYPE serial4;",
			want:    []string{`id int4 NULL default="" expr=""`},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database := readModel(c, test.dialect, test.sql)

			c.Assert(serialColumnShape(c, database), qt.DeepEquals, test.want)
		})
	}
}

// A schema directory is one script: a later file alters the serial column an
// earlier file declares.
func TestReadOnto_AlterColumnOfAnEarlierSerialColumn_HappyPath(t *testing.T) {
	c := qt.New(t)
	earlier := readModel(c, platform.Postgres, "CREATE TABLE t (id serial);")

	later, _, err := sqlschema.ReadOnto([]byte("ALTER TABLE t ALTER COLUMN id TYPE bigint;"),
		platform.Postgres, sqlschema.NewDocument(&earlier))

	c.Assert(err, qt.IsNil)
	c.Assert(earlier.Fields[0].Type, qt.Equals, "bigint")
	c.Assert(earlier.Fields[0].DefaultExpr, qt.Equals, "nextval('t_id_seq'::regclass)")
	c.Assert(later.Sequences, qt.HasLen, 1)
	c.Assert(later.Sequences[0].Name, qt.Equals, "t_id_seq")
	c.Assert(later.Sequences[0].OwnedBy, qt.Equals, "t.id")
}

// What the server refuses, and what a read with no dialect cannot answer, is
// refused.
func TestRead_AlterColumnOfASerialColumn_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql, wantErr string
	}{
		{
			// PostgreSQL 16.16: `type "serial" does not exist`.
			name:    "a column cannot change to a serial type",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t (id int);\nALTER TABLE t ALTER COLUMN id TYPE serial;",
			wantErr: `.*ALTER TABLE t ALTER COLUMN id TYPE serial: a column cannot change to a serial type.*`,
		},
		{
			name:    "nor to bigserial on YugabyteDB",
			dialect: platform.YugabyteDB,
			sql:     "CREATE TABLE t (id serial);\nALTER TABLE t ALTER COLUMN id TYPE bigserial;",
			wantErr: `.*ALTER COLUMN id TYPE bigserial: a column cannot change to a serial type.*`,
		},
		{
			name:    "a serial type with no dialect",
			sql:     "CREATE TABLE t (id int);\nALTER TABLE t ALTER COLUMN id TYPE serial;",
			wantErr: `.*ALTER COLUMN id TYPE serial: a column cannot change to a serial type.*`,
		},
		{
			name:    "a type change of a serial column with no dialect",
			sql:     "CREATE TABLE t (id serial);\nALTER TABLE t ALTER COLUMN id TYPE bigint;",
			wantErr: `.*ALTER COLUMN id changes a serial column, and what the column keeps depends on the database.*`,
		},
		{
			name:    "a dropped default of a serial column with no dialect",
			sql:     "CREATE TABLE t (id serial);\nALTER TABLE t ALTER COLUMN id DROP DEFAULT;",
			wantErr: `.*ALTER COLUMN id changes a serial column.*`,
		},
		{
			name:    "an identity on a serial column",
			dialect: platform.Postgres,
			sql: "CREATE TABLE t (id serial);\n" +
				"ALTER TABLE t ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY;",
			wantErr: `.*the column has a default, and an identity column takes none`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Tables, qt.HasLen, 0)
		})
	}
}
