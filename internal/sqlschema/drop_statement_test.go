package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// tableNamesOf lists the tables of the database, in order.
func tableNamesOf(database schemamodel.Database) []string {
	var names []string
	for _, table := range database.Tables {
		names = append(names, table.QualifiedName())
	}
	return names
}

// indexNamesOf lists the indexes of the database, in order.
func indexNamesOf(database schemamodel.Database) []string {
	var names []string
	for _, index := range database.Indexes {
		names = append(names, index.Name)
	}
	return names
}

// constraintNamesOf lists the constraints of the database, in order.
func constraintNamesOf(database schemamodel.Database) []string {
	var names []string
	for _, constraint := range database.Constraints {
		names = append(names, constraint.Name)
	}
	for _, constraint := range schemaext.DefinedConstraints(database.FeatureObjects) {
		names = append(names, constraint.Ref.Name.Source)
	}
	return names
}

// A schema file is a script the server runs in order, so a table it creates
// and then drops is not in the schema. Measured on MySQL 8.4.11 and
// PostgreSQL 18.6, each file applies and Atlas CE v1.3.0 reports it synced
// with the database it builds; read as though the drop were not there, the
// comparison plans the table back (stokaro/ptah#3876).
func TestRead_DropTable_HappyPath(t *testing.T) {
	const namesakeTables = "CREATE SCHEMA a;\nCREATE SCHEMA b;\nCREATE TABLE a.t (id int);\nCREATE TABLE b.t (id int);\n"
	tests := []struct {
		name       string
		dialect    string
		sql        string
		wantTables []string
		wantFields int
	}{
		{name: "PostgreSQL", dialect: "postgres", sql: "CREATE TABLE a (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY);\nDROP TABLE a;", wantTables: []string{"c"}, wantFields: 1},
		{name: "MySQL", dialect: "mysql", sql: "CREATE TABLE a (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY);\nDROP TABLE a;", wantTables: []string{"c"}, wantFields: 1},
		{
			name: "two tables in one statement", dialect: "postgres",
			sql:        "CREATE TABLE a (id int PRIMARY KEY);\nCREATE TABLE b (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY);\nDROP TABLE a, b;",
			wantTables: []string{"c"}, wantFields: 1,
		},
		{
			name: "IF EXISTS of a table nothing declares", dialect: "postgres",
			sql:        "CREATE TABLE c (id int PRIMARY KEY);\nDROP TABLE IF EXISTS nope;",
			wantTables: []string{"c"}, wantFields: 1,
		},
		{
			// The foreign key goes with the table that holds it.
			name: "a referenced table beside the table referring to it", dialect: "postgres",
			sql: "CREATE TABLE p (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY, p_id int REFERENCES p (id));\n" +
				"CREATE TABLE other (id int PRIMARY KEY);\nDROP TABLE c, p;",
			wantTables: []string{"other"}, wantFields: 1,
		},
		{
			name: "a table created again after the drop", dialect: "postgres",
			sql:        "CREATE TABLE a (id int PRIMARY KEY, x int);\nDROP TABLE a;\nCREATE TABLE a (id int PRIMARY KEY, y int);",
			wantTables: []string{"a"}, wantFields: 2,
		},
		{
			// MySQL keeps a view over a dropped table, and it errors when read.
			name: "MySQL, a table a view reads", dialect: "mysql",
			sql:        "CREATE TABLE a (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY);\nCREATE VIEW v AS SELECT id FROM a;\nDROP TABLE a;",
			wantTables: []string{"c"}, wantFields: 1,
		},
		{
			name: "no dialect, a table a view reads", dialect: "",
			sql:        "CREATE TABLE a (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY);\nCREATE VIEW v AS SELECT id FROM a;\nDROP TABLE a;",
			wantTables: []string{"c"}, wantFields: 1,
		},
		{
			name: "an engine a provider serves", dialect: providerEngine,
			sql:        "CREATE TABLE a (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY);\nDROP TABLE a;",
			wantTables: []string{"c"}, wantFields: 1,
		},
		{
			name: "a view reads the table's namesake in another schema", dialect: "postgres",
			sql:        namesakeTables + "CREATE VIEW v AS SELECT id FROM b.t;\nDROP TABLE a.t;",
			wantTables: []string{"b.t"}, wantFields: 1,
		},
		{
			name: "a materialized view reads the table's namesake in another schema", dialect: "postgres",
			sql:        namesakeTables + "CREATE MATERIALIZED VIEW v AS SELECT b.t.id FROM b.t;\nDROP TABLE a.t;",
			wantTables: []string{"b.t"}, wantFields: 1,
		},
		{
			name: "a view spells the other schema with Unicode escapes", dialect: "postgres",
			sql:        namesakeTables + "CREATE VIEW v AS SELECT id FROM U&\"\\0062\".t;\nDROP TABLE a.t;",
			wantTables: []string{"b.t"}, wantFields: 1,
		},
		{
			name: "a view reads another schema's namesake of a table without a schema", dialect: "postgres",
			sql:        "CREATE SCHEMA b;\nCREATE TABLE t (id int);\nCREATE TABLE b.t (id int);\nCREATE VIEW v AS SELECT id FROM b.t;\nDROP TABLE t;",
			wantTables: []string{"b.t"}, wantFields: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(tableNamesOf(database), qt.DeepEquals, test.wantTables)
			c.Assert(database.Fields, qt.HasLen, test.wantFields)
		})
	}
}

// What the server drops with a table goes with it: its indexes, constraints,
// row security, grants and the sequences its columns own. Measured on
// PostgreSQL 18.6.
func TestRead_DropTable_TakesWhatBelongsToTheTable(t *testing.T) {
	c := qt.New(t)

	database, _, err := readWithPolicyOwners([]byte(
		"CREATE TABLE a (id int PRIMARY KEY, x int, CONSTRAINT a_x_ck CHECK (x > 0));\n"+
			"CREATE INDEX a_x ON a (x);\n"+
			"ALTER TABLE a ENABLE ROW LEVEL SECURITY;\n"+
			"CREATE POLICY pol ON a USING (x > 0);\n"+
			"GRANT SELECT ON a TO PUBLIC;\n"+
			"CREATE SEQUENCE a_seq OWNED BY a.id;\n"+
			"CREATE TABLE c (id int PRIMARY KEY);\n"+
			"DROP TABLE a;"), "postgres")

	c.Assert(err, qt.IsNil)
	c.Assert(tableNamesOf(database), qt.DeepEquals, []string{"c"})
	c.Assert(indexNamesOf(database), qt.IsNil)
	c.Assert(constraintNamesOf(database), qt.IsNil)
	c.Assert(database.RLSPolicies, qt.HasLen, 0)
	c.Assert(database.RLSEnabledTables, qt.HasLen, 0)
	c.Assert(database.FeatureObjects.Refs(), qt.HasLen, 0)
	c.Assert(database.Tables[0].Facets.IsZero(), qt.IsTrue)
	c.Assert(database.Grants, qt.HasLen, 0)
	c.Assert(database.Sequences, qt.HasLen, 0)
}

// A dropped table takes the sequences its columns own, and only those: an
// owner names a table of the sequence's own schema, whichever statement gave
// the sequence its owner. Measured on PostgreSQL 16.16, 17.11 and 18.6.
func TestRead_DropTable_TakesTheSequencesItsColumnsOwn(t *testing.T) {
	for _, test := range []struct {
		name, sql string
		want      []string
	}{
		{
			name: "a qualified table owning by CREATE SEQUENCE",
			sql: "CREATE TABLE public.t (id bigint);\n" +
				"CREATE SEQUENCE public.s OWNED BY public.t.id;\n" +
				"CREATE SEQUENCE kept;\n" +
				"DROP TABLE public.t;",
			want: []string{"kept"},
		},
		{
			name: "a qualified table owning by ALTER SEQUENCE",
			sql: "CREATE TABLE public.t (id bigint);\n" +
				"CREATE SEQUENCE public.s;\n" +
				"ALTER SEQUENCE public.s OWNED BY public.t.id;\n" +
				"CREATE SEQUENCE kept;\n" +
				"DROP TABLE public.t;",
			want: []string{"kept"},
		},
		{
			name: "a table of another schema",
			sql: "CREATE SCHEMA app;\n" +
				"CREATE TABLE app.d (id bigint);\n" +
				"CREATE SEQUENCE app.s OWNED BY app.d.id;\n" +
				"CREATE SEQUENCE kept;\n" +
				"DROP TABLE app.d;",
			want: []string{"kept"},
		},
		{
			name: "a table of the same name in another schema",
			sql: "CREATE SCHEMA app;\n" +
				"CREATE TABLE u (id bigint);\n" +
				"CREATE TABLE app.u (id bigint);\n" +
				"CREATE SEQUENCE app.s OWNED BY app.u.id;\n" +
				"DROP TABLE u;",
			want: []string{"app.s"},
		},
		{
			name: "a table of the same name in the default schema",
			sql: "CREATE SCHEMA app;\n" +
				"CREATE TABLE u (id bigint);\n" +
				"CREATE TABLE app.u (id bigint);\n" +
				"CREATE SEQUENCE s OWNED BY u.id;\n" +
				"DROP TABLE app.u;",
			want: []string{"s"},
		},
		{
			name: "a table declared unqualified, dropped qualified",
			sql: "CREATE TABLE t (id bigint);\n" +
				"CREATE SEQUENCE s OWNED BY t.id;\n" +
				"CREATE SEQUENCE kept;\n" +
				"DROP TABLE public.t;",
			want: []string{"kept"},
		},
		{
			name: "a table declared qualified, dropped unqualified",
			sql: "CREATE TABLE public.t (id bigint);\n" +
				"CREATE SEQUENCE s OWNED BY t.id;\n" +
				"CREATE SEQUENCE kept;\n" +
				"DROP TABLE t;",
			want: []string{"kept"},
		},
		{
			name: "a table whose name holds a dot",
			sql: "CREATE TABLE \"a.b\" (id bigint);\n" +
				"CREATE SEQUENCE s OWNED BY \"a.b\".id;\n" +
				"CREATE SEQUENCE kept;\n" +
				"DROP TABLE \"a.b\";",
			want: []string{"kept"},
		},
		{
			name: "a column whose name holds a dot",
			sql: "CREATE TABLE a (id bigint, \"x.y\" int);\n" +
				"CREATE SEQUENCE s OWNED BY a.\"x.y\";\n" +
				"CREATE SEQUENCE kept;\n" +
				"DROP TABLE a;",
			want: []string{"kept"},
		},
		{
			name: "a table whose name begins and ends with a space",
			sql: "CREATE TABLE \" t \" (id bigint);\n" +
				"CREATE SEQUENCE s OWNED BY \" t \".id;\n" +
				"CREATE SEQUENCE kept;\n" +
				"DROP TABLE \" t \";",
			want: []string{"kept"},
		},
		{
			name: "two tables in one statement",
			sql: "CREATE TABLE d1 (id bigint);\n" +
				"CREATE TABLE d2 (id bigint);\n" +
				"CREATE SEQUENCE s1 OWNED BY d1.id;\n" +
				"CREATE SEQUENCE s2 OWNED BY d2.id;\n" +
				"CREATE SEQUENCE kept;\n" +
				"DROP TABLE d1, d2;",
			want: []string{"kept"},
		},
		{
			name: "an owner OWNED BY NONE took away",
			sql: "CREATE TABLE n (id bigint);\n" +
				"CREATE SEQUENCE s OWNED BY n.id;\n" +
				"ALTER SEQUENCE s OWNED BY NONE;\n" +
				"DROP TABLE n;",
			want: []string{"s"},
		},
		{
			name: "a sequence given to another table",
			sql: "CREATE TABLE r1 (id bigint);\n" +
				"CREATE TABLE r2 (id bigint);\n" +
				"CREATE SEQUENCE s OWNED BY r1.id;\n" +
				"ALTER SEQUENCE s OWNED BY r2.id;\n" +
				"DROP TABLE r1;",
			want: []string{"s"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), "postgres")

			c.Assert(err, qt.IsNil)
			c.Assert(sequenceNamesOf(database), qt.DeepEquals, test.want)
		})
	}
}

// A DROP TABLE of several tables takes what belongs to each of them, the last
// one's grants, row security, policies and owned sequences included. Measured
// on PostgreSQL 16.16, 17.11 and 18.6.
func TestRead_DropTables_TakesWhatBelongsToEachTable_HappyPath(t *testing.T) {
	c := qt.New(t)

	database, _, err := readWithPolicyOwners([]byte(
		"CREATE TABLE d1 (id bigint);\n"+
			"CREATE TABLE d2 (id bigint);\n"+
			"GRANT SELECT ON d1 TO PUBLIC;\n"+
			"GRANT SELECT ON d2 TO PUBLIC;\n"+
			"ALTER TABLE d2 ENABLE ROW LEVEL SECURITY;\n"+
			"CREATE POLICY pol ON d2 USING (id > 0);\n"+
			"CREATE SEQUENCE s1 OWNED BY d1.id;\n"+
			"CREATE SEQUENCE s2 OWNED BY d2.id;\n"+
			"CREATE TABLE kept (id bigint);\n"+
			"DROP TABLE d1, d2;"), "postgres")

	c.Assert(err, qt.IsNil)
	c.Assert(tableNamesOf(database), qt.DeepEquals, []string{"kept"})
	c.Assert(database.Grants, qt.HasLen, 0)
	c.Assert(database.RLSPolicies, qt.HasLen, 0)
	c.Assert(database.RLSEnabledTables, qt.HasLen, 0)
	c.Assert(database.FeatureObjects.Refs(), qt.HasLen, 0)
	c.Assert(database.Sequences, qt.HasLen, 0)
}

// sequenceNamesOf lists the sequences of the database, each qualified by the
// schema it declares, in order.
func sequenceNamesOf(database schemamodel.Database) []string {
	var names []string
	for _, sequence := range database.Sequences {
		names = append(names, schemamodel.QualifyTableName(sequence.Schema, sequence.Name))
	}
	return names
}

// A later file of a schema directory drops a table an earlier file declared.
func TestReadOnto_DropsAnEarlierTable(t *testing.T) {
	c := qt.New(t)
	earlier, _, err := sqlschema.Read([]byte("CREATE TABLE a (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY);"), "postgres")
	c.Assert(err, qt.IsNil)

	later, _, err := sqlschema.ReadOnto([]byte("DROP TABLE a;"), "postgres", sqlschema.NewDocument(&earlier))

	c.Assert(err, qt.IsNil)
	c.Assert(later.Tables, qt.HasLen, 0)
	c.Assert(tableNamesOf(earlier), qt.DeepEquals, []string{"c"})
}

// A drop the server refuses is refused, before anything is dropped. Measured
// on MySQL 8.4.11 and PostgreSQL 18.6.
func TestRead_DropTable_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			// Unknown table 'k_src.nope'.
			name: "MySQL, a table nothing declares", dialect: "mysql",
			sql:     "CREATE TABLE c (id int PRIMARY KEY);\nDROP TABLE nope;",
			wantErr: `line 2, column 1: DROP TABLE nope names a table this schema does not declare`,
		},
		{
			// table "nope" does not exist.
			name: "PostgreSQL, a table nothing declares", dialect: "postgres",
			sql:     "CREATE TABLE c (id int PRIMARY KEY);\nDROP TABLE nope;",
			wantErr: `line 2, column 1: DROP TABLE nope names a table this schema does not declare`,
		},
		{
			// ERROR 3730: Cannot drop table 'p' referenced by a foreign key.
			name: "MySQL, a table a foreign key refers to", dialect: "mysql",
			sql:     "CREATE TABLE p (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY, p_id int, CONSTRAINT fk FOREIGN KEY (p_id) REFERENCES p (id));\nDROP TABLE p;",
			wantErr: `line 3, column 1: DROP TABLE p: the foreign key fk of c still refers to the table`,
		},
		{
			// cannot drop table p because other objects depend on it.
			name: "PostgreSQL, a table a column's foreign key refers to", dialect: "postgres",
			sql:     "CREATE TABLE p (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY, p_id int REFERENCES p (id));\nDROP TABLE p;",
			wantErr: `line 3, column 1: DROP TABLE p: the foreign key .* still refers to the table`,
		},
		{
			// view v depends on table a.
			name: "PostgreSQL, a table a view reads", dialect: "postgres",
			sql:     "CREATE TABLE a (id int PRIMARY KEY);\nCREATE VIEW v AS SELECT id FROM a;\nDROP TABLE a;",
			wantErr: `line 3, column 1: DROP TABLE a: view v still refers to the table`,
		},
		{
			name: "PostgreSQL, a view names the table with its schema", dialect: "postgres",
			sql:     "CREATE SCHEMA a;\nCREATE TABLE a.t (id int);\nCREATE VIEW v AS SELECT id FROM a.t;\nDROP TABLE a.t;",
			wantErr: `line 4, column 1: DROP TABLE a.t: view v still refers to the table`,
		},
		{
			name: "PostgreSQL, a view spells the schema with Unicode escapes", dialect: "postgres",
			sql:     "CREATE SCHEMA a;\nCREATE TABLE a.t (id int);\nCREATE VIEW v AS SELECT id FROM U&\"\\0061\".t;\nDROP TABLE a.t;",
			wantErr: `line 4, column 1: DROP TABLE a.t: view v still refers to the table`,
		},
		{
			name: "PostgreSQL, a materialized view spells the table with Unicode escapes", dialect: "postgres",
			sql:     "CREATE SCHEMA a;\nCREATE TABLE a.t (id int);\nCREATE MATERIALIZED VIEW v AS SELECT id FROM a.U&\"!0074\" UESCAPE '!';\nDROP TABLE a.t;",
			wantErr: `line 4, column 1: DROP TABLE a.t: materialized view v still refers to the table`,
		},
		{
			// PostgreSQL answers "invalid Unicode escape" to the view.
			name: "PostgreSQL, a view spells a name with an escape no server reads", dialect: "postgres",
			sql:     "CREATE SCHEMA a;\nCREATE TABLE a.t (id int);\nCREATE VIEW v AS SELECT id FROM U&\"\\00\".t;\nDROP TABLE a.t;",
			wantErr: `line 4, column 1: DROP TABLE a.t: view v still refers to the table`,
		},
		{
			name: "PostgreSQL, a view names a table of the default schema with it", dialect: "postgres",
			sql:     "CREATE TABLE t (id int);\nCREATE VIEW v AS SELECT id FROM public.t;\nDROP TABLE t;",
			wantErr: `line 3, column 1: DROP TABLE t: view v still refers to the table`,
		},
		{
			// The session's search path decides which t the body names, and the
			// file does not state one.
			name: "PostgreSQL, a view writes the name without a schema", dialect: "postgres",
			sql:     "CREATE SCHEMA a;\nCREATE TABLE a.t (id int);\nCREATE TABLE t (id int);\nCREATE VIEW v AS SELECT id FROM t;\nDROP TABLE a.t;",
			wantErr: `line 5, column 1: DROP TABLE a.t: view v still refers to the table`,
		},
		{
			// Cannot drop TABLE a on which there are dependent views: v, on the
			// Spanner emulator; no provider states the answer.
			name: "an engine a provider serves, a table a view reads", dialect: providerEngine,
			sql:     "CREATE TABLE a (id int PRIMARY KEY);\nCREATE VIEW v AS SELECT id FROM a;\nDROP TABLE a;",
			wantErr: `line 3, column 1: DROP TABLE a: view v still refers to the table`,
		},
		{
			name: "CASCADE", dialect: "postgres",
			sql:     "CREATE TABLE a (id int PRIMARY KEY);\nDROP TABLE a CASCADE;",
			wantErr: `line 2, column 1: DROP TABLE a CASCADE also drops the objects that depend on the table, which a schema file does not list; drop them by name`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Tables, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A dropped index is not in the schema. Measured on MySQL 8.4.11 and
// PostgreSQL 18.6, each file applies and Atlas CE v1.3.0 reports it synced;
// read as though the drop were not there, the comparison plans the index back
// (stokaro/ptah#3876).
func TestRead_DropIndex_HappyPath(t *testing.T) {
	tests := []struct {
		name            string
		dialect         string
		sql             string
		wantIndexes     []string
		wantConstraints []string
	}{
		{name: "PostgreSQL", dialect: "postgres", sql: "CREATE TABLE c (id int PRIMARY KEY, x int);\nCREATE INDEX ix ON c (x);\nCREATE INDEX iy ON c (id, x);\nDROP INDEX ix;", wantIndexes: []string{"iy"}},
		{name: "PostgreSQL CONCURRENTLY", dialect: "postgres", sql: "CREATE TABLE c (id int PRIMARY KEY, x int);\nCREATE INDEX ix ON c (x);\nDROP INDEX CONCURRENTLY ix;"},
		{name: "PostgreSQL IF EXISTS", dialect: "postgres", sql: "CREATE TABLE c (id int PRIMARY KEY, x int);\nCREATE INDEX ix ON c (x);\nDROP INDEX IF EXISTS ix;\nDROP INDEX IF EXISTS ix;"},
		{name: "PostgreSQL, a unique index", dialect: "postgres", sql: "CREATE TABLE c (id int PRIMARY KEY, x int);\nCREATE UNIQUE INDEX ux ON c (x);\nDROP INDEX ux;"},
		{
			name: "PostgreSQL, an index in a schema", dialect: "postgres",
			sql: "CREATE SCHEMA app;\nCREATE TABLE app.c (id int PRIMARY KEY, x int);\nCREATE INDEX ix ON app.c (x);\nDROP INDEX app.ix;",
		},
		{name: "SQLite", dialect: "sqlite", sql: "CREATE TABLE c (id integer PRIMARY KEY, x integer);\nCREATE INDEX ix ON c (x);\nDROP INDEX ix;"},
		{
			// SQLite 3.54 compares index names without the case of ASCII
			// letters, quoted or not.
			name: "SQLite, the name in another case", dialect: "sqlite",
			sql:         "CREATE TABLE c (id integer PRIMARY KEY, x integer);\nCREATE INDEX ix ON c (x);\nCREATE INDEX \"Iy\" ON c (id, x);\nDROP INDEX IX;",
			wantIndexes: []string{"Iy"},
		},
		{
			name: "SQLite, a quoted name in another case", dialect: "sqlite",
			sql: "CREATE TABLE c (id integer PRIMARY KEY, x integer);\nCREATE INDEX \"Ix\" ON c (x);\nDROP INDEX main.\"iX\";",
		},
		{name: "MySQL", dialect: "mysql", sql: "CREATE TABLE c (id int PRIMARY KEY, x int);\nCREATE INDEX ix ON c (x);\nDROP INDEX ix ON c;"},
		{name: "SQL Server", dialect: "sqlserver", sql: "CREATE TABLE c (id int PRIMARY KEY, x int);\nCREATE INDEX ix ON c (x);\nDROP INDEX ix ON c;"},
		{
			// A UNIQUE is an index on MySQL, and DROP INDEX drops it.
			name: "MySQL, a UNIQUE constraint", dialect: "mysql",
			sql: "CREATE TABLE c (id int PRIMARY KEY, x int, CONSTRAINT uq UNIQUE (x));\nDROP INDEX uq ON c;",
		},
		{name: "MariaDB IF EXISTS", dialect: "mariadb", sql: "CREATE TABLE c (id int PRIMARY KEY, x int, KEY ix (x));\nDROP INDEX IF EXISTS nope ON c;", wantIndexes: []string{"ix"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(indexNamesOf(database), qt.DeepEquals, test.wantIndexes)
			c.Assert(constraintNamesOf(database), qt.DeepEquals, test.wantConstraints)
		})
	}
}

// A drop the server refuses is refused. Measured on MySQL 8.4.11 and
// PostgreSQL 18.6.
func TestRead_DropIndex_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			// index "nope" does not exist.
			name: "PostgreSQL, an index nothing declares", dialect: "postgres",
			sql:     "CREATE TABLE c (id int PRIMARY KEY, x int);\nDROP INDEX nope;",
			wantErr: `line 2, column 1: DROP INDEX nope names an index this schema does not declare`,
		},
		{
			// index "ix" does not exist: the bare name looks in public.
			name: "PostgreSQL, an index of another schema by its bare name", dialect: "postgres",
			sql:     "CREATE SCHEMA app;\nCREATE TABLE app.c (id int PRIMARY KEY, x int);\nCREATE INDEX ix ON app.c (x);\nDROP INDEX ix;",
			wantErr: `line 4, column 1: DROP INDEX ix names an index this schema does not declare`,
		},
		{
			// cannot drop index uq because constraint uq on table c requires it.
			name: "PostgreSQL, the index behind a UNIQUE", dialect: "postgres",
			sql:     "CREATE TABLE c (id int PRIMARY KEY, x int, CONSTRAINT uq UNIQUE (x));\nDROP INDEX uq;",
			wantErr: `line 2, column 1: DROP INDEX uq: the index enforces unique constraint uq; drop the constraint instead`,
		},
		{
			name: "PostgreSQL, the index behind a column's own UNIQUE", dialect: "postgres",
			sql:     "CREATE TABLE c (id int PRIMARY KEY, x int UNIQUE);\nDROP INDEX c_x_key;",
			wantErr: `line 2, column 1: DROP INDEX c_x_key: the index enforces unique constraint c_x_key; drop the constraint instead`,
		},
		{
			name: "PostgreSQL, the index behind the primary key", dialect: "postgres",
			sql:     "CREATE TABLE c (id int PRIMARY KEY, x int);\nDROP INDEX c_pkey;",
			wantErr: `line 2, column 1: DROP INDEX c_pkey: the index enforces primary key constraint c_pkey; drop the constraint instead`,
		},
		{
			name: "CASCADE", dialect: "postgres",
			sql:     "CREATE TABLE c (id int PRIMARY KEY, x int);\nCREATE INDEX ix ON c (x);\nDROP INDEX ix CASCADE;",
			wantErr: `line 3, column 1: DROP INDEX ix CASCADE also drops the objects that depend on the index, which a schema file does not list; drop them by name`,
		},
		{
			// SQL Server drops the index of a UNIQUE only with the constraint.
			name: "SQL Server, the index behind a UNIQUE", dialect: "sqlserver",
			sql:     "CREATE TABLE c (id int PRIMARY KEY, x int, CONSTRAINT uq UNIQUE (x));\nDROP INDEX uq ON c;",
			wantErr: `line 2, column 1: DROP INDEX uq ON c: the index enforces unique constraint uq; drop the constraint instead`,
		},
		{
			name: "SQL Server, an index nothing declares", dialect: "sqlserver",
			sql:     "CREATE TABLE c (id int PRIMARY KEY, x int);\nDROP INDEX nope ON c;",
			wantErr: `line 2, column 1: DROP INDEX nope ON c names an index this schema does not declare`,
		},
		{
			// ERROR 1091: Can't DROP 'nope'.
			name: "MySQL, an index nothing declares", dialect: "mysql",
			sql:     "CREATE TABLE c (id int PRIMARY KEY, x int);\nDROP INDEX nope ON c;",
			wantErr: `line 2, column 1: DROP INDEX nope ON c: ALTER TABLE c DROP CONSTRAINT nope names a constraint this schema does not declare by that name`,
		},
		{
			name: "MySQL, a table nothing declares", dialect: "mysql",
			sql:     "CREATE TABLE c (id int PRIMARY KEY, x int);\nDROP INDEX ix ON nope;",
			wantErr: `line 2, column 1: DROP INDEX ix ON nope names a table this schema does not declare`,
		},
		{
			// no such index: ärger. SQLite 3.54 folds ASCII letters alone.
			name: "SQLite, a non-ASCII letter in another case", dialect: "sqlite",
			sql:     "CREATE TABLE c (id integer PRIMARY KEY, x integer);\nCREATE INDEX \"Ärger\" ON c (x);\nDROP INDEX \"ärger\";",
			wantErr: `line 3, column 1: DROP INDEX "ärger" names an index this schema does not declare`,
		},
		{
			// index "IX" does not exist: PostgreSQL compares index names
			// exactly.
			name: "PostgreSQL, a quoted name in another case", dialect: "postgres",
			sql:     "CREATE TABLE c (id int PRIMARY KEY, x int);\nCREATE INDEX ix ON c (x);\nDROP INDEX \"IX\";",
			wantErr: `line 3, column 1: DROP INDEX "IX" names an index this schema does not declare`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Tables, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// MySQL and MariaDB read `DROP INDEX b ON c` as `ALTER TABLE c DROP INDEX b`,
// so it drops a column's own UNIQUE by the name the server gives it, as the
// ALTER TABLE spelling does. Measured on MySQL 8.4.11, the file applies and
// Atlas CE v1.3.0 reports it synced.
func TestRead_DropIndexOnDropsAColumnsOwnKey(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte("CREATE TABLE c (id int PRIMARY KEY, b int UNIQUE);\nDROP INDEX b ON c;"), dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(columnOfC(c, database, "b").Unique, qt.IsFalse)
		})
	}
}

// The indexes a MySQL server built for a dropped table's foreign keys go with
// the table. Kept, one over (x, y) stands in for the index a key over (x) on a
// table created again under the name, which the model then never records, and
// the index the server keeps once that key is dropped is planned away.
// Measured on MySQL 8.4.11 and MariaDB 11.8.9, the file leaves c with the
// index fk2 (x).
func TestRead_DropTable_ForgetsTheIndexesItsKeysBuilt(t *testing.T) {
	c := qt.New(t)

	database, _, err := sqlschema.Read([]byte(
		"CREATE TABLE p (a int PRIMARY KEY, b int, UNIQUE KEY ab (a, b));\n"+
			"CREATE TABLE c (id int PRIMARY KEY, x int, y int, CONSTRAINT fk FOREIGN KEY (x, y) REFERENCES p (a, b));\n"+
			"DROP TABLE c;\n"+
			"CREATE TABLE c (id int PRIMARY KEY, x int);\n"+
			"ALTER TABLE c ADD CONSTRAINT fk2 FOREIGN KEY (x) REFERENCES p (a);\n"+
			"ALTER TABLE c DROP FOREIGN KEY fk2;"), "mysql")

	c.Assert(err, qt.IsNil)
	c.Assert(indexNamesOf(database), qt.DeepEquals, []string{"fk2"})
}
