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

// keyShape describes the keys of database, table by table: the columns marked
// primary, the primary key, the constraints and the indexes.
func keyShape(database schemamodel.Database) []string {
	var shape []string
	for _, table := range database.Tables {
		var primary []string
		for _, field := range database.Fields {
			if field.StructName == table.StructName && field.Primary {
				primary = append(primary, field.Name)
			}
		}
		if len(primary) > 0 || len(table.PrimaryKey) > 0 {
			shape = append(shape, fmt.Sprintf("%s primary [%s] key [%s]", table.Name,
				strings.Join(primary, " "), strings.Join(table.PrimaryKey, " ")))
		}
	}
	for _, constraint := range database.Constraints {
		line := fmt.Sprintf("%s %s [%s]", constraint.Table, constraint.Type, strings.Join(constraint.Columns, " "))
		if len(constraint.IncludeColumns) > 0 {
			line += fmt.Sprintf(" include [%s]", strings.Join(constraint.IncludeColumns, " "))
		}
		if constraint.ForeignTable != "" {
			line += fmt.Sprintf(" references %s [%s]", constraint.ForeignTable,
				strings.Join(constraint.ForeignColumnsOrDefault(), " "))
		}
		shape = append(shape, line)
	}
	for _, index := range database.Indexes {
		shape = append(shape, fmt.Sprintf("%s index [%s]", index.TableName, strings.Join(index.Fields, " ")))
	}
	for _, field := range database.Fields {
		if field.Foreign != "" {
			shape = append(shape, field.Name+" references "+field.Foreign)
		}
	}
	slices.Sort(shape)
	return shape
}

// A key names its columns by the dialect's own name rule, and the model holds
// each in the spelling its table declares. Compared byte for byte, the key of
// `PRIMARY KEY (ID)` over `id` marked no column and the table was created
// without it (stokaro/ptah#7689). MySQL 8.4, MariaDB 11.8, SQLite and SQL
// Server take each of these statements.
func TestRead_KeyColumnsInAnotherCase_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql string
		want               []string
	}{
		{
			name:    "a one-column primary key on SQLite",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE t (id integer NOT NULL, PRIMARY KEY (ID));",
			want:    []string{"t primary [id] key [id]"},
		},
		{
			name:    "a one-column primary key on MySQL",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (Id int NOT NULL, PRIMARY KEY (id));",
			want:    []string{"t primary [Id] key [Id]"},
		},
		{
			name:    "a one-column primary key on MariaDB",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE t (id int NOT NULL, PRIMARY KEY (ID));",
			want:    []string{"t primary [id] key [id]"},
		},
		{
			name:    "a one-column primary key on SQL Server",
			dialect: platform.SQLServer,
			sql:     "CREATE TABLE t (id int NOT NULL, PRIMARY KEY ([ID]));",
			want:    []string{"t primary [id] key [id]"},
		},
		{
			name:    "a composite key in another order than the columns",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (id int NOT NULL, Seq int NOT NULL AUTO_INCREMENT, PRIMARY KEY (seq, ID));",
			want:    []string{"t primary [] key [Seq id]"},
		},
		{
			name:    "a UNIQUE list and a composite key on SQLite",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE t (id integer, v integer, PRIMARY KEY (ID, V), UNIQUE (V));",
			want:    []string{"t UNIQUE [v]", "t primary [] key [id v]"},
		},
		{
			name:    "MySQL keys, which are indexes",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (Id int, v text, UNIQUE (V(10)), KEY k (ID));",
			want:    []string{"t index [Id]", "t index [v]"},
		},
		{
			name:    "a foreign key and the columns it references",
			dialect: platform.SQLite,
			sql: "CREATE TABLE c (x int, y int, FOREIGN KEY (X, Y) REFERENCES p (A, B));\n" +
				"CREATE TABLE p (a int, b int, PRIMARY KEY (a, b));",
			want: []string{"c FOREIGN KEY [x y] references p [a b]", "p primary [] key [a b]"},
		},
		{
			name:    "a column's reference",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE p (id integer PRIMARY KEY);\nCREATE TABLE c (pid integer REFERENCES p (ID));",
			want:    []string{"p primary [id] key []", "pid references p(id)"},
		},
		{
			name:    "a CREATE UNIQUE INDEX",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE t (id int, v int);\nCREATE UNIQUE INDEX i ON t (ID, V);",
			want:    []string{"t index [id v]"},
		},
		{
			name:    "keys ALTER TABLE adds",
			dialect: platform.MariaDB,
			sql: "CREATE TABLE t (Id int NOT NULL, v int);\n" +
				"ALTER TABLE t ADD PRIMARY KEY (ID);\nALTER TABLE t ADD UNIQUE KEY u (V);",
			want: []string{"t UNIQUE [v]", "t primary [Id] key [Id]"},
		},
		{
			// MySQL 8.4 adds the column before it builds the keys.
			name:    "a key over a column a later operation adds",
			dialect: platform.MySQL,
			sql: "CREATE TABLE t (id int NOT NULL);\n" +
				"ALTER TABLE t ADD PRIMARY KEY (seq), ADD UNIQUE (SEQ, ID), ADD COLUMN Seq int NOT NULL;",
			want: []string{"t UNIQUE [Seq id]", "t primary [Seq] key [Seq]"},
		},
		{
			// MySQL 8.4 takes a key over the name a column is renamed to in
			// the same statement.
			name:    "a key over a column a later operation renames",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (a int);\nALTER TABLE t ADD PRIMARY KEY (B), ADD UNIQUE (b), RENAME COLUMN a TO b;",
			want:    []string{"t UNIQUE [b]", "t primary [b] key [b]"},
		},
		{
			name:    "a bare name PostgreSQL folds",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t (id int, v int, PRIMARY KEY (ID), UNIQUE (V) INCLUDE (ID));",
			want:    []string{"t UNIQUE [v] include [id]", "t primary [id] key [id]"},
		},
		{
			name:    "a MySQL unique key over an expression",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (id int, v text, UNIQUE KEY u ((lower(v)), ID));",
			want:    []string{"t index [lower(v) id]"},
		},
		{
			name:    "an Oracle name stored in upper case",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE t (id number, PRIMARY KEY (ID));",
			want:    []string{"t primary [id] key [id]"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database := readModel(c, test.dialect, test.sql)

			c.Assert(keyShape(database), qt.DeepEquals, test.want)
		})
	}
}

// A ClickHouse key lists expressions. It sorts the table where the statement
// has no ORDER BY, and is the PRIMARY KEY clause beside one.
func TestRead_ClickHouseKeyOverAnExpression_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name string
		sql  string
		want map[string]string
	}{
		{
			name: "with no ORDER BY",
			sql:  "CREATE TABLE t (d Date, id UInt64, PRIMARY KEY (id, toYYYYMM(d))) ENGINE = MergeTree;",
			want: map[string]string{"engine": "MergeTree", "order_by": "(id, toYYYYMM(d))"},
		},
		{
			name: "beside an ORDER BY",
			sql:  "CREATE TABLE t (d Date, id UInt64, PRIMARY KEY (toYYYYMM(d))) ENGINE = MergeTree ORDER BY (toYYYYMM(d), id);",
			want: map[string]string{"engine": "MergeTree", "order_by": "(toYYYYMM(d), id)", "primary_key": "(toYYYYMM(d))"},
		},
		{
			name: "over quoted names",
			sql:  "CREATE TABLE t (`the day` Date, `the id` UInt64, PRIMARY KEY (`the id`, toYYYYMM(`the day`))) ENGINE = MergeTree;",
			want: map[string]string{"engine": "MergeTree", "order_by": "(`the id`, toYYYYMM(`the day`))"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database := readModel(c, platform.ClickHouse, test.sql)

			c.Assert(database.Tables[0].Overrides[platform.ClickHouse], qt.DeepEquals, test.want)
			c.Assert(keyShape(database), qt.HasLen, 0)
		})
	}
}

// A partition takes its columns from its parent, so a key added to it names
// the parent's.
func TestRead_KeyColumnsOfAPartition_HappyPath(t *testing.T) {
	c := qt.New(t)

	database, _, err := readWithOwners([]byte(
		"CREATE TABLE p (id int) PARTITION BY RANGE (id);\n"+
			"CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (1) TO (10);\n"+
			"ALTER TABLE p1 ADD PRIMARY KEY (ID);"), platform.Postgres)

	c.Assert(err, qt.IsNil)
	c.Assert(keyShape(database), qt.DeepEquals, []string{"p1 primary [] key [id]"})
}

// A key naming a column the table does not declare is refused, and the refusal
// names the column.
func TestRead_KeyColumnsInAnotherCase_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql, wantErr string
	}{
		{
			// PostgreSQL 16.16: `column "nope" named in key does not exist`.
			name:    "a primary key of an undeclared column",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t (id int NOT NULL, PRIMARY KEY (nope));",
			wantErr: `.*CREATE TABLE t: PRIMARY KEY names column nope, which the table does not declare`,
		},
		{
			name:    "a quoted name in another case on PostgreSQL",
			dialect: platform.Postgres,
			sql:     `CREATE TABLE t (id int, PRIMARY KEY ("ID"));`,
			wantErr: `.*PRIMARY KEY names column ID, which the table does not declare`,
		},
		{
			name:    "a non-ASCII letter in another case on SQLite",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE t (Ärger int, PRIMARY KEY (ärger));",
			wantErr: `.*PRIMARY KEY names column ärger, which the table does not declare`,
		},
		{
			name:    "another case with no dialect",
			sql:     "CREATE TABLE t (id int, PRIMARY KEY (ID));",
			wantErr: `.*PRIMARY KEY names column ID, which the table does not declare`,
		},
		{
			name:    "a UNIQUE list",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t (id int, CONSTRAINT u UNIQUE (id, nope));",
			wantErr: `.*CREATE TABLE t: UNIQUE u names column nope, which the table does not declare`,
		},
		{
			name:    "an INCLUDE list",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t (id int, UNIQUE (id) INCLUDE (nope));",
			wantErr: `.*UNIQUE INCLUDE names column nope, which the table does not declare`,
		},
		{
			name:    "a foreign key's own column",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t (id int PRIMARY KEY, FOREIGN KEY (nope) REFERENCES t (id));",
			wantErr: `.*FOREIGN KEY names column nope, which the table does not declare`,
		},
		{
			name:    "a MySQL unique key",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (id int, UNIQUE KEY u (nope));",
			wantErr: `.*CREATE TABLE t: UNIQUE u names column nope, which the table does not declare`,
		},
		{
			name:    "a CREATE UNIQUE INDEX",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t (id int);\nCREATE UNIQUE INDEX i ON t (nope);",
			wantErr: `.*CREATE UNIQUE INDEX i ON t: UNIQUE index i names column nope, which the table does not declare`,
		},
		{
			name:    "a key ALTER TABLE adds",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (id int);\nALTER TABLE t ADD PRIMARY KEY (nope);",
			wantErr: `.*ALTER TABLE t ADD: PRIMARY KEY names column nope, which the table does not declare`,
		},
		{
			name:    "a column the statement drops before its key",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (id int, v int);\nALTER TABLE t DROP COLUMN v, ADD UNIQUE KEY u (v);",
			wantErr: `.*ALTER TABLE t ADD: UNIQUE u names column v, which the table does not declare`,
		},
		{
			name:    "an expression in a primary key",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t (id int, PRIMARY KEY (lower(id)));",
			wantErr: `.*PRIMARY KEY lists lower\(id\), which is not a column`,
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
