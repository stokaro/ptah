package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// keyedTable declares the table a with a key over id and a column b.
const keyedTable = "CREATE TABLE a (id int PRIMARY KEY, b int NOT NULL);\n"

// keyState is the primary key of the table a and what it leaves behind: its
// name, its columns and the columns that take NULL.
type keyState struct {
	Name     string
	Columns  []string
	Nullable []string
}

func keyStateOf(c *qt.C, database schemamodel.Database) keyState {
	c.Helper()
	c.Assert(database.Tables, qt.HasLen, 1)
	state := keyState{Name: database.Tables[0].PrimaryKeyName, Columns: primaryColumns(database)}
	for _, field := range database.Fields {
		if field.Nullable && !field.Primary {
			state.Nullable = append(state.Nullable, field.Name)
		}
	}
	return state
}

// TestRead_APrimaryKeyReplacedInOneStatement_HappyPath holds ALTER TABLE
// statements that drop the key and add another, with the drop after the new
// key. PostgreSQL 18, YugabyteDB 2024.2 and 2026.1, MySQL 8.4 and MariaDB 12.3
// run the drop first and hold the new key; each want is what the server reported.
func TestRead_APrimaryKeyReplacedInOneStatement_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		alter   string
		want    keyState
	}{
		{name: "an added column", dialect: "postgres", alter: "ADD COLUMN c int PRIMARY KEY, DROP CONSTRAINT a_pkey",
			want: keyState{Columns: []string{"c"}}},
		{name: "an added column on YugabyteDB", dialect: "yugabytedb", alter: "ADD COLUMN c int PRIMARY KEY, DROP CONSTRAINT a_pkey",
			want: keyState{Columns: []string{"c"}}},
		{name: "an added key", dialect: "postgres", alter: "ADD PRIMARY KEY (b), DROP CONSTRAINT a_pkey",
			want: keyState{Columns: []string{"b"}}},
		{name: "an added key under the name of the old one", dialect: "postgres", alter: "ADD CONSTRAINT a_pkey PRIMARY KEY (b), DROP CONSTRAINT a_pkey",
			want: keyState{Name: "a_pkey", Columns: []string{"b"}}},
		{name: "an added key under another name", dialect: "postgres", alter: "ADD CONSTRAINT p2 PRIMARY KEY (b), DROP CONSTRAINT IF EXISTS a_pkey",
			want: keyState{Name: "p2", Columns: []string{"b"}}},
		{name: "a key over a column the statement adds", dialect: "postgres", alter: "ADD COLUMN c int, ADD PRIMARY KEY (c), DROP CONSTRAINT a_pkey",
			want: keyState{Columns: []string{"c"}}},
		{name: "a DROP NOT NULL after the drop", dialect: "postgres",
			alter: "ADD COLUMN c int PRIMARY KEY, DROP CONSTRAINT a_pkey, ALTER COLUMN id DROP NOT NULL",
			want:  keyState{Columns: []string{"c"}, Nullable: []string{"id"}}},
		{name: "a new key an IF EXISTS drop names", dialect: "postgres",
			alter: "DROP CONSTRAINT a_pkey, ADD CONSTRAINT p2 PRIMARY KEY (b), DROP CONSTRAINT IF EXISTS p2",
			want:  keyState{Name: "p2", Columns: []string{"b"}}},
		{name: "an added column on MySQL", dialect: "mysql", alter: "ADD COLUMN c int PRIMARY KEY, DROP PRIMARY KEY",
			want: keyState{Columns: []string{"c"}}},
		{name: "a MODIFY on MySQL", dialect: "mysql", alter: "MODIFY b int PRIMARY KEY, DROP PRIMARY KEY",
			want: keyState{Columns: []string{"b"}}},
		{name: "a MODIFY of the key's own column on MariaDB", dialect: "mariadb", alter: "MODIFY id bigint PRIMARY KEY, DROP PRIMARY KEY",
			want: keyState{Columns: []string{"id"}}},
		{name: "an added key on MariaDB", dialect: "mariadb", alter: "ADD PRIMARY KEY (b), DROP PRIMARY KEY",
			want: keyState{Columns: []string{"b"}}},
		{name: "a CHANGE on MySQL", dialect: "mysql", alter: "CHANGE b b2 int PRIMARY KEY, DROP PRIMARY KEY",
			want: keyState{Columns: []string{"b2"}}},
		{name: "a MODIFY that lets the old key's column take NULL", dialect: "mysql",
			alter: "MODIFY id int NULL, ADD COLUMN c int PRIMARY KEY, DROP PRIMARY KEY",
			want:  keyState{Columns: []string{"c"}, Nullable: []string{"id"}}},
		{name: "a MODIFY with no new key", dialect: "mysql", alter: "MODIFY id bigint, DROP PRIMARY KEY",
			want: keyState{Nullable: []string{"id"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(keyedTable+"ALTER TABLE a "+test.alter+";"), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(keyStateOf(c, database), qt.DeepEquals, test.want)
		})
	}
}

// TestRead_APrimaryKeyReplacedInOneStatement_FailurePath holds the statements
// each of these servers refuses: a drop of a key the table does not hold, a
// second new key, and the ones CockroachDB 26.4 runs in the order written.
func TestRead_APrimaryKeyReplacedInOneStatement_FailurePath(t *testing.T) {
	const keyless = "CREATE TABLE a (id int, b int NOT NULL);\n"
	tests := []struct {
		name    string
		dialect string
		table   string
		alter   string
		wantErr string
	}{
		{name: "CockroachDB, an added column", dialect: "cockroachdb", table: keyedTable, alter: "ADD COLUMN c int PRIMARY KEY, DROP CONSTRAINT a_pkey",
			wantErr: `line 2, column 1: ALTER TABLE a ADD COLUMN c PRIMARY KEY: the table already declares a primary key`},
		{name: "CockroachDB, an added key", dialect: "cockroachdb", table: keyedTable, alter: "ADD PRIMARY KEY (b), DROP CONSTRAINT a_pkey",
			wantErr: `line 2, column 1: ALTER TABLE a ADD PRIMARY KEY: the table already declares a primary key`},
		{name: "two new keys", dialect: "postgres", table: keyedTable, alter: "ADD COLUMN c int PRIMARY KEY, ADD PRIMARY KEY (b), DROP CONSTRAINT a_pkey",
			wantErr: `line 2, column 1: ALTER TABLE a ADD PRIMARY KEY: the table already declares a primary key`},
		{name: "a drop of another constraint", dialect: "postgres", table: keyedTable, alter: "ADD PRIMARY KEY (b), DROP CONSTRAINT nope",
			wantErr: `line 2, column 1: ALTER TABLE a ADD PRIMARY KEY: the table already declares a primary key`},
		{name: "a second drop", dialect: "mysql", table: keyedTable, alter: "ADD PRIMARY KEY (b), DROP PRIMARY KEY, DROP PRIMARY KEY",
			wantErr: `line 2, column 1: ALTER TABLE a DROP PRIMARY KEY: the table declares no primary key`},
		{name: "a drop by name of the key the statement adds", dialect: "postgres", table: keyless, alter: "ADD CONSTRAINT p2 PRIMARY KEY (b), DROP CONSTRAINT p2",
			wantErr: `line 2, column 1: ALTER TABLE a DROP CONSTRAINT p2 names a constraint this schema does not declare by that name`},
		{name: "a drop of the key the statement adds on MariaDB", dialect: "mariadb", table: keyless, alter: "ADD PRIMARY KEY (b), DROP PRIMARY KEY",
			wantErr: `line 2, column 1: ALTER TABLE a DROP PRIMARY KEY: the table declares no primary key`},
		{name: "a DROP NOT NULL before the drop", dialect: "postgres", table: keyedTable,
			alter:   "ADD COLUMN c int PRIMARY KEY, ALTER COLUMN id DROP NOT NULL, DROP CONSTRAINT a_pkey",
			wantErr: `line 2, column 1: ALTER TABLE a ALTER COLUMN id DROP NOT NULL: the column is in the primary key`},
		{name: "a DROP COLUMN of the key's column before the drop", dialect: "postgres", table: keyedTable,
			alter:   "ADD COLUMN c int PRIMARY KEY, DROP COLUMN id, DROP CONSTRAINT a_pkey",
			wantErr: `line 2, column 1: ALTER TABLE a DROP COLUMN id: the column is in the primary key`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := sqlschema.Read([]byte(test.table+"ALTER TABLE a "+test.alter+";"), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Tables, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}
