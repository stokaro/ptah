package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// keyIndexParents are the tables the keys of the rows below reference.
const keyIndexParents = "CREATE TABLE p (id int PRIMARY KEY, x int, y int, UNIQUE KEY (x, y));\n"

// TestRead_KeyIndexOutlivesItsKey covers stokaro/ptah#3763 and the rest of
// the index a server builds for a foreign key. The server keeps that index
// after the key is dropped, and drops it once an added index begins with its
// columns. Every row was read back from MySQL 8.4.11 and 26.7.0 and MariaDB
// 11.8.9, and the rows that name a key the server named `<table>_ibfk_<n>`
// only there; MariaDB 12.3.3 agrees on the others. want lists the UNIQUEs and
// indexes of `c` the model declares; an index the server built for a key it
// still has is the comparison's to recognize, and not declared.
func TestRead_KeyIndexOutlivesItsKey(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "a named key's index",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk;",
			want: []string{"fk(a)"},
		},
		{
			name: "an unnamed key's index",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY c_ibfk_1;",
			want: []string{"a(a)"},
		},
		{
			name: "a key named the way the server names one",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, CONSTRAINT c_ibfk_1 FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY c_ibfk_1;",
			want: []string{"c_ibfk_1(a)"},
		},
		{
			name: "an unnamed key's index numbered after an index",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, KEY a (b), FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY c_ibfk_1;",
			want: []string{"a(b)", "a_2(a)"},
		},
		{
			name: "DROP CONSTRAINT leaves the index too",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP CONSTRAINT fk;",
			want: []string{"fk(a)"},
		},
		{
			name: "a key another index covers leaves nothing of its own",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, KEY k (a), CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk;",
			want: []string{"k(a)"},
		},
		{
			name: "DROP FOREIGN KEY keeps an index of the same name",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, KEY fk (a), CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk;",
			want: []string{"fk(a)"},
		},
		{
			name: "the kept index outlives an index over other columns",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk;\n" +
				"ALTER TABLE c ADD KEY (b);",
			want: []string{"b(b)", "fk(a)"},
		},
		{
			name: "the kept index gives way to an index that begins with its columns",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk;\n" +
				"ALTER TABLE c ADD KEY kab (a, b);",
			want: []string{"kab(a,b)"},
		},
		{
			name: "the kept index gives way to a UNIQUE, which takes its name",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY c_ibfk_1;\n" +
				"ALTER TABLE c ADD UNIQUE (a);",
			want: []string{"a(a)"},
		},
		{
			name: "the kept index serves a later key, and gives way to a UNIQUE",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk;\n" +
				"ALTER TABLE c ADD CONSTRAINT fk2 FOREIGN KEY (a) REFERENCES p(id);\n" +
				"ALTER TABLE c ADD UNIQUE (a);",
			want: []string{"a(a)"},
		},
		{
			name: "a later key over the same columns builds the index, and the earlier key leaves none",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c ADD CONSTRAINT fk2 FOREIGN KEY (a) REFERENCES p(id);\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk;",
			want: nil,
		},
		{
			name: "a longer key's index replaces the shorter key's and outlives it",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c ADD CONSTRAINT fk2 FOREIGN KEY (a, b) REFERENCES p(x, y);\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk2;",
			want: []string{"fk2(a,b)"},
		},
		{
			name: "a shorter key reuses a longer key's index, which outlives the longer key",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, CONSTRAINT fk FOREIGN KEY (a, b) REFERENCES p(x, y));\n" +
				"ALTER TABLE c ADD CONSTRAINT fk2 FOREIGN KEY (a) REFERENCES p(id);\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk;",
			want: []string{"fk(a,b)"},
		},
		{
			name: "a shorter key that reused a longer key's index leaves nothing when dropped",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, CONSTRAINT fk FOREIGN KEY (a, b) REFERENCES p(x, y));\n" +
				"ALTER TABLE c ADD CONSTRAINT fk2 FOREIGN KEY (a) REFERENCES p(id);\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk2;",
			want: nil,
		},
		{
			name: "the later of two identical keys builds the index, which outlives it",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id), " +
				"CONSTRAINT fk2 FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk2;",
			want: []string{"fk2(a)"},
		},
		{
			name: "the earlier of two identical keys leaves nothing when dropped",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id), " +
				"CONSTRAINT fk2 FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c DROP FOREIGN KEY fk;",
			want: nil,
		},
		{
			name: "a key dropped in the statement that adds a UNIQUE the index does not start",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, FOREIGN KEY (a, b) REFERENCES p(x, y));\n" +
				"ALTER TABLE c DROP FOREIGN KEY c_ibfk_1, ADD UNIQUE (a);",
			want: []string{"a(a,b)", "a_2(a)"},
		},
	}
	for _, dialect := range mysqlFamily {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				database, _, err := sqlschema.Read([]byte(keyIndexParents+test.sql), dialect)

				c.Assert(err, qt.IsNil)
				c.Assert(keysOf(database, "c"), qt.DeepEquals, test.want)
			})
		}
	}
}

// TestRead_KeyIndexFollowsARenamedColumn_HappyPath renames a column a key's
// index covers. The index covers the new name and keeps its own. Measured on
// MariaDB 10.11.20 and 12.3.3, and on MySQL 26.10.0 for a key written on the
// table.
func TestRead_KeyIndexFollowsARenamedColumn_HappyPath(t *testing.T) {
	const columnKey = keyIndexParents + "CREATE TABLE c (id int PRIMARY KEY, a int REFERENCES p(id), z int);\n"
	const renamed = "ALTER TABLE c RENAME COLUMN a TO b;\n"
	tests := []struct {
		name    string
		sql     string
		want    []string
		foreign string
	}{
		{name: "the key stays", sql: "ALTER TABLE c RENAME COLUMN a TO b;", want: []string{"a(b)"}, foreign: "b"},
		{name: "a second rename", sql: "ALTER TABLE c RENAME COLUMN a TO b;\nALTER TABLE c RENAME COLUMN b TO d;", want: []string{"a(d)"}, foreign: "d"},
		{name: "CHANGE", sql: "ALTER TABLE c CHANGE COLUMN a b int;", want: []string{"a(b)"}, foreign: "b"},
		{name: "the key is dropped after the rename", sql: "ALTER TABLE c RENAME COLUMN a TO b;\nALTER TABLE c DROP FOREIGN KEY c_ibfk_1;", want: []string{"a(b)"}},
		{name: "the key is dropped before the rename", sql: "ALTER TABLE c DROP FOREIGN KEY c_ibfk_1;\nALTER TABLE c RENAME COLUMN a TO b;", want: []string{"a(b)"}},
		{
			name: "an added index over the new name takes the place",
			sql:  "ALTER TABLE c RENAME COLUMN a TO b;\nALTER TABLE c ADD KEY kb (b);", want: []string{"kb(b)"}, foreign: "b",
		},
		{name: "another column", sql: "ALTER TABLE c RENAME COLUMN id TO b;", foreign: "a"},
		// Each of these builds a key or an index that begins with the column, and
		// the server drops the foreign key's own.
		{name: "CREATE INDEX over the new name", sql: renamed + "CREATE INDEX ux ON c (b);", want: []string{"ux(b)"}, foreign: "b"},
		{name: "CREATE UNIQUE INDEX over the new name", sql: renamed + "CREATE UNIQUE INDEX ux ON c (b);", want: []string{"ux(b)"}, foreign: "b"},
		{name: "CREATE INDEX that begins with the new name", sql: renamed + "CREATE INDEX ux ON c (b, z);", want: []string{"ux(b,z)"}, foreign: "b"},
		{name: "CREATE INDEX that ends with the new name", sql: renamed + "CREATE INDEX ux ON c (z, b);", want: []string{"a(b)", "ux(z,b)"}, foreign: "b"},
		{name: "MODIFY to UNIQUE", sql: renamed + "ALTER TABLE c MODIFY b int UNIQUE;", foreign: "b"},
		{name: "MODIFY to UNIQUE and another rename", sql: renamed + "ALTER TABLE c MODIFY b int UNIQUE;\nALTER TABLE c RENAME COLUMN b TO d;", want: []string{"b(d)"}, foreign: "d"},
		{name: "CHANGE to UNIQUE", sql: renamed + "ALTER TABLE c CHANGE b b int UNIQUE;", foreign: "b"},
		{name: "MODIFY that adds no key", sql: renamed + "ALTER TABLE c MODIFY b int NULL;", want: []string{"a(b)"}, foreign: "b"},
		{name: "MODIFY to PRIMARY KEY", sql: renamed + "ALTER TABLE c DROP PRIMARY KEY, MODIFY b int PRIMARY KEY;", foreign: "b"},
		{name: "ADD PRIMARY KEY", sql: renamed + "ALTER TABLE c DROP PRIMARY KEY, ADD PRIMARY KEY (b);", foreign: "b"},
		{name: "ADD PRIMARY KEY that begins with the new name", sql: renamed + "ALTER TABLE c DROP PRIMARY KEY, ADD PRIMARY KEY (b, id);", foreign: "b"},
		{name: "ADD PRIMARY KEY that ends with the new name", sql: renamed + "ALTER TABLE c DROP PRIMARY KEY, ADD PRIMARY KEY (id, b);", want: []string{"a(b)"}, foreign: "b"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(columnKey+test.sql), platform.MariaDB)

			c.Assert(err, qt.IsNil)
			c.Assert(keysOf(database, "c"), qt.DeepEquals, test.want)
			c.Assert(columnWithForeignKey(database), qt.Equals, test.foreign)
		})
	}
}

// TestRead_KeyIndexGivesWay_FailurePath drops the one index left under a foreign
// key, after CREATE INDEX took the place of the key's own. MariaDB 12.3.3
// answers ERROR 1553.
func TestRead_KeyIndexGivesWay_FailurePath(t *testing.T) {
	c := qt.New(t)

	_, _, err := sqlschema.Read([]byte(keyIndexParents+"CREATE TABLE c (id int PRIMARY KEY, a int REFERENCES p(id));\n"+
		"ALTER TABLE c RENAME COLUMN a TO b;\nCREATE INDEX ux ON c (b);\nDROP INDEX ux ON c;"), platform.MariaDB)

	c.Assert(err, qt.ErrorMatches, `.*DROP INDEX ux ON c: .*needed in a foreign key constraint.*`)
}

// TestRead_KeyIndexOfADroppedKeyGivesWay_HappyPath builds an index or a key over
// the column of a foreign key, and drops the foreign key before or after it. The
// server holds the one the script names. Every row was read back from MariaDB
// 12.3.3 and MySQL 26.10.0.
func TestRead_KeyIndexOfADroppedKeyGivesWay_HappyPath(t *testing.T) {
	const drop = "ALTER TABLE c DROP FOREIGN KEY fk;\n"
	tests := []struct {
		name  string
		build string
		want  []string
	}{
		{name: "CREATE INDEX", build: "CREATE INDEX ux ON c (a);\n", want: []string{"ux(a)"}},
		{name: "CREATE UNIQUE INDEX", build: "CREATE UNIQUE INDEX ux ON c (a);\n", want: []string{"ux(a)"}},
		{name: "CREATE INDEX over the first characters", build: "CREATE INDEX ux ON c (a(3));\n", want: []string{"fk(a)", "ux(a)"}},
		{name: "MODIFY to UNIQUE", build: "ALTER TABLE c MODIFY a varchar(20) UNIQUE;\n"},
		{name: "MODIFY to PRIMARY KEY", build: "ALTER TABLE c DROP PRIMARY KEY, MODIFY a varchar(20) PRIMARY KEY;\n"},
		{name: "ADD PRIMARY KEY", build: "ALTER TABLE c DROP PRIMARY KEY, ADD PRIMARY KEY (a);\n"},
		{name: "ADD PRIMARY KEY over the first characters", build: "ALTER TABLE c DROP PRIMARY KEY, ADD PRIMARY KEY (a(3));\n", want: []string{"fk(a)"}},
	}
	for _, dialect := range mysqlFamily {
		for _, test := range tests {
			for _, script := range []string{test.build + drop, drop + test.build} {
				t.Run(dialect+"/"+test.name+"/"+script[:12], func(t *testing.T) {
					c := qt.New(t)

					database, _, err := sqlschema.Read([]byte("CREATE TABLE p (a varchar(20) PRIMARY KEY);\n"+
						"CREATE TABLE c (id int PRIMARY KEY, a varchar(20), CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(a));\n"+script), dialect)

					c.Assert(err, qt.IsNil)
					c.Assert(keysOf(database, "c"), qt.DeepEquals, test.want)
				})
			}
		}
	}
}

// TestRead_KeyIndexLosesADroppedColumn_HappyPath drops a column of the index
// that a dropped foreign key left. The server takes the column out of the index,
// and an index with no column left is gone. Every row was read back from MariaDB
// 12.3.3 and MySQL 26.10.0.
func TestRead_KeyIndexLosesADroppedColumn_HappyPath(t *testing.T) {
	const (
		one     = "CREATE TABLE c (id int PRIMARY KEY, A int, b int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n"
		two     = "CREATE TABLE c (id int PRIMARY KEY, a int, b int, CONSTRAINT fk FOREIGN KEY (a, b) REFERENCES p(x, y));\n"
		dropKey = "ALTER TABLE c DROP FOREIGN KEY fk;\n"
	)
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "the only column", sql: one + dropKey + "ALTER TABLE c DROP COLUMN a;"},
		{name: "the only column with the key", sql: one + "ALTER TABLE c DROP FOREIGN KEY fk, DROP COLUMN a;"},
		{name: "the first column", sql: two + dropKey + "ALTER TABLE c DROP COLUMN a;", want: []string{"fk(b)"}},
		{name: "the last column", sql: two + dropKey + "ALTER TABLE c DROP COLUMN b;", want: []string{"fk(a)"}},
		{name: "every column", sql: two + dropKey + "ALTER TABLE c DROP COLUMN b;\nALTER TABLE c DROP COLUMN a;"},
		{
			name: "an index then takes its place", sql: two + dropKey + "ALTER TABLE c DROP COLUMN a;\nCREATE INDEX ix ON c (b);",
			want: []string{"ix(b)"},
		},
	}
	for _, dialect := range mysqlFamily {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				database, _, err := sqlschema.Read([]byte(keyIndexParents+test.sql), dialect)

				c.Assert(err, qt.IsNil)
				c.Assert(keysOf(database, "c"), qt.DeepEquals, test.want)
			})
		}
	}
}

// TestRead_KeyIndexThatLostAColumnMeetsAnother_HappyPath drops the first column
// of the index `fab (a, b)` that a dropped key left, beside another index that
// begins with b. Of two indexes the server built it keeps the longer one, or the
// later of two equal ones, and an index the file declares stays. Every row was
// read back from MySQL 26.10.0 and MariaDB 12.3.3.
func TestRead_KeyIndexThatLostAColumnMeetsAnother_HappyPath(t *testing.T) {
	const (
		fab  = "CONSTRAINT fab FOREIGN KEY (a, b) REFERENCES p(x, y)"
		drop = "ALTER TABLE c DROP FOREIGN KEY fab;\nALTER TABLE c DROP COLUMN a;"
	)
	tests := []struct {
		name, dialect string
		elements      string
		want          []string
	}{
		{name: "an earlier key's index", dialect: platform.MySQL, elements: "FOREIGN KEY ixb (b) REFERENCES p(id), " + fab, want: []string{"fab(b)"}},
		{name: "a later key's index", dialect: platform.MySQL, elements: fab + ", FOREIGN KEY ixb (b) REFERENCES p(id)", want: []string{"ixb(b)"}},
		{name: "a longer index", dialect: platform.MySQL, elements: "FOREIGN KEY ixb (b, z) REFERENCES p(x, y), " + fab, want: []string{"ixb(b,z)"}},
		{name: "an earlier key's index", dialect: platform.MariaDB, elements: "CONSTRAINT f1 FOREIGN KEY (b) REFERENCES p(id), " + fab, want: []string{"fab(b)"}},
		// The comparison knows the index of a key the file holds by the key.
		{name: "a later key's index", dialect: platform.MariaDB, elements: fab + ", CONSTRAINT f1 FOREIGN KEY (b) REFERENCES p(id)"},
		{name: "a declared index", dialect: platform.MySQL, elements: "KEY kb (b), " + fab, want: []string{"kb(b)"}},
		{name: "a declared index", dialect: platform.MariaDB, elements: "KEY kb (b), " + fab, want: []string{"kb(b)"}},
		{name: "a UNIQUE", dialect: platform.MySQL, elements: "UNIQUE KEY ub (b), " + fab, want: []string{"ub(b)"}},
		// MySQL does not let a descending part stand in for an ascending one.
		{name: "a descending index", dialect: platform.MySQL, elements: "KEY kb (b DESC), " + fab, want: []string{"fab(b)", "kb(b)"}},
		{name: "a descending index", dialect: platform.MariaDB, elements: "KEY kb (b DESC), " + fab, want: []string{"kb(b)"}},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(keyIndexParents+
				"CREATE TABLE c (id int PRIMARY KEY, a int, b int, z int, "+test.elements+");\n"+drop), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(keysOf(database, "c"), qt.DeepEquals, test.want)
		})
	}
}

// columnWithForeignKey is the name of the last column that carries a foreign
// key of its own, or "".
func columnWithForeignKey(database schemamodel.Database) string {
	name := ""
	for _, field := range database.Fields {
		if field.Foreign != "" {
			name = field.Name
		}
	}
	return name
}

// TestRead_DropColumnWithItsOwnForeignKey_FailurePath refuses DROP COLUMN where
// the server does. MariaDB 10.11.20 and 12.3.3 answer ERROR 1553, `Cannot drop
// index 'a': needed in a foreign key constraint`, and SQL Server 2022 answers
// Msg 5074, `The object 'fk' is dependent on column 'a'`.
func TestRead_DropColumnWithItsOwnForeignKey_FailurePath(t *testing.T) {
	tests := []struct {
		dialect string
		sql     string
		wantErr string
	}{
		{
			dialect: platform.MariaDB, sql: "CREATE TABLE c (id int PRIMARY KEY, a int REFERENCES p(id));\nALTER TABLE c DROP COLUMN a;",
			wantErr: `line 3, column 1: ALTER TABLE c DROP COLUMN a: foreign key constraint c_ibfk_1 still refers to the column`,
		},
		{
			dialect: platform.SQLServer, sql: "CREATE TABLE c (id int PRIMARY KEY, a int CONSTRAINT fk REFERENCES p(id));\nALTER TABLE c DROP COLUMN a;",
			wantErr: `line 3, column 1: ALTER TABLE c DROP COLUMN a: foreign key constraint fk still refers to the column`,
		},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte("CREATE TABLE p (id int PRIMARY KEY);\n"+test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Tables, qt.HasLen, 0)
		})
	}
}

// TestRead_DropColumnWithItsOwnForeignKey_HappyPath drops the column where the
// key goes with it, and where an earlier statement dropped the key.
func TestRead_DropColumnWithItsOwnForeignKey_HappyPath(t *testing.T) {
	const keyed = "CREATE TABLE p (id int PRIMARY KEY);\nCREATE TABLE c (id int PRIMARY KEY, a int CONSTRAINT fk REFERENCES p(id));\n"
	tests := []struct{ dialect, sql string }{
		{dialect: platform.Postgres, sql: "ALTER TABLE c DROP COLUMN a;"},
		{dialect: platform.SQLite, sql: "ALTER TABLE c DROP COLUMN a;"},
		{dialect: platform.SQLServer, sql: "ALTER TABLE c DROP CONSTRAINT fk;\nALTER TABLE c DROP COLUMN a;"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(keyed+test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Fields, qt.HasLen, 2)
			c.Assert(columnWithForeignKey(database), qt.Equals, "")
		})
	}
}

// TestRead_DropIndexWithItsForeignKey_HappyPath drops the last index under a
// foreign key together with the key. MariaDB 12.3.3 and 10.11 and MySQL 26.10.0
// accept it in either order: they ask about the table the whole statement leaves.
func TestRead_DropIndexWithItsForeignKey_HappyPath(t *testing.T) {
	const onColumn = "CREATE TABLE c (id int PRIMARY KEY, a int, b int REFERENCES p(id));\nCREATE INDEX i4 ON c (b);\n"
	const onTable = "CREATE TABLE c (id int PRIMARY KEY, a int, b int, CONSTRAINT fk FOREIGN KEY (b) REFERENCES p(id));\nCREATE INDEX i4 ON c (b);\n"
	tests := []struct{ name, dialect, sql string }{
		{name: "a column's key", dialect: platform.MariaDB, sql: onColumn + "ALTER TABLE c DROP KEY i4, DROP CONSTRAINT c_ibfk_1;"},
		{name: "a column's key, the key first", dialect: platform.MariaDB, sql: onColumn + "ALTER TABLE c DROP CONSTRAINT c_ibfk_1, DROP KEY i4;"},
		{name: "a table's key", dialect: platform.MariaDB, sql: onTable + "ALTER TABLE c DROP KEY i4, DROP CONSTRAINT fk;"},
		{name: "a table's key", dialect: platform.MySQL, sql: onTable + "ALTER TABLE c DROP KEY i4, DROP FOREIGN KEY fk;"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(keyIndexParents+test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(keysOf(database, "c"), qt.HasLen, 0)
			c.Assert(columnWithForeignKey(database), qt.Equals, "")
			c.Assert(foreignKeyNames(database), qt.HasLen, 0)
		})
	}
}

// TestRead_DropForeignKeyInAnotherCase_HappyPath drops a foreign key by its name
// in other letter case, and then its column, which the servers keep for the key.
// MySQL 26.10.0, MariaDB 12.3.3 and SQL Server 2022 accept every script.
func TestRead_DropForeignKeyInAnotherCase_HappyPath(t *testing.T) {
	const (
		onColumn = "CREATE TABLE c (id int PRIMARY KEY, a int CONSTRAINT fk REFERENCES p(id));\n"
		onTable  = "CREATE TABLE c (id int PRIMARY KEY, a int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id));\n"
	)
	tests := []struct{ name, dialect, sql string }{
		{name: "DROP FOREIGN KEY", dialect: platform.MySQL, sql: onTable + "ALTER TABLE c DROP FOREIGN KEY FK;"},
		{name: "DROP CONSTRAINT", dialect: platform.MySQL, sql: onTable + "ALTER TABLE c DROP CONSTRAINT Fk;"},
		{name: "DROP FOREIGN KEY", dialect: platform.MariaDB, sql: onColumn + "ALTER TABLE c DROP FOREIGN KEY FK;"},
		{name: "DROP FOREIGN KEY IF EXISTS", dialect: platform.MariaDB, sql: onColumn + "ALTER TABLE c DROP FOREIGN KEY IF EXISTS FK;"},
		{name: "DROP CONSTRAINT IF EXISTS", dialect: platform.MariaDB, sql: onTable + "ALTER TABLE c DROP CONSTRAINT IF EXISTS FK;"},
		{name: "DROP CONSTRAINT", dialect: platform.SQLServer, sql: onColumn + "ALTER TABLE c DROP CONSTRAINT FK;"},
		{name: "DROP CONSTRAINT IF EXISTS", dialect: platform.SQLServer, sql: onColumn + "ALTER TABLE c DROP CONSTRAINT IF EXISTS FK;"},
		{name: "DROP CONSTRAINT IF EXISTS of a table's key", dialect: platform.SQLServer, sql: onTable + "ALTER TABLE c DROP CONSTRAINT IF EXISTS FK;"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte("CREATE TABLE p (id int PRIMARY KEY);\n"+test.sql+"\nALTER TABLE c DROP COLUMN a;"), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(columnWithForeignKey(database), qt.Equals, "")
			c.Assert(database.Fields, qt.HasLen, 2)
			c.Assert(foreignKeyNames(database), qt.HasLen, 0)
		})
	}
}

// TestRead_DropForeignKeyInAnotherCase_FailurePath names a key that PostgreSQL
// does not find: a quoted name keeps its case there.
func TestRead_DropForeignKeyInAnotherCase_FailurePath(t *testing.T) {
	c := qt.New(t)

	_, _, err := sqlschema.Read([]byte("CREATE TABLE p (id int PRIMARY KEY);\n"+
		"CREATE TABLE c (id int PRIMARY KEY, a int CONSTRAINT fk REFERENCES p(id));\n"+
		"ALTER TABLE c DROP CONSTRAINT \"FK\";"), platform.Postgres)

	c.Assert(err, qt.ErrorMatches, `line 3, column 1: ALTER TABLE c DROP CONSTRAINT "FK" names a constraint this schema does not declare by that name`)
}

// foreignKeyNames is the names of the foreign keys the model declares on tables.
func foreignKeyNames(database schemamodel.Database) []string {
	var names []string
	for _, constraint := range database.Constraints {
		if constraint.Type == "FOREIGN KEY" {
			names = append(names, constraint.Name)
		}
	}
	return names
}

// TestRead_ForeignKeyClauseIndexIsTheKeys covers stokaro/ptah#3766. The index a
// MySQL `FOREIGN KEY name (columns)` clause names is the one the server builds
// for the key, so it follows the key's rule rather than a declaration's: it is
// not built where another index covers the key, and it gives way to an index
// that begins with its columns. On MariaDB the clause names the key, whose
// index is the comparison's to recognize. Measured on MySQL 8.4.11 and 26.7.0
// and MariaDB 11.8.9 and 12.3.3.
func TestRead_ForeignKeyClauseIndexIsTheKeys(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		mysql   []string
		mariadb []string
	}{
		{
			name: "an added UNIQUE takes the place and the name",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, FOREIGN KEY idx (a) REFERENCES p(id));\n" +
				"ALTER TABLE c ADD UNIQUE (a);",
			mysql: []string{"a(a)"}, mariadb: []string{"a(a)"},
		},
		{
			name: "ALTER TABLE adds the key, then a UNIQUE",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int);\n" +
				"ALTER TABLE c ADD FOREIGN KEY idx (a) REFERENCES p(id);\n" +
				"ALTER TABLE c ADD UNIQUE (a);",
			mysql: []string{"a(a)"}, mariadb: []string{"a(a)"},
		},
		{
			name: "a named index over the same columns",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, FOREIGN KEY idx (a) REFERENCES p(id));\n" +
				"ALTER TABLE c ADD KEY idx2 (a);",
			mysql: []string{"idx2(a)"}, mariadb: []string{"idx2(a)"},
		},
		{
			name: "an index that begins with its columns",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, FOREIGN KEY idx (a) REFERENCES p(id));\n" +
				"ALTER TABLE c ADD KEY kab (a, b);",
			mysql: []string{"kab(a,b)"}, mariadb: []string{"kab(a,b)"},
		},
		{
			name:  "an index the body declares covers the key",
			sql:   "CREATE TABLE c (id int PRIMARY KEY, a int, b int, KEY k (a), FOREIGN KEY idx (a) REFERENCES p(id));",
			mysql: []string{"k(a)"}, mariadb: []string{"k(a)"},
		},
		{
			name:  "an index the body declares later begins with its columns",
			sql:   "CREATE TABLE c (id int PRIMARY KEY, a int, b int, FOREIGN KEY idx (a) REFERENCES p(id), KEY k (a, b));",
			mysql: []string{"k(a,b)"}, mariadb: []string{"k(a,b)"},
		},
		{
			name: "a longer key's index takes its place",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, " +
				"FOREIGN KEY idx (a) REFERENCES p(id), FOREIGN KEY (a, b) REFERENCES p(x, y));",
			mysql: nil, mariadb: nil,
		},
		{
			name: "an index over fewer columns does not replace it",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, FOREIGN KEY idx (a, b) REFERENCES p(x, y));\n" +
				"ALTER TABLE c ADD KEY (a);",
			mysql: []string{"a(a)", "idx(a,b)"}, mariadb: []string{"a(a)"},
		},
		{
			name: "an index the author declared does not give way",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, KEY idx (a), FOREIGN KEY (a) REFERENCES p(id));\n" +
				"ALTER TABLE c ADD UNIQUE (a);",
			mysql: []string{"a(a)", "idx(a)"}, mariadb: []string{"a(a)", "idx(a)"},
		},
	}
	for _, test := range tests {
		t.Run("mysql/"+test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(keyIndexParents+test.sql), platform.MySQL)

			c.Assert(err, qt.IsNil)
			c.Assert(keysOf(database, "c"), qt.DeepEquals, test.mysql)
		})
		t.Run("mariadb/"+test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(keyIndexParents+test.sql), platform.MariaDB)

			c.Assert(err, qt.IsNil)
			c.Assert(keysOf(database, "c"), qt.DeepEquals, test.mariadb)
		})
	}
}

// TestRead_KeyIndexesNameTheIndexesAfterThem names an unnamed index against
// the indexes the server actually builds for the body's keys: none for a key a
// longer key's index or an identical later key's index covers. Measured on
// MySQL 8.4.11 and 26.7.0 and MariaDB 11.8.9 and 12.3.3.
func TestRead_KeyIndexesNameTheIndexesAfterThem(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "a longer key's index takes the column's name",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, FOREIGN KEY (a) REFERENCES p(id), " +
				"FOREIGN KEY (a, b) REFERENCES p(x, y), KEY (a DESC));",
			want: []string{"a_2(a)"},
		},
		{
			name: "an identical later key builds the index",
			sql: "CREATE TABLE c (id int PRIMARY KEY, a int, b int, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(id), " +
				"CONSTRAINT fk2 FOREIGN KEY (a) REFERENCES p(id), KEY (a DESC));",
			want: []string{"a(a)"},
		},
	}
	for _, dialect := range mysqlFamily {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				database, _, err := sqlschema.Read([]byte(keyIndexParents+test.sql), dialect)

				c.Assert(err, qt.IsNil)
				c.Assert(keysOf(database, "c"), qt.DeepEquals, test.want)
			})
		}
	}
}

// TestReadOnto_KeyIndexOutlivesItsKeyAcrossFiles drops, in a later file of a
// document, a key an earlier file created: the document carries the index the
// server built for it from one file to the next.
func TestReadOnto_KeyIndexOutlivesItsKeyAcrossFiles(t *testing.T) {
	for _, dialect := range mysqlFamily {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			var earlier schemamodel.Database
			document := sqlschema.NewDocument(&earlier)
			first, _, err := sqlschema.ReadOnto([]byte(keyIndexParents+
				"CREATE TABLE c (id int PRIMARY KEY, a int, FOREIGN KEY (a) REFERENCES p(id));"), dialect, document)
			c.Assert(err, qt.IsNil)
			earlier = first

			later, _, err := sqlschema.ReadOnto([]byte("ALTER TABLE c DROP FOREIGN KEY c_ibfk_1;"), dialect, document)

			c.Assert(err, qt.IsNil)
			c.Assert(keysOf(later, "c"), qt.DeepEquals, []string{"a(a)"})
		})
	}
}
