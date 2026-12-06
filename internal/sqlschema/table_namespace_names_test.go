package sqlschema_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// readFolded reads sql as one file of dialect with the built-in owners, as a
// command reads it, on a connection that read folding.
func readFolded(c *qt.C, dialect, sql string, folding catalog.NameFolding) (schemamodel.Database, error) {
	c.Helper()
	database, _, err := sqlschema.ReadWith(context.Background(), []byte(sql), dialect, nil, sqlschema.Options{
		Owners:      builtintest.Runtime().SQL(),
		NameFolding: folding,
	})
	return database, err
}

// relationNames lists the tables, views, materialized views and sequences of
// database, each with its kind.
func relationNames(database schemamodel.Database) []string {
	var names []string
	for _, table := range database.Tables {
		names = append(names, "table "+table.Name)
	}
	for _, view := range database.Views {
		names = append(names, "view "+view.Name)
	}
	for _, view := range database.MaterializedViews {
		names = append(names, "materialized view "+view.Name)
	}
	for _, sequence := range database.Sequences {
		names = append(names, "sequence "+sequence.Name)
	}
	return names
}

// TestReadTableNamespaceCase_FailurePath holds the names each server takes for
// a name of its tables' namespace already in use, though the file writes them
// in another case: measured on SQLite 3.54 ("there is already a table named
// T", "already exists"), Oracle Free 23.26 (ORA-00955), SQL Server 2025 under
// SQL_Latin1_General_CP1_CI_AS and Latin1_General_CS_AS alike (Msg 2714 for
// a trailing space) and MySQL 26.10 under lower_case_table_names 1 (Error
// 1050).
func TestReadTableNamespaceCase_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		folding catalog.NameFolding
		sql     string
		want    string
	}{
		{
			name:    "sqlite: an index named like a table in another case",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE INDEX T ON t (a);",
			want:    `.*index "T" in schema "main" takes the name of table "t".*`,
		},
		{
			name:    "sqlite: a view named like a table in another case",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE VIEW T AS SELECT 1 AS x;",
			want:    `.*view "T" in schema "main" takes the name of table "t".*`,
		},
		{
			name:    "oracle: a quoted upper-case view named like an unquoted table",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE t (id NUMBER(10));\nCREATE VIEW \"T\" AS SELECT 1 AS x FROM dual;",
			want:    `.*view "T" in the default schema takes the name of table "t".*`,
		},
		{
			name:    "sqlserver: a name with a trailing space",
			dialect: platform.SQLServer,
			sql:     "CREATE TABLE [t ] (id INT);\nCREATE VIEW t AS SELECT 1 AS x;",
			want:    `.*view "t" in schema "dbo" takes the name of table "t ".*`,
		},
		{
			name:    "mysql on a folding server: a view named like a table in another case",
			dialect: platform.MySQL,
			folding: catalog.NameFoldingFolds,
			sql:     "CREATE TABLE t (id INT);\nCREATE VIEW T AS SELECT 1 AS x;",
			want:    `.*view "T" in the default schema takes the name of table "t".*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := readFolded(c, test.dialect, test.sql, test.folding)

			c.Assert(err, qt.ErrorIs, sqlschema.ErrNameInUse)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(database.Tables, qt.HasLen, 0)
		})
	}
}

// TestReadTableNamespaceCase_HappyPath holds the names the same servers keep
// apart, and the read keeps both objects; each measured: SQLite folds ASCII letters only, Oracle compares the
// name it stores, an unquoted one in upper case, SQL Server's default collation
// keeps accents, and with no collation read SQL Server keeps two cases apart,
// as Latin1_General_CS_AS does (stokaro/ptah#7107), and MySQL under
// lower_case_table_names 0, MariaDB and
// ClickHouse compare names exactly. A table and an index of one name in two
// cases are accepted on MySQL, whose index names are per table.
func TestReadTableNamespaceCase_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		folding catalog.NameFolding
		sql     string
		want    int
	}{
		{
			name:    "sqlite: a non-ASCII letter in another case",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE ä (a INTEGER);\nCREATE TABLE Ä (a INTEGER);",
			want:    2,
		},
		{
			name:    "oracle: an unquoted table and a quoted lower-case view",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE t (id NUMBER(10));\nCREATE VIEW \"t\" AS SELECT 1 AS x FROM dual;",
			want:    2,
		},
		{
			name:    "oracle: two quoted names in two cases",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE \"ab\" (id NUMBER(10));\nCREATE VIEW \"Ab\" AS SELECT 1 AS x FROM dual;",
			want:    2,
		},
		{
			name:    "oracle: two quoted names that are not plain identifiers",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE \"a b\" (id NUMBER(10));\nCREATE VIEW \"A B\" AS SELECT 1 AS x FROM dual;",
			want:    2,
		},
		{
			name:    "oracle: two quoted names with a leading underscore",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE \"_a\" (x NUMBER(10));\nCREATE VIEW \"_A\" AS SELECT 1 AS x FROM dual;",
			want:    2,
		},
		{
			name:    "oracle: the keyword Comment quoted in two cases",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE \"Comment\" (x NUMBER(10));\nCREATE TABLE \"COMMENT\" (y NUMBER(10));",
			want:    2,
		},
		{
			name:    "oracle: the keyword Level quoted in two cases",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE \"Level\" (x NUMBER(10));\nCREATE VIEW \"LEVEL\" AS SELECT 1 AS x FROM dual;",
			want:    2,
		},
		{
			name:    "oracle: the keyword Size quoted in two cases",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE \"Size\" (x NUMBER(10));\nCREATE SEQUENCE \"SIZE\";",
			want:    2,
		},
		{
			name:    "oracle: the keyword Table quoted in two cases",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE \"Table\" (x NUMBER(10));\nCREATE VIEW \"TABLE\" AS SELECT 1 AS x FROM dual;",
			want:    2,
		},
		{
			name:    "sqlserver: a name with an accent beside one without",
			dialect: platform.SQLServer,
			sql:     "CREATE TABLE cafe (id INT);\nCREATE VIEW café AS SELECT 1 AS x;",
			want:    2,
		},
		{
			name:    "sqlserver with the collation unknown: a view named like a table in another case",
			dialect: platform.SQLServer,
			sql:     "CREATE TABLE t (id INT);\nCREATE VIEW T AS SELECT 1 AS x;",
			want:    2,
		},
		{
			name:    "sqlserver with the collation unknown: a sequence named like a table in another case",
			dialect: platform.SQLServer,
			sql:     "CREATE TABLE t (id INT);\nCREATE SEQUENCE T;",
			want:    2,
		},
		{
			name:    "sqlserver with the collation unknown: a non-ASCII letter in another case",
			dialect: platform.SQLServer,
			sql:     "CREATE TABLE ä (id INT);\nCREATE VIEW Ä AS SELECT 1 AS x;",
			want:    2,
		},
		{
			name:    "sqlserver with the collation unknown: a schema written in another case",
			dialect: platform.SQLServer,
			sql:     "CREATE TABLE dbo.t (id INT);\nCREATE VIEW DBO.t AS SELECT 1 AS x;",
			want:    2,
		},
		{
			name:    "mysql with folding unknown",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (id INT);\nCREATE VIEW T AS SELECT 1 AS x;",
			want:    2,
		},
		{
			name:    "mysql on a server that keeps names apart",
			dialect: platform.MySQL,
			folding: catalog.NameFoldingExact,
			sql:     "CREATE TABLE t (id INT);\nCREATE VIEW T AS SELECT 1 AS x;",
			want:    2,
		},
		{
			name:    "mysql on a server that folds names: a pair outside ASCII",
			dialect: platform.MySQL,
			folding: catalog.NameFoldingFolds,
			sql:     "CREATE TABLE ა (id INT);\nCREATE VIEW Ა AS SELECT 1 AS x;",
			want:    2,
		},
		{
			name:    "mariadb",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE t (id INT);\nCREATE VIEW T AS SELECT 1 AS x;",
			want:    2,
		},
		{
			name:    "clickhouse",
			dialect: platform.ClickHouse,
			sql:     "CREATE TABLE t (id Int32) ENGINE = Memory;\nCREATE VIEW T AS SELECT 1 AS x;",
			want:    2,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := readFolded(c, test.dialect, test.sql, test.folding)

			c.Assert(err, qt.IsNil)
			c.Assert(relationNames(database), qt.HasLen, test.want)
		})
	}
}

// TestReadGuardedOverAnotherKind_HappyPath holds a CREATE ... IF NOT EXISTS
// whose name an object of another kind of the tables' namespace holds. Each
// server skips the statement and keeps the first object: MySQL 26.10 and
// MariaDB 12.3 answer Note 1050, Oracle Free 23.26, ClickHouse 26.11 and SQLite
// 3.54 answer nothing. Read as two objects, the plan created the first and then
// failed on the second.
func TestReadGuardedOverAnotherKind_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name:    "mysql: a table after a view",
			dialect: platform.MySQL,
			sql:     "CREATE VIEW t AS SELECT 1 AS x;\nCREATE TABLE IF NOT EXISTS t (id INT);",
			want:    []string{"view t"},
		},
		{
			name:    "mariadb: a sequence after a table",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE s (id INT);\nCREATE SEQUENCE IF NOT EXISTS s;",
			want:    []string{"table s"},
		},
		{
			name:    "mariadb: a table after a sequence",
			dialect: platform.MariaDB,
			sql:     "CREATE SEQUENCE s;\nCREATE TABLE IF NOT EXISTS s (id INT);",
			want:    []string{"sequence s"},
		},
		{
			name:    "mariadb: a sequence after a view",
			dialect: platform.MariaDB,
			sql:     "CREATE VIEW v AS SELECT 1 AS x;\nCREATE SEQUENCE IF NOT EXISTS v;",
			want:    []string{"view v"},
		},
		{
			name:    "oracle: a table after a view",
			dialect: platform.Oracle,
			sql:     "CREATE VIEW v AS SELECT 1 AS x FROM dual;\nCREATE TABLE IF NOT EXISTS v (id NUMBER(10));",
			want:    []string{"view v"},
		},
		{
			name:    "oracle: a table after a table in another case",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE t (id NUMBER(10));\nCREATE TABLE IF NOT EXISTS \"T\" (y NUMBER(10));",
			want:    []string{"table t"},
		},
		{
			name:    "clickhouse: a table after a view",
			dialect: platform.ClickHouse,
			sql:     "CREATE VIEW v AS SELECT 1 AS x;\nCREATE TABLE IF NOT EXISTS v (id Int32) ENGINE = MergeTree ORDER BY id;",
			want:    []string{"view v"},
		},
		{
			name:    "clickhouse: a materialized view after a table",
			dialect: platform.ClickHouse,
			sql: "CREATE TABLE t (id Int32) ENGINE = MergeTree ORDER BY id;\n" +
				"CREATE MATERIALIZED VIEW IF NOT EXISTS t ENGINE = MergeTree ORDER BY tuple() AS SELECT 1 AS x;",
			want: []string{"table t"},
		},
		{
			name:    "sqlite: a table after a view",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE a (x INTEGER);\nCREATE VIEW v1 AS SELECT 1 AS x;\nCREATE TABLE IF NOT EXISTS v1 (x INTEGER);",
			want:    []string{"table a", "view v1"},
		},
		{
			name:    "sqlite: a table after a table in another case",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE t (a INTEGER);\nCREATE TABLE IF NOT EXISTS T (b INTEGER);",
			want:    []string{"table t"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := readFolded(c, test.dialect, test.sql, catalog.NameFoldingUnknown)

			c.Assert(err, qt.IsNil)
			c.Assert(relationNames(database), qt.DeepEquals, test.want)
		})
	}
}

// TestReadGuardedBesideAnotherName_HappyPath holds a CREATE ... IF NOT EXISTS
// whose name the server keeps apart from an earlier object's, which the server
// creates. Oracle Free 23.26 keeps each quoted pair below apart, and MySQL
// 26.10 under lower_case_table_names 1 keeps ა (U+10D0) and Ა (U+1C90) apart.
// Taken for one name, the second object is skipped, and a plan over a database
// holding both drops it.
func TestReadGuardedBesideAnotherName_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		folding catalog.NameFolding
		sql     string
		want    []string
	}{
		{
			name:    "oracle: a table after a view, the keyword Comment in another case",
			dialect: platform.Oracle,
			sql:     "CREATE VIEW \"Comment\" AS SELECT 1 AS x FROM dual;\nCREATE TABLE IF NOT EXISTS \"COMMENT\" (y NUMBER(10));",
			want:    []string{"table COMMENT", "view Comment"},
		},
		{
			name:    "oracle: a table after a view, a leading underscore in another case",
			dialect: platform.Oracle,
			sql:     "CREATE VIEW \"_a\" AS SELECT 1 AS x FROM dual;\nCREATE TABLE IF NOT EXISTS \"_A\" (y NUMBER(10));",
			want:    []string{"table _A", "view _a"},
		},
		{
			name:    "oracle: a table after a sequence, the keyword Level in another case",
			dialect: platform.Oracle,
			sql:     "CREATE SEQUENCE \"Level\";\nCREATE TABLE IF NOT EXISTS \"LEVEL\" (y NUMBER(10));",
			want:    []string{"table LEVEL", "sequence Level"},
		},
		{
			name:    "oracle: a sequence after a table, the keyword Size in another case",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE \"Size\" (x NUMBER(10));\nCREATE SEQUENCE IF NOT EXISTS \"SIZE\";",
			want:    []string{"table Size", "sequence SIZE"},
		},
		{
			name:    "oracle: a table after a table, a space in another case",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE \"a b\" (x NUMBER(10));\nCREATE TABLE IF NOT EXISTS \"A B\" (y NUMBER(10));",
			want:    []string{"table A B", "table a b"},
		},
		{
			name:    "oracle: a table after a table, the keyword Table in another case",
			dialect: platform.Oracle,
			sql:     "CREATE TABLE \"Table\" (x NUMBER(10));\nCREATE TABLE IF NOT EXISTS \"TABLE\" (y NUMBER(10));",
			want:    []string{"table TABLE", "table Table"},
		},
		{
			name:    "mysql on a server that folds names: a table after a view outside ASCII",
			dialect: platform.MySQL,
			folding: catalog.NameFoldingFolds,
			sql:     "CREATE VIEW Ა AS SELECT 1 AS x;\nCREATE TABLE IF NOT EXISTS ა (id INT);",
			want:    []string{"table ა", "view Ა"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := readFolded(c, test.dialect, test.sql, test.folding)

			c.Assert(err, qt.IsNil)
			c.Assert(relationNames(database), qt.DeepEquals, test.want)
		})
	}
}

// TestReadSQLiteGuardedIndex_FailurePath holds what SQLite 3.54 refuses under
// IF NOT EXISTS: it keeps tables and views in one hash and indexes in another,
// refuses a name the other hash holds, guarded or not, and skips only over an
// object of the statement's own hash. `CREATE TABLE IF NOT EXISTS i1` after an
// index i1 answers "there is already an index named i1", and `CREATE INDEX IF
// NOT EXISTS v1` after a view v1 "there is already a table named v1".
func TestReadSQLiteGuardedIndex_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "a guarded table named like an index",
			sql:  "CREATE TABLE a (x INTEGER);\nCREATE INDEX i1 ON a (x);\nCREATE TABLE IF NOT EXISTS i1 (x INTEGER);",
			want: `.*table "i1" in schema "main" takes the name of index "i1", and the server refuses the second declaration`,
		},
		{
			name: "a guarded index named like a view",
			sql:  "CREATE TABLE a (x INTEGER);\nCREATE VIEW v1 AS SELECT 1 AS x;\nCREATE INDEX IF NOT EXISTS v1 ON a (x);",
			want: `.*index "v1" in schema "main" takes the name of view "v1", and the server refuses the second declaration`,
		},
		{
			name: "a guarded index named like a table",
			sql:  "CREATE TABLE a (x INTEGER);\nCREATE INDEX IF NOT EXISTS a ON a (x);",
			want: `.*index "a" in schema "main" takes the name of table "a", and the server refuses the second declaration`,
		},
		{
			name: "a guarded table named like an index in another case",
			sql:  "CREATE TABLE a (x INTEGER);\nCREATE INDEX i1 ON a (x);\nCREATE TABLE IF NOT EXISTS I1 (x INTEGER);",
			want: `.*table "I1" in schema "main" takes the name of index "i1", and the server refuses the second declaration`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := readFolded(c, platform.SQLite, test.sql, catalog.NameFoldingUnknown)

			c.Assert(err, qt.ErrorIs, sqlschema.ErrNameInUse)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(database.Tables, qt.HasLen, 0)
		})
	}
}

// TestReadSQLiteGuardedIndex_HappyPath holds the guarded statements SQLite
// 3.54 skips: an index over an index, in any case, and a table over a table.
func TestReadSQLiteGuardedIndex_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		indexes int
	}{
		{
			name:    "an index after an index",
			sql:     "CREATE TABLE a (x INTEGER);\nCREATE INDEX i1 ON a (x);\nCREATE INDEX IF NOT EXISTS i1 ON a (x);",
			indexes: 1,
		},
		{
			name:    "an index after an index in another case",
			sql:     "CREATE TABLE a (x INTEGER);\nCREATE INDEX i1 ON a (x);\nCREATE INDEX IF NOT EXISTS I1 ON a (x);",
			indexes: 1,
		},
		{
			name:    "a table after a table",
			sql:     "CREATE TABLE a (x INTEGER);\nCREATE TABLE IF NOT EXISTS a (y INTEGER);",
			indexes: 0,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := readFolded(c, platform.SQLite, test.sql, catalog.NameFoldingUnknown)

			c.Assert(err, qt.IsNil)
			c.Assert(relationNames(database), qt.DeepEquals, []string{"table a"})
			c.Assert(database.Indexes, qt.HasLen, test.indexes)
		})
	}
}

// TestReadClickHouseReplacedTable_HappyPath holds a ClickHouse CREATE OR
// REPLACE VIEW whose name a table or a materialized view holds. Measured on
// ClickHouse 26.11.9.22, the server replaces the object: system.tables holds
// the view alone, and the table and its rows are in system.dropped_tables. The
// model holds the view and nothing of the table, so a plan drops the table in
// a statement of its own.
func TestReadClickHouseReplacedTable_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "a table",
			sql:  "CREATE TABLE r1 (id Int32) ENGINE = MergeTree ORDER BY id;\nCREATE OR REPLACE VIEW r1 AS SELECT 1 AS x;",
			want: []string{"view r1"},
		},
		{
			name: "a table in another database",
			sql:  "CREATE TABLE app.r1 (id Int32) ENGINE = MergeTree ORDER BY id;\nCREATE OR REPLACE VIEW app.r1 AS SELECT 1 AS x;",
			want: []string{"view app.r1"},
		},
		{
			name: "a materialized view",
			sql: "CREATE TABLE src (id Int32) ENGINE = MergeTree ORDER BY id;\n" +
				"CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY tuple() AS SELECT id FROM src;\n" +
				"CREATE OR REPLACE VIEW mv AS SELECT 1 AS x;",
			want: []string{"table src", "view mv"},
		},
		{
			name: "a view, replaced in place",
			sql:  "CREATE VIEW v AS SELECT 1 AS x;\nCREATE OR REPLACE VIEW v AS SELECT 2 AS y;",
			want: []string{"view v"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := readFolded(c, platform.ClickHouse, test.sql, catalog.NameFoldingUnknown)

			c.Assert(err, qt.IsNil)
			c.Assert(relationNames(database), qt.DeepEquals, test.want)
			c.Assert(database.Fields, qt.HasLen, len(database.Tables))
		})
	}
}

// TestReadClickHouseReplacedTable_FailurePath holds a table created under the
// name of the view that replaced a table. ClickHouse 26.11 answers
// TABLE_ALREADY_EXISTS: the name is the view's.
func TestReadClickHouseReplacedTable_FailurePath(t *testing.T) {
	c := qt.New(t)

	database, err := readFolded(c, platform.ClickHouse,
		"CREATE TABLE r1 (id Int32) ENGINE = MergeTree ORDER BY id;\n"+
			"CREATE OR REPLACE VIEW r1 AS SELECT 1 AS x;\n"+
			"CREATE TABLE r1 (id Int32) ENGINE = MergeTree ORDER BY id;",
		catalog.NameFoldingUnknown)

	c.Assert(err, qt.ErrorIs, sqlschema.ErrNameInUse)
	c.Assert(err, qt.ErrorMatches, `.*table "r1" in the default schema takes the name of view "r1".*`)
	c.Assert(database.Views, qt.HasLen, 0)
}

// TestReadClickHouseReplacedTable_AcrossFiles replaces, in the second file of
// a schema directory, the table the first file creates.
func TestReadClickHouseReplacedTable_AcrossFiles(t *testing.T) {
	c := qt.New(t)
	first, _, err := sqlschema.ReadOnto([]byte("CREATE TABLE r1 (id Int32) ENGINE = MergeTree ORDER BY id;"), platform.ClickHouse, nil)
	c.Assert(err, qt.IsNil)
	document := sqlschema.NewDocument(&first)

	second, _, err := sqlschema.ReadOnto([]byte("CREATE OR REPLACE VIEW r1 AS SELECT 1 AS x;"), platform.ClickHouse, document)

	c.Assert(err, qt.IsNil)
	c.Assert(relationNames(first), qt.HasLen, 0)
	c.Assert(first.Fields, qt.HasLen, 0)
	c.Assert(relationNames(second), qt.DeepEquals, []string{"view r1"})
}
