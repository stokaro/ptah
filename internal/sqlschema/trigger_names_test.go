package sqlschema_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// The servers keep trigger names in different namespaces. Measured with the
// statements of each row in one session:
//
//   - sqlite3 3.54.0, MySQL 26.10, MariaDB 12.3 and Oracle Free 23.26 keep one
//     namespace per schema: a trigger h on u after a trigger h on t answers
//     "trigger h already exists", Error 1359 and ORA-04081.
//   - SQL Server 2025 keeps triggers in the namespace of the schema's tables:
//     the same pair answers Msg 2714, and so does a trigger t beside a table t.
//   - PostgreSQL 18.7, CockroachDB v26.4.2 and YugabyteDB 2026.1.2 keep one
//     namespace per table: they create the pair, and a second trigger h on t
//     answers `trigger "h" for relation "t" already exists`.
//
// Names compare as the server compares them: sqlite3 and MySQL refuse a
// trigger H beside a trigger h, and MariaDB 12.3 under lower_case_table_names
// 0 and Oracle, where `"h"` and `H` are two names, create both.

// TestRead_TriggerNames_HappyPath reads triggers the server creates, and
// states each trigger the read holds as `<table>.<name> <timing> <event>`.
func TestRead_TriggerNames_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name: "PostgreSQL, one name on two tables", dialect: "postgres",
			sql: "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
				"CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();\n" +
				"CREATE TRIGGER h BEFORE INSERT ON u FOR EACH ROW EXECUTE FUNCTION f();",
			want: []string{"t.h BEFORE INSERT", "u.h BEFORE INSERT"},
		},
		{
			name: "CockroachDB, one name on two tables", dialect: "cockroachdb",
			sql: "CREATE TABLE t (a INT8);\nCREATE TABLE u (a INT8);\n" +
				"CREATE FUNCTION f() RETURNS TRIGGER LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();\n" +
				"CREATE TRIGGER h BEFORE INSERT ON u FOR EACH ROW EXECUTE FUNCTION f();",
			want: []string{"t.h BEFORE INSERT", "u.h BEFORE INSERT"},
		},
		{
			name: "SQLite, IF NOT EXISTS over a trigger on another table", dialect: "sqlite",
			sql: "CREATE TABLE t (a INTEGER);\nCREATE TABLE u (a INTEGER);\n" +
				"CREATE TRIGGER h AFTER INSERT ON t BEGIN SELECT 1; END;\n" +
				"CREATE TRIGGER IF NOT EXISTS h AFTER DELETE ON u BEGIN SELECT 1; END;",
			want: []string{"t.h AFTER INSERT"},
		},
		{
			name: "SQLite, a trigger of a dropped table", dialect: "sqlite",
			sql: "CREATE TABLE t (a INTEGER);\nCREATE TABLE u (a INTEGER);\n" +
				"CREATE TRIGGER h AFTER INSERT ON t BEGIN SELECT 1; END;\n" +
				"DROP TABLE t;\n" +
				"CREATE TRIGGER h AFTER DELETE ON u BEGIN SELECT 1; END;",
			want: []string{"u.h AFTER DELETE"},
		},
		{
			name: "MySQL, IF NOT EXISTS over a trigger on its own table", dialect: "mysql",
			sql: "CREATE TABLE t (a int);\n" +
				"CREATE TRIGGER H BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n" +
				"CREATE TRIGGER IF NOT EXISTS h BEFORE UPDATE ON t FOR EACH ROW SET NEW.a = 2;",
			want: []string{"t.H BEFORE INSERT"},
		},
		{
			name: "MariaDB, IF NOT EXISTS over a trigger on another table", dialect: "mariadb",
			sql: "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n" +
				"CREATE TRIGGER IF NOT EXISTS h BEFORE UPDATE ON u FOR EACH ROW SET NEW.a = 2;",
			want: []string{"t.h BEFORE INSERT"},
		},
		{
			name: "MariaDB, two names that differ in case", dialect: "mariadb",
			sql: "CREATE TABLE t (a int);\n" +
				"CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n" +
				"CREATE TRIGGER G BEFORE UPDATE ON t FOR EACH ROW SET NEW.a = 2;",
			want: []string{"t.G BEFORE UPDATE", "t.g BEFORE INSERT"},
		},
		{
			name: "Oracle, a quoted name beside a bare one", dialect: "oracle",
			sql: "CREATE TABLE t (a NUMBER);\nCREATE TABLE u (a NUMBER);\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW\nBEGIN\n  NULL;\nEND;\n" +
				"CREATE TRIGGER \"h\" BEFORE INSERT ON u FOR EACH ROW\nBEGIN\n  NULL;\nEND;",
			want: []string{"t.h BEFORE INSERT", `u."h" BEFORE INSERT`},
		},
		{
			name: "MariaDB, OR REPLACE over a trigger on its own table", dialect: "mariadb",
			sql: "CREATE TABLE t (a int);\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n" +
				"CREATE OR REPLACE TRIGGER h BEFORE UPDATE ON t FOR EACH ROW SET NEW.a = 2;",
			want: []string{"t.h BEFORE UPDATE"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(triggerNames(database), qt.DeepEquals, test.want)
		})
	}
}

// TestRead_TriggerNames_FailurePath reads a trigger under a name the server
// refuses. Without the refusal the read held both triggers, and the plan from
// it failed on the second CREATE TRIGGER, or a guarded one put a trigger where
// the server keeps none.
func TestRead_TriggerNames_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "SQLite, one name on two tables", dialect: "sqlite",
			sql: "CREATE TABLE t (a INTEGER);\nCREATE TABLE u (a INTEGER);\n" +
				"CREATE TRIGGER h AFTER INSERT ON t BEGIN SELECT 1; END;\n" +
				"CREATE TRIGGER h AFTER INSERT ON u BEGIN SELECT 1; END;",
			wantErr: `a name the file declares is already in use: trigger "h" in schema "main" takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "SQLite, one name twice on one table", dialect: "sqlite",
			sql: "CREATE TABLE t (a INTEGER);\n" +
				"CREATE TRIGGER h AFTER INSERT ON t BEGIN SELECT 1; END;\n" +
				"CREATE TRIGGER H AFTER DELETE ON t BEGIN SELECT 1; END;",
			wantErr: `a name the file declares is already in use: trigger "H" in schema "main" takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "MySQL, one name on two tables", dialect: "mysql",
			sql: "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n" +
				"CREATE TRIGGER h BEFORE INSERT ON u FOR EACH ROW SET NEW.a = 1;",
			wantErr: `a name the file declares is already in use: trigger "h" in the default schema takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "MySQL, two names that differ in case", dialect: "mysql",
			sql: "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n" +
				"CREATE TRIGGER H BEFORE UPDATE ON u FOR EACH ROW SET NEW.a = 2;",
			wantErr: `a name the file declares is already in use: trigger "H" in the default schema takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "MySQL, IF NOT EXISTS over a trigger on another table", dialect: "mysql",
			sql: "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n" +
				"CREATE TRIGGER IF NOT EXISTS h BEFORE UPDATE ON u FOR EACH ROW SET NEW.a = 2;",
			wantErr: `a name the file declares is already in use: trigger "h" in the default schema takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "MariaDB, one name on two tables", dialect: "mariadb",
			sql: "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n" +
				"CREATE TRIGGER h BEFORE INSERT ON u FOR EACH ROW SET NEW.a = 1;",
			wantErr: `a name the file declares is already in use: trigger "h" in the default schema takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "MariaDB, OR REPLACE over a trigger on another table", dialect: "mariadb",
			sql: "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n" +
				"CREATE OR REPLACE TRIGGER h BEFORE UPDATE ON u FOR EACH ROW SET NEW.a = 2;",
			wantErr: `a name the file declares is already in use: trigger "h" in the default schema takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "Oracle, one name on two tables", dialect: "oracle",
			sql: "CREATE TABLE t (a NUMBER);\nCREATE TABLE u (a NUMBER);\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW\nBEGIN\n  NULL;\nEND;\n" +
				"CREATE TRIGGER H BEFORE INSERT ON u FOR EACH ROW\nBEGIN\n  NULL;\nEND;",
			wantErr: `a name the file declares is already in use: trigger "H" in the default schema takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "Oracle, OR REPLACE over a trigger on another table", dialect: "oracle",
			sql: "CREATE TABLE t (a NUMBER);\nCREATE TABLE u (a NUMBER);\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW\nBEGIN\n  NULL;\nEND;\n" +
				"CREATE OR REPLACE TRIGGER h BEFORE UPDATE ON u FOR EACH ROW\nBEGIN\n  NULL;\nEND;",
			wantErr: `a name the file declares is already in use: trigger "h" in the default schema takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "SQL Server, one name on two tables", dialect: "sqlserver",
			sql: "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\nGO\n" +
				"CREATE TRIGGER h ON t AFTER INSERT AS SET NOCOUNT ON;\nGO\n" +
				"CREATE TRIGGER h ON u AFTER INSERT AS SET NOCOUNT ON;\nGO\n",
			wantErr: `a name the file declares is already in use: trigger "h" in schema "dbo" takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "SQL Server, a trigger under a table's name", dialect: "sqlserver",
			sql: "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\nGO\n" +
				"CREATE TRIGGER t ON u AFTER INSERT AS SET NOCOUNT ON;\nGO\n",
			wantErr: `a name the file declares is already in use: trigger "t" in schema "dbo" takes the name of table "t", and the server refuses the second declaration`,
		},
		{
			name: "PostgreSQL, one name twice on one table", dialect: "postgres",
			sql: "CREATE TABLE t (a int);\n" +
				"CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();\n" +
				"CREATE TRIGGER h BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f();",
			wantErr: `a name the file declares is already in use: trigger "h" in table "public.t" takes the name of trigger "h", and the server refuses the second declaration`,
		},
		{
			name: "CockroachDB, one name twice on one table", dialect: "cockroachdb",
			sql: "CREATE TABLE t (a INT8);\n" +
				"CREATE FUNCTION f() RETURNS TRIGGER LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;\n" +
				"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();\n" +
				"CREATE TRIGGER h BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f();",
			wantErr: `a name the file declares is already in use: trigger "h" in table "public.t" takes the name of trigger "h", and the server refuses the second declaration`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, sqlschema.ErrNameInUse)
			c.Assert(database.Triggers, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// triggerNames is each trigger database declares, as `<table>.<name> <timing>
// <event>`, in byte order.
func triggerNames(database schemamodel.Database) []string {
	names := make([]string, 0, len(database.Triggers))
	for _, trigger := range database.Triggers {
		names = append(names, trigger.Table+"."+trigger.Name+" "+trigger.Timing+" "+trigger.Event)
	}
	slices.Sort(names)
	return names
}
