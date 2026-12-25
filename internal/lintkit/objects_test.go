package lintkit_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lintkit"
)

// keptIn is what [lintkit.ObjectsOf] says about the statement at index of sql.
func keptIn(dialect, sql string, index int) lintkit.Kept {
	statements := written(dialect, sql)
	read := make([]lintkit.ObjectStatement, 0, len(statements))
	for i := range statements {
		read = append(read, lintkit.ObjectStatement{Statement: &statements[i]})
	}
	return lintkit.ObjectsOf(dialect, read).Kept(index)
}

// The first statement drops an object that the file creates again.
func TestObjectsOf_CreatedAgain(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a part of the name is missing", "postgres", "DROP VIEW public.v; CREATE VIEW v AS SELECT 1"},
		{"a routine without its kind", "postgres", "DROP ROUTINE f(); CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'"},
		{"a routine that is an aggregate", "postgres", "DROP ROUTINE f(int); CREATE AGGREGATE f(int) (SFUNC = int4pl, STYPE = int)"},
		{"MariaDB's aggregate function", "mariadb",
			"DROP FUNCTION f; CREATE AGGREGATE FUNCTION f(x INT) RETURNS INT BEGIN DECLARE CONTINUE HANDLER FOR NOT FOUND RETURN 1; END"},
		{"a definer before the kind", "mysql", "DROP VIEW v; CREATE ALGORITHM=MERGE DEFINER=`a`@`%` SQL SECURITY INVOKER VIEW v AS SELECT 1"},
		{"behind RESTRICT", "postgres", "DROP VIEW v RESTRICT; CREATE VIEW v AS SELECT 1"},
		{"on a cluster", "clickhouse", "DROP VIEW v ON CLUSTER c SYNC; CREATE VIEW v ON CLUSTER c AS SELECT 1"},
		{"a drop that names no table", "sqlserver", "DROP TRIGGER t; CREATE TRIGGER t ON users AFTER INSERT AS SELECT 1"},
		{"two overloads", "postgres", "DROP FUNCTION f(int); DROP FUNCTION f(text); " +
			"CREATE FUNCTION f(a int) RETURNS int LANGUAGE sql AS 'SELECT 1'; CREATE FUNCTION f(a text) RETURNS int LANGUAGE sql AS 'SELECT 1'"},
		{"two functions of two schemas", "postgres", "DROP FUNCTION a.f(); DROP FUNCTION b.f(); " +
			"CREATE FUNCTION a.f() RETURNS int LANGUAGE sql AS 'SELECT 1'"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(keptIn(test.dialect, test.sql, 0), qt.Equals, lintkit.CreatedAgain)
		})
	}
}

// The second statement drops an object that the first one made.
func TestObjectsOf_CreatedBefore(t *testing.T) {
	for _, test := range []struct{ name, dialect, sql string }{
		{"a view", "postgres", "CREATE VIEW v AS SELECT 1; DROP VIEW v"},
		{"a function with its arguments", "postgres", "CREATE FUNCTION f(int) RETURNS int LANGUAGE sql AS 'SELECT 1'; DROP FUNCTION f(int)"},
		{"a function without them", "postgres", "CREATE FUNCTION f(int) RETURNS int LANGUAGE sql AS 'SELECT 1'; DROP FUNCTION f"},
		{"a temporary view by its name", "postgres", "CREATE TEMPORARY VIEW v AS SELECT 1; DROP VIEW v"},
		{"a temporary view by its schema", "postgres", "CREATE TEMP VIEW v AS SELECT 1; DROP VIEW pg_temp.v"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(keptIn(test.dialect, test.sql, 1), qt.Equals, lintkit.CreatedBefore)
		})
	}
}

// The last statement drops an object the file does not make up for, or one the
// reader cannot name.
func TestObjectsOf_Lost(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql string
		index              int
	}{
		{"a routine of another kind", "postgres", "DROP FUNCTION f(); CREATE PROCEDURE f() LANGUAGE sql AS 'SELECT 1'", 0},
		{"a view named like a routine", "postgres", "DROP VIEW f; CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'", 0},
		{"a routine named like a view", "postgres", "DROP ROUTINE f; CREATE VIEW f AS SELECT 1", 0},
		{"a view named like a trigger", "sqlserver", "DROP VIEW v; CREATE TRIGGER v ON users AFTER INSERT AS SELECT 1", 0},
		{"a function named like a view with TO", "clickhouse", "DROP FUNCTION mv; CREATE MATERIALIZED VIEW mv TO t AS SELECT 1", 0},
		{"a materialized view without a query", "clickhouse", "DROP VIEW mv; CREATE MATERIALIZED VIEW mv", 0},
		{"a temporary view", "postgres", "DROP VIEW v; CREATE TEMPORARY VIEW v AS SELECT 1", 0},
		{"a trigger of two tables", "postgres", "DROP TRIGGER t ON users, orders; CREATE TRIGGER t AFTER INSERT ON users EXECUTE FUNCTION f()", 0},
		{"a trigger of no table", "postgres", "DROP TRIGGER t ON; CREATE TRIGGER t AFTER INSERT ON users EXECUTE FUNCTION f()", 0},
		{"a word nobody knows behind the name", "postgres", "DROP VIEW v LOUDLY; CREATE VIEW v AS SELECT 1", 0},
		{"a name that is a variable", "sqlserver", "DROP VIEW @v; CREATE VIEW v AS SELECT 1", 0},
		{"a CREATE without a name", "postgres", "DROP VIEW v; CREATE VIEW", 0},
		{"a CREATE without a kind", "postgres", "DROP VIEW v; CREATE OR REPLACE", 0},
		{"one of two views", "postgres", "DROP VIEW v, w; CREATE VIEW v AS SELECT 1", 0},

		{"another overload", "postgres", "CREATE FUNCTION f(int) RETURNS int LANGUAGE sql AS 'SELECT 1'; DROP FUNCTION f(text)", 1},
		{"a view of the schema under a temporary one", "postgres", "CREATE TEMP VIEW v AS SELECT 1; DROP VIEW public.v", 1},
		{"a view that a branch may have made", "sqlserver", "IF @a = 1 EXEC('CREATE VIEW dbo.v AS SELECT 1');\nDROP VIEW dbo.v", 1},
		{"a view that existed before", "postgres", "CREATE VIEW IF NOT EXISTS v AS SELECT 1; DROP VIEW v", 1},
		{"a type and its columns", "postgres", "DROP TYPE mood CASCADE; CREATE TYPE mood AS ENUM ('sad')", 0},
		{"a view dropped again", "postgres", "CREATE VIEW v AS SELECT 1; DROP VIEW v; DROP VIEW v", 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(keptIn(test.dialect, test.sql, test.index), qt.Equals, lintkit.NotKept)
		})
	}
}

// ClickHouse's DROP VIEW also drops a materialized view with its rows, and
// PostgreSQL's does not.
func TestObjects_MayDropStoredRows(t *testing.T) {
	for _, test := range []struct {
		name, dialect, sql string
		want               bool
	}{
		{"a view on ClickHouse", "clickhouse", "DROP VIEW v; CREATE VIEW v AS SELECT 1", true},
		{"a view on PostgreSQL", "postgres", "DROP VIEW v; CREATE VIEW v AS SELECT 1", false},
		{"a dictionary on ClickHouse", "clickhouse", "DROP DICTIONARY v; CREATE DICTIONARY v (id UInt64) PRIMARY KEY id", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements := written(test.dialect, test.sql)
			objects := lintkit.ObjectsOf(test.dialect, []lintkit.ObjectStatement{{Statement: &statements[0]}, {Statement: &statements[1]}})
			c.Assert(objects.Kept(0), qt.Equals, lintkit.CreatedAgain)
			c.Assert(objects.MayDropStoredRows(0), qt.Equals, test.want)
		})
	}
}

// NamePart takes a bare word and a quoted name, and no other token. Each bare
// character stands beside the edge of a range the reader compares with.
func TestNamePart(t *testing.T) {
	for _, test := range []struct {
		word string
		want bool
	}{
		{"users", true}, {"USERS", true}, {"_a", true}, {"a_z", true}, {"A0", true}, {"a9", true}, {"a$b", true}, {"größe", true}, {"Z", true}, {"z", true},
		{`"a b"`, true}, {"`a b`", true}, {"[a b]", true},
		{"", false}, {"9a", false}, {"$a", false}, {"a@", false}, {"a[", false}, {"a`", false}, {"a{", false}, {"a/", false}, {"a:", false},
		{`"a`, false}, {`"a]`, false}, {`[a"`, false}, {"`a\"", false}, {"[a", false}, {"'a'", false}, {"(", false}, {`"`, false},
		{"ON", false}, {"CASCADE", false}, {"a.b", false}, {"\x7f", false},
	} {
		t.Run(test.word, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintkit.NamePart(test.word), qt.Equals, test.want)
		})
	}
}
