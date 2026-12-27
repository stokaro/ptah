package sqlqualifier_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlqualifier"
)

// TestQualifiedViewBody_HappyPath pins the relations a view body reads by a
// bare name, which a session with no database selected refuses with Error
// 1046, and the names that are not relations of the database and stay as
// written. Every qualified body was created on MySQL 26.10 and MariaDB 12.3
// with no database selected, and every kept name is one those servers accept
// there unqualified.
func TestQualifiedViewBody_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "a bare table", body: "SELECT id FROM t", want: "SELECT id FROM `app`.t"},
		{name: "a quoted table", body: "SELECT id FROM `t` AS x", want: "SELECT id FROM `app`.`t` AS x"},
		{
			name: "a join and a subquery", body: "SELECT t.id FROM t JOIN u ON t.id = u.id WHERE t.id IN (SELECT id FROM w)",
			want: "SELECT t.id FROM `app`.t JOIN `app`.u ON t.id = u.id WHERE t.id IN (SELECT id FROM `app`.w)",
		},
		{name: "a comma join", body: "SELECT 1 FROM t, u", want: "SELECT 1 FROM `app`.t, `app`.u"},
		{name: "a table of another database", body: "SELECT id FROM other.t", want: "SELECT id FROM other.t"},
		{
			name: "a common table expression",
			body: "WITH c AS (SELECT id FROM t), d (x) AS (SELECT 1) SELECT c.id FROM c JOIN d ON c.id = d.x",
			want: "WITH c AS (SELECT id FROM `app`.t), d (x) AS (SELECT 1) SELECT c.id FROM c JOIN d ON c.id = d.x",
		},
		{name: "DUAL", body: "SELECT 1 AS a FROM DUAL", want: "SELECT 1 AS a FROM DUAL"},
		{name: "a quoted dual", body: "SELECT 1 AS a FROM `dual`", want: "SELECT 1 AS a FROM `app`.`dual`"},
		{
			name: "a table function", body: "SELECT j.x FROM JSON_TABLE('[1]', '$[*]' COLUMNS (x int PATH '$')) AS j",
			want: "SELECT j.x FROM JSON_TABLE('[1]', '$[*]' COLUMNS (x int PATH '$')) AS j",
		},
		{name: "a string naming a table", body: "SELECT 'FROM t' AS a FROM t", want: "SELECT 'FROM t' AS a FROM `app`.t"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlqualifier.QualifiedViewBody(test.body, "mysql", "app"), qt.Equals, test.want)
		})
	}
}

// TestQualifiedViewBody_KeepsABodyWithNoDatabase pins that a statement for one
// database, whose session selects it, keeps its body as declared.
func TestQualifiedViewBody_KeepsABodyWithNoDatabase(t *testing.T) {
	c := qt.New(t)
	c.Assert(sqlqualifier.QualifiedViewBody("SELECT id FROM t", "mysql", ""), qt.Equals, "SELECT id FROM t")
}

func TestQualifiedViewBody_PostgresRelationSyntaxAndCTEScope(t *testing.T) {
	tests := []struct{ body, want string }{
		{`SELECT u.id FROM (users u JOIN orders o ON o.user_id = u.id)`,
			`SELECT u.id FROM ("app".users u JOIN "app".orders o ON o.user_id = u.id)`},
		{`TABLE users`, `TABLE "app".users`},
		{`SELECT id FROM ONLY users`, `SELECT id FROM ONLY "app".users`},
		{`SELECT id FROM ONLY (users)`, `SELECT id FROM ONLY ("app".users)`},
		{`SELECT id FROM users WHERE a IS DISTINCT FROM b`, `SELECT id FROM "app".users WHERE a IS DISTINCT FROM b`},
		{`SELECT id FROM users WHERE a IS NOT DISTINCT FROM NULL`, `SELECT id FROM "app".users WHERE a IS NOT DISTINCT FROM NULL`},
		{`SELECT u.id, g FROM users u CROSS JOIN LATERAL generate_series(1, u.a) AS g`,
			`SELECT u.id, g FROM "app".users u CROSS JOIN LATERAL generate_series(1, u.a) AS g`},
		{`SELECT x.a FROM ROWS FROM (generate_series(1,3)) AS x(a)`, `SELECT x.a FROM ROWS FROM (generate_series(1,3)) AS x(a)`},
		{`WITH x AS MATERIALIZED (SELECT id FROM users) SELECT id FROM x`,
			`WITH x AS MATERIALIZED (SELECT id FROM "app".users) SELECT id FROM x`},
		{`WITH x AS NOT MATERIALIZED (TABLE users) TABLE x`, `WITH x AS NOT MATERIALIZED (TABLE "app".users) TABLE x`},
		{`WITH users AS (SELECT * FROM users WHERE active) SELECT id FROM users`,
			`WITH users AS (SELECT * FROM "app".users WHERE active) SELECT id FROM users`},
		{`WITH "users" AS (SELECT id FROM USERS) SELECT id FROM users`,
			`WITH "users" AS (SELECT id FROM "app".USERS) SELECT id FROM users`},
		{`WITH "Users" AS (SELECT id FROM users) SELECT id FROM USERS`,
			`WITH "Users" AS (SELECT id FROM "app".users) SELECT id FROM "app".USERS`},
		{`WITH RECURSIVE seq AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq) SELECT * FROM seq`,
			`WITH RECURSIVE seq AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq) SELECT * FROM seq`},
		{`SELECT * FROM users WHERE id IN (WITH users AS (SELECT id FROM orders) SELECT id FROM users)`,
			`SELECT * FROM "app".users WHERE id IN (WITH users AS (SELECT id FROM "app".orders) SELECT id FROM users)`},
	}
	for _, test := range tests {
		t.Run(test.body, func(t *testing.T) {
			c := qt.New(t)
			c.Check(sqlqualifier.QualifiedViewBody(test.body, "postgres", "app"), qt.Equals, test.want)
			_, unread := sqlqualifier.UnreadViewSource(test.body, "postgres")
			c.Check(unread, qt.IsFalse)
		})
	}
}

func TestUnreadViewSourceReportsUnrecognizedOperandPosition(t *testing.T) {
	c := qt.New(t)
	const body = `SELECT * FROM $source$unknown$source$`
	offset, unread := sqlqualifier.UnreadViewSource(body, "postgres")
	c.Assert(unread, qt.IsTrue)
	c.Check(body[offset:], qt.Equals, "$source$unknown$source$")
}

// TestQualifiedSequences_HappyPath pins the sequences a MariaDB default reads
// by a bare name, which a session with no database selected refuses with
// Error 1046, and the names that stay as written.
func TestQualifiedSequences_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		expression string
		want       string
	}{
		{name: "nextval", expression: "NEXTVAL(s)", want: "NEXTVAL(`app`.s)"},
		{name: "lastval and setval", expression: "lastval(`s`) + setval(s, 5)", want: "lastval(`app`.`s`) + setval(`app`.s, 5)"},
		{name: "next value for", expression: "NEXT VALUE FOR s", want: "NEXT VALUE FOR `app`.s"},
		{name: "previous value for", expression: "PREVIOUS VALUE FOR s", want: "PREVIOUS VALUE FOR `app`.s"},
		{name: "a sequence of another database", expression: "NEXTVAL(other.s)", want: "NEXTVAL(other.s)"},
		{name: "no sequence", expression: "COALESCE(a, 1)", want: "COALESCE(a, 1)"},
		{name: "a string naming a sequence", expression: "CONCAT('NEXTVAL(s)', 'x')", want: "CONCAT('NEXTVAL(s)', 'x')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlqualifier.QualifiedSequences(test.expression, "mariadb", "app"), qt.Equals, test.want)
		})
	}
}

// routinesOfApp reports the routines the tests below declare in database app,
// f and g, in any letter case.
func routinesOfApp(name string) bool {
	return name == "f" || name == "F" || name == "g"
}

// TestQualifiedRoutineCalls_HappyPath pins the calls a view body makes to a
// routine of its database by a bare name, which a session with no database
// selected refuses, and the names that stay as written: a call that names a
// database, a function the predicate does not name, a name inside a string or
// a comment, and a name the body binds with WITH.
func TestQualifiedRoutineCalls_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "a bare call", body: "SELECT f(1) AS a", want: "SELECT `app`.f(1) AS a"},
		{name: "a quoted call", body: "SELECT `g`(1) AS a", want: "SELECT `app`.`g`(1) AS a"},
		{name: "another letter case", body: "SELECT F(1) AS a", want: "SELECT `app`.F(1) AS a"},
		{name: "a space before the parenthesis", body: "SELECT f (1) AS a", want: "SELECT `app`.f (1) AS a"},
		{name: "a nested call", body: "SELECT f(g(1)) AS a FROM t", want: "SELECT `app`.f(`app`.g(1)) AS a FROM t"},
		{name: "a call that names a database", body: "SELECT other.f(1) AS a", want: "SELECT other.f(1) AS a"},
		{name: "a built-in function", body: "SELECT ABS(f(1)) AS a", want: "SELECT ABS(`app`.f(1)) AS a"},
		{name: "a string naming a call", body: "SELECT 'f(1)' AS a", want: "SELECT 'f(1)' AS a"},
		{name: "a comment naming a call", body: "SELECT 1 /* f(1) */ AS a", want: "SELECT 1 /* f(1) */ AS a"},
		{name: "a column named like a routine", body: "SELECT f FROM t", want: "SELECT f FROM t"},
		{
			name: "a common table expression named like a routine",
			body: "WITH f (x) AS (SELECT 1) SELECT x FROM f", want: "WITH f (x) AS (SELECT 1) SELECT x FROM f",
		},
		{
			name: "a derived table alias with a column list after AS",
			body: "SELECT f.c FROM (SELECT 1) AS f (c)", want: "SELECT f.c FROM (SELECT 1) AS f (c)",
		},
		{
			name: "a derived table alias with a column list after the parenthesis",
			body: "SELECT f.c FROM (SELECT 1) f (c)", want: "SELECT f.c FROM (SELECT 1) f (c)",
		},
		{name: "a call after a parenthesized operand", body: "SELECT (1) + f(1) AS a", want: "SELECT (1) + `app`.f(1) AS a"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlqualifier.QualifiedRoutineCalls(test.body, "mysql", "app", routinesOfApp), qt.Equals, test.want)
		})
	}
}

// TestQualifiedRoutineCalls_KeepsABodyWithNoDatabase pins that a statement for
// one database, whose session selects it, keeps its body as declared, and so
// does a body read with no routine predicate.
func TestQualifiedRoutineCalls_KeepsABodyWithNoDatabase(t *testing.T) {
	c := qt.New(t)
	c.Assert(sqlqualifier.QualifiedRoutineCalls("SELECT f(1) AS a", "mysql", "", routinesOfApp), qt.Equals, "SELECT f(1) AS a")
	c.Assert(sqlqualifier.QualifiedRoutineCalls("SELECT f(1) AS a", "mysql", "app", nil), qt.Equals, "SELECT f(1) AS a")
}

// TestQualifiedRoutineBodyWhere_HappyPath pins the tables a routine body
// reads and writes by a bare name, which CockroachDB binds when it creates
// the routine, and the names that stay as written. Measured on CockroachDB
// v26.4.2: after SET search_path TO app, SHOW CREATE FUNCTION and SHOW CREATE
// PROCEDURE answer each body below with app. in front of t2.
func TestQualifiedRoutineBodyWhere_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "a read", body: "SELECT count(*) FROM t2", want: `SELECT count(*) FROM "app".t2`},
		{name: "an insert", body: "INSERT INTO t2 VALUES (3)", want: `INSERT INTO "app".t2 VALUES (3)`},
		{name: "an upsert", body: "UPSERT INTO t2 VALUES (3)", want: `UPSERT INTO "app".t2 VALUES (3)`},
		{name: "an update of ONLY a table", body: "UPDATE ONLY t2 SET id = 1", want: `UPDATE ONLY "app".t2 SET id = 1`},
		{name: "a delete", body: "DELETE FROM t2 WHERE id = 1", want: `DELETE FROM "app".t2 WHERE id = 1`},
		{
			name: "a PL/pgSQL block that selects into a variable",
			body: "DECLARE n int; BEGIN SELECT count(*) INTO n FROM t2; RETURN n; END",
			want: `DECLARE n int; BEGIN SELECT count(*) INTO n FROM "app".t2; RETURN n; END`,
		},
		{
			name: "an insert that updates on conflict",
			body: "INSERT INTO t2 VALUES (1) ON CONFLICT (id) DO UPDATE SET id = 2",
			want: `INSERT INTO "app".t2 VALUES (1) ON CONFLICT (id) DO UPDATE SET id = 2`,
		},
		{name: "a locking read", body: "SELECT id FROM t2 FOR UPDATE OF t2", want: `SELECT id FROM "app".t2 FOR UPDATE OF t2`},
		{name: "a table of another schema", body: "INSERT INTO other.t2 VALUES (3)", want: "INSERT INTO other.t2 VALUES (3)"},
		{name: "a catalog relation", body: "SELECT count(*) FROM pg_class", want: "SELECT count(*) FROM pg_class"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := sqlqualifier.QualifiedRoutineBodyWhere(test.body, "cockroachdb", "app", notCatalog)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestQualifiedRoutineBodyWhere_KeepsABodyWithNoSchema pins that an empty
// schema keeps the body as declared.
func TestQualifiedRoutineBodyWhere_KeepsABodyWithNoSchema(t *testing.T) {
	c := qt.New(t)
	c.Assert(sqlqualifier.QualifiedRoutineBodyWhere("INSERT INTO t2 VALUES (3)", "cockroachdb", "", nil), qt.Equals,
		"INSERT INTO t2 VALUES (3)")
}

// TestBareRoutineRelations_HappyPath pins the bare names a routine body reads
// and writes, in the order it writes them.
func TestBareRoutineRelations_HappyPath(t *testing.T) {
	c := qt.New(t)
	got := sqlqualifier.BareRoutineRelations("INSERT INTO t2 SELECT id FROM t1; UPDATE t3 SET id = 1", "postgres")
	c.Assert(got, qt.DeepEquals, []string{"t2", "t1", "t3"})
}

// notCatalog leaves a pg_ relation to the server, as the parser does.
func notCatalog(name string) bool { return !strings.HasPrefix(strings.ToLower(name), "pg_") }

// TestQualifiedPathNames_HappyPath pins the calls and the casts an
// expression writes by a name of one part that the path's schema holds, and
// the names that stay as written. Measured on PostgreSQL 19: after SET
// search_path TO app, a default 'x'::mood and a default f() are kept as
// 'x'::app.mood and app.f().
func TestQualifiedPathNames_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		expression string
		want       string
	}{
		{name: "a call", expression: "f(1) + 1", want: "app.f(1) + 1"},
		{name: "a cast", expression: "'x'::mood", want: "'x'::app.mood"},
		{name: "a cast to an array", expression: "'{x}'::mood[]", want: "'{x}'::app.mood[]"},
		{name: "a CAST call", expression: "CAST('x' AS mood)", want: "CAST('x' AS app.mood)"},
		{name: "a quoted type", expression: `'x'::"Mood"`, want: `'x'::app."Mood"`},
		{name: "a call inside a cast", expression: "CAST(f(1) AS int)", want: "CAST(app.f(1) AS int)"},
		{name: "a built-in call and cast", expression: "lower(name)::text", want: "lower(name)::text"},
		{name: "a qualified call", expression: "other.f(1)", want: "other.f(1)"},
		{name: "a cast to a type of a schema named like a type", expression: "'x'::mood.other", want: "'x'::mood.other"},
		{name: "a name in a string", expression: "'f(1)::mood'", want: "'f(1)::mood'"},
		{name: "an alias after AS outside a cast", expression: "(SELECT 1 AS mood)", want: "(SELECT 1 AS mood)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := sqlqualifier.QualifiedPathNames(test.expression, "postgres", inSchema("app", "f"), inSchema("app", "mood", `"Mood"`))
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestQualifiedPathNames_KeepsAnExpressionWithNoQualifier pins that an empty
// schema keeps the name as declared.
func TestQualifiedPathNames_KeepsAnExpressionWithNoQualifier(t *testing.T) {
	c := qt.New(t)
	c.Assert(sqlqualifier.QualifiedPathNames("f(1)", "postgres", inSchema("", "f"), nil), qt.Equals, "f(1)")
}

// TestQualifiedPathNames_EachNameInItsSchema pins that each name takes the
// schema its callback answers, as after a search path of several schemas
// where the names are found in different schemas of it.
func TestQualifiedPathNames_EachNameInItsSchema(t *testing.T) {
	c := qt.New(t)
	function := func(written string) string { return map[string]string{"f": "app", "g": "public"}[written] }
	got := sqlqualifier.QualifiedPathNames("f(g(1))::mood + h(2)", "postgres", function, inSchema("public", "mood"))
	c.Assert(got, qt.Equals, "app.f(public.g(1))::public.mood + h(2)")
}

// inSchema answers schema for each of names, as the expression writes it, and
// empty for any other name.
func inSchema(schema string, names ...string) func(string) string {
	return func(written string) string { return map[bool]string{true: schema}[slices.Contains(names, written)] }
}
