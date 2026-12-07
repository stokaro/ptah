package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/sqlschema"
)

// TestRead_SearchPath_CallsAndCasts_HappyPath reads a document that declares
// an enum and functions after the search path and names them by one part as
// the document that writes them with their schema. Measured on PostgreSQL
// 19, CockroachDB v26.4.2 and YugabyteDB 2026.1.2.0: after `SET search_path
// TO app`, a column of type mood, a default 'x'::mood and a default, a check,
// an index and a view that call f are kept as app.mood and app.f; created as
// written in a session with the default path, the column type fails with
// 42704 and the default with 42883.
func TestRead_SearchPath_CallsAndCasts_HappyPath(t *testing.T) {
	const declarations = "SET search_path TO app;\nCREATE TYPE mood AS ENUM ('x', 'y');\n" +
		"CREATE FUNCTION f(i int) RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;\n"
	const qualifiedDeclarations = "CREATE TYPE app.mood AS ENUM ('x', 'y');\n" +
		"CREATE FUNCTION app.f(i int) RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;\n"
	rows := []struct {
		name      string
		dialect   string
		document  string
		qualified string
	}{
		{
			name:      "a column type, a default cast and a default call",
			dialect:   platform.Postgres,
			document:  declarations + "CREATE TABLE t (id int PRIMARY KEY, m mood DEFAULT 'x'::mood, n int DEFAULT f(1));\n",
			qualified: qualifiedDeclarations + "CREATE TABLE app.t (id int PRIMARY KEY, m app.mood DEFAULT 'x'::app.mood, n int DEFAULT app.f(1));\n",
		},
		{
			name:      "an array of the enum and a CAST call",
			dialect:   platform.Postgres,
			document:  declarations + "CREATE TABLE t (id int PRIMARY KEY, m mood[] DEFAULT ARRAY[CAST('x' AS mood)]);\n",
			qualified: qualifiedDeclarations + "CREATE TABLE app.t (id int PRIMARY KEY, m app.mood[] DEFAULT ARRAY[CAST('x' AS app.mood)]);\n",
		},
		{
			name:      "a column check and a table check",
			dialect:   platform.Postgres,
			document:  declarations + "CREATE TABLE t (id int PRIMARY KEY CHECK (f(id) = 1), n int, CONSTRAINT c CHECK (f(n) = 1));\n",
			qualified: qualifiedDeclarations + "CREATE TABLE app.t (id int PRIMARY KEY CHECK (app.f(id) = 1), n int, CONSTRAINT c CHECK (app.f(n) = 1));\n",
		},
		{
			name:      "an index expression and its condition",
			dialect:   platform.Postgres,
			document:  declarations + "CREATE TABLE t (id int PRIMARY KEY);\nCREATE INDEX t_f ON t (f(id)) WHERE f(id) > 0;\n",
			qualified: qualifiedDeclarations + "CREATE TABLE app.t (id int PRIMARY KEY);\nCREATE INDEX t_f ON app.t (app.f(id)) WHERE app.f(id) > 0;\n",
		},
		{
			name:      "a generated column",
			dialect:   platform.Postgres,
			document:  declarations + "CREATE TABLE t (id int PRIMARY KEY, g int GENERATED ALWAYS AS (f(id)) STORED);\n",
			qualified: qualifiedDeclarations + "CREATE TABLE app.t (id int PRIMARY KEY, g int GENERATED ALWAYS AS (app.f(id)) STORED);\n",
		},
		{
			name:      "a view",
			dialect:   platform.Postgres,
			document:  declarations + "CREATE VIEW v AS SELECT f(1) AS x, 'x'::mood AS m;\n",
			qualified: qualifiedDeclarations + "CREATE VIEW app.v AS SELECT app.f(1) AS x, 'x'::app.mood AS m;\n",
		},
		{
			name:    "a trigger",
			dialect: platform.Postgres,
			document: "SET search_path TO app;\nCREATE TABLE t (id int PRIMARY KEY);\n" +
				"CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;\n" +
				"CREATE TRIGGER t_tr BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION tf();\n",
			qualified: "CREATE TABLE app.t (id int PRIMARY KEY);\n" +
				"CREATE FUNCTION app.tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;\n" +
				"CREATE TRIGGER t_tr BEFORE INSERT ON app.t FOR EACH ROW EXECUTE FUNCTION app.tf();\n",
		},
		{
			name:    "a quoted schema and a quoted type",
			dialect: platform.Postgres,
			document: "SET search_path TO \"App\";\nCREATE TYPE \"Mood\" AS ENUM ('x');\n" +
				"CREATE TABLE t (id int PRIMARY KEY, m \"Mood\" DEFAULT 'x'::\"Mood\");\n",
			qualified: "CREATE TYPE \"App\".\"Mood\" AS ENUM ('x');\n" +
				"CREATE TABLE \"App\".t (id int PRIMARY KEY, m \"App\".\"Mood\" DEFAULT 'x'::\"App\".\"Mood\");\n",
		},
		{
			name:    "names written in capitals",
			dialect: platform.Postgres,
			document: "SET search_path TO App;\nCREATE FUNCTION F(i int) RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int DEFAULT f(1));\n",
			qualified: "CREATE FUNCTION App.F(i int) RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;\n" +
				"CREATE TABLE App.t (id int PRIMARY KEY, n int DEFAULT App.f(1));\n",
		},
		{
			name:      "a function declared with its schema before the path",
			dialect:   platform.Postgres,
			document:  qualifiedDeclarations + "SET search_path TO app;\nCREATE TABLE t (id int PRIMARY KEY, n int DEFAULT f(1));\n",
			qualified: qualifiedDeclarations + "CREATE TABLE app.t (id int PRIMARY KEY, n int DEFAULT app.f(1));\n",
		},
		{
			name:      "CockroachDB",
			dialect:   platform.CockroachDB,
			document:  declarations + "CREATE TABLE t (id int PRIMARY KEY, m mood DEFAULT 'x'::mood, n int DEFAULT f(1));\n",
			qualified: qualifiedDeclarations + "CREATE TABLE app.t (id int PRIMARY KEY, m app.mood DEFAULT 'x'::app.mood, n int DEFAULT app.f(1));\n",
		},
		{
			name:      "YugabyteDB",
			dialect:   platform.YugabyteDB,
			document:  declarations + "CREATE TABLE t (id int PRIMARY KEY, m mood DEFAULT 'x'::mood, n int DEFAULT f(1));\n",
			qualified: qualifiedDeclarations + "CREATE TABLE app.t (id int PRIMARY KEY, m app.mood DEFAULT 'x'::app.mood, n int DEFAULT app.f(1));\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			want, _, err := sqlschema.Read([]byte(row.qualified), row.dialect)
			c.Assert(err, qt.IsNil)

			got, _, err := sqlschema.Read([]byte(row.document), row.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

// TestRead_SearchPath_CallsAndCasts_KeepsNamesTheFileDoesNotDeclare reads a
// document whose calls and casts after the path name a built-in function or
// type, a function of another schema, or a name the file does not declare,
// as the document that writes them as they stand: a built-in is found in
// pg_catalog in every session, and nothing in the text says where an
// undeclared function is. Measured on PostgreSQL 19 with psql: after `SET
// search_path TO app`, `CREATE TYPE json AS ENUM ('x')` creates app.json, and
// a column of type json is pg_catalog.json, because pg_catalog comes first.
func TestRead_SearchPath_CallsAndCasts_KeepsNamesTheFileDoesNotDeclare(t *testing.T) {
	rows := []struct {
		name      string
		document  string
		qualified string
	}{
		{
			name: "built-in calls and casts",
			document: "SET search_path TO app;\nCREATE TYPE mood AS ENUM ('x');\n" +
				"CREATE TABLE t (id int PRIMARY KEY, s text DEFAULT lower('X')::text, n numeric DEFAULT CAST(1 AS numeric));\n",
			qualified: "CREATE TYPE app.mood AS ENUM ('x');\n" +
				"CREATE TABLE app.t (id int PRIMARY KEY, s text DEFAULT lower('X')::text, n numeric DEFAULT CAST(1 AS numeric));\n",
		},
		{
			name:      "an enum named like a built-in type",
			document:  "SET search_path TO app;\nCREATE TYPE json AS ENUM ('x');\nCREATE TABLE t (id int PRIMARY KEY, j json);\n",
			qualified: "CREATE TYPE app.json AS ENUM ('x');\nCREATE TABLE app.t (id int PRIMARY KEY, j json);\n",
		},
		{
			name: "a function of another schema",
			document: "CREATE FUNCTION other.g() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;\n" +
				"SET search_path TO app;\nCREATE TABLE t (id int PRIMARY KEY, n int DEFAULT g());\n",
			qualified: "CREATE FUNCTION other.g() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;\n" +
				"CREATE TABLE app.t (id int PRIMARY KEY, n int DEFAULT g());\n",
		},
		{
			name:      "an undeclared function",
			document:  "SET search_path TO app;\nCREATE TABLE t (id int PRIMARY KEY, n int DEFAULT h());\n",
			qualified: "CREATE TABLE app.t (id int PRIMARY KEY, n int DEFAULT h());\n",
		},
		{
			name: "a name in a string",
			document: "SET search_path TO app;\nCREATE FUNCTION f() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;\n" +
				"CREATE TABLE t (id int PRIMARY KEY, s text DEFAULT 'f()');\n",
			qualified: "CREATE FUNCTION app.f() RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;\n" +
				"CREATE TABLE app.t (id int PRIMARY KEY, s text DEFAULT 'f()');\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			want, _, err := sqlschema.Read([]byte(row.qualified), platform.Postgres)
			c.Assert(err, qt.IsNil)

			got, _, err := sqlschema.Read([]byte(row.document), platform.Postgres)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

// shadowingDeclaration declares lower(text) in app after the path, under the
// name of a function pg_catalog holds.
const shadowingDeclaration = "SET search_path TO app;\n" +
	"CREATE FUNCTION lower(s text) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT 'mine' $$;\n"

// TestRead_SearchPath_ABuiltInName_HappyPath reads a document that declares a
// function in the path's schema under a built-in function's name and calls
// it with its schema written, or not at all, as the document that writes
// every name with its schema.
func TestRead_SearchPath_ABuiltInName_HappyPath(t *testing.T) {
	rows := []struct {
		name      string
		document  string
		qualified string
	}{
		{
			name:      "no call",
			document:  shadowingDeclaration + "CREATE TABLE t (id int PRIMARY KEY, s text);\n",
			qualified: "CREATE FUNCTION app.lower(s text) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT 'mine' $$;\nCREATE TABLE app.t (id int PRIMARY KEY, s text);\n",
		},
		{
			name:     "calls written with a schema",
			document: shadowingDeclaration + "CREATE TABLE t (id int PRIMARY KEY, s text DEFAULT app.lower('X'), u text DEFAULT pg_catalog.lower('X'));\n",
			qualified: "CREATE FUNCTION app.lower(s text) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT 'mine' $$;\n" +
				"CREATE TABLE app.t (id int PRIMARY KEY, s text DEFAULT app.lower('X'), u text DEFAULT pg_catalog.lower('X'));\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			want, _, err := sqlschema.Read([]byte(row.qualified), platform.Postgres)
			c.Assert(err, qt.IsNil)

			got, _, err := sqlschema.Read([]byte(row.document), platform.Postgres)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

// TestRead_SearchPath_ABuiltInName_FailurePath pins the refusal of a call by
// one part, after the path, of a function the document declares in the
// path's schema under the name of a function pg_catalog holds, wherever the
// call stands. Measured on PostgreSQL 19 with psql: after `SET search_path TO
// app`, with app.lower(text) and app.lower(integer) declared, a default
// lower('X'::text) keeps pg_catalog.lower and a default lower(1) keeps
// app.lower(1), so neither spelling is right for every call.
func TestRead_SearchPath_ABuiltInName_FailurePath(t *testing.T) {
	const refusal = `.*lower is called by one name part after the search path selected app, where the file declares a function of ` +
		`that name, and pg_catalog holds one too; the server searches pg_catalog first, and the types of the call's ` +
		`arguments decide which one binds, which the reader does not follow; write app.lower or pg_catalog.lower`
	rows := []struct {
		name, dialect, document string
	}{
		{name: "a default", dialect: platform.Postgres, document: shadowingDeclaration + "CREATE TABLE t (id int, s text DEFAULT lower('X'::text));\n"},
		{name: "a check", dialect: platform.Postgres, document: shadowingDeclaration + "CREATE TABLE t (s text CHECK (lower(s) = s));\n"},
		{name: "an index", dialect: platform.Postgres, document: shadowingDeclaration + "CREATE TABLE t (s text);\nCREATE INDEX t_s ON t (lower(s));\n"},
		{name: "an index condition", dialect: platform.Postgres, document: shadowingDeclaration + "CREATE TABLE t (s text);\nCREATE INDEX t_s ON t (s) WHERE lower(s) <> '';\n"},
		{name: "a generated column", dialect: platform.Postgres, document: shadowingDeclaration + "CREATE TABLE t (s text, g text GENERATED ALWAYS AS (lower(s)) STORED);\n"},
		{name: "a view", dialect: platform.Postgres, document: shadowingDeclaration + "CREATE VIEW v AS SELECT lower('X') AS x;\n"},
		{name: "another argument type", dialect: platform.Postgres, document: "SET search_path TO app;\n" +
			"CREATE FUNCTION lower(i int) RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT 'int' $$;\nCREATE TABLE t (n int, s text DEFAULT lower(n));\n"},
		{name: "declared with its schema before the path", dialect: platform.Postgres, document: "CREATE FUNCTION app.lower(s text) RETURNS text LANGUAGE sql " +
			"IMMUTABLE AS $$ SELECT 'mine' $$;\nSET search_path TO app;\nCREATE TABLE t (s text DEFAULT lower('X'));\n"},
		{name: "YugabyteDB", dialect: platform.YugabyteDB, document: shadowingDeclaration + "CREATE TABLE t (id int, s text DEFAULT lower('X'::text));\n"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, statements, err := sqlschema.Read([]byte(row.document), row.dialect)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, refusal)
			c.Assert(got.Tables, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}
