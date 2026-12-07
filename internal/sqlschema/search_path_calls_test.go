package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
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
