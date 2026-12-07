package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/sqlschema"
)

// TestRead_SearchPathOfSeveralSchemas_HappyPath reads a PostgreSQL document
// that sets a search path of several schemas as the document that writes each
// name with the schema the server takes. A name a statement creates goes into
// the first schema of the path, where the document shows it to exist, and a
// name a statement finds takes the first schema of the path in which the
// document declares it. Measured on PostgreSQL 19.0 with psql, after `CREATE
// SCHEMA app; CREATE TABLE public.u (id int PRIMARY KEY); SET search_path TO
// app, public`: CREATE TABLE t creates app.t, a key REFERENCES u references
// public.u until app.u is declared and app.u after, and the defaults f() and
// nextval('s') keep app.f() and app.s.
func TestRead_SearchPathOfSeveralSchemas_HappyPath(t *testing.T) {
	rows := []struct {
		name      string
		document  string
		qualified string
	}{
		{
			name: "objects created in the first schema",
			document: "CREATE SCHEMA app;\nSET search_path TO app, public;\n" +
				"CREATE TABLE t (id int PRIMARY KEY);\n" +
				"CREATE SEQUENCE s;\n" +
				"CREATE VIEW v AS SELECT 1 AS x;\n" +
				"CREATE MATERIALIZED VIEW m AS SELECT 1 AS x;\n" +
				"CREATE TYPE mood AS ENUM ('x');\n" +
				"CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n",
			qualified: "CREATE SCHEMA app;\n" +
				"CREATE TABLE app.t (id int PRIMARY KEY);\n" +
				"CREATE SEQUENCE app.s;\n" +
				"CREATE VIEW app.v AS SELECT 1 AS x;\n" +
				"CREATE MATERIALIZED VIEW app.m AS SELECT 1 AS x;\n" +
				"CREATE TYPE app.mood AS ENUM ('x');\n" +
				"CREATE FUNCTION app.f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n",
		},
		{
			name:      "a first schema that is the default schema",
			document:  "SET search_path TO public, app;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE public.t (id int);\n",
		},
		{
			name:      "a first schema the file declares an object in",
			document:  "CREATE TABLE app.x (id int);\nSET search_path TO app, public;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE app.x (id int);\nCREATE TABLE app.t (id int);\n",
		},
		{
			name: "a key that references a table of the second schema",
			document: "CREATE SCHEMA app;\nCREATE TABLE u (id int PRIMARY KEY);\nSET search_path TO app, public;\n" +
				"CREATE TABLE c (u_id int REFERENCES u (id));\n",
			qualified: "CREATE SCHEMA app;\nCREATE TABLE u (id int PRIMARY KEY);\n" +
				"CREATE TABLE app.c (u_id int REFERENCES public.u (id));\n",
		},
		{
			name: "a key that references the table the first schema declares",
			document: "CREATE SCHEMA app;\nCREATE TABLE u (id int PRIMARY KEY);\nSET search_path TO app, public;\n" +
				"CREATE TABLE u (id int PRIMARY KEY);\nCREATE TABLE c (u_id int REFERENCES u (id));\n",
			qualified: "CREATE SCHEMA app;\nCREATE TABLE u (id int PRIMARY KEY);\n" +
				"CREATE TABLE app.u (id int PRIMARY KEY);\nCREATE TABLE app.c (u_id int REFERENCES app.u (id));\n",
		},
		{
			name: "a table that references itself",
			document: "CREATE SCHEMA app;\nSET search_path TO app, public;\n" +
				"CREATE TABLE n (id int PRIMARY KEY, parent int REFERENCES n (id));\n",
			qualified: "CREATE SCHEMA app;\n" +
				"CREATE TABLE app.n (id int PRIMARY KEY, parent int REFERENCES app.n (id));\n",
		},
		{
			name: "the tables later statements find",
			document: "CREATE SCHEMA app;\nCREATE TABLE u (id int PRIMARY KEY);\nSET search_path TO app, public;\n" +
				"ALTER TABLE u ADD COLUMN name text;\n" +
				"CREATE INDEX u_name ON u (name);\n" +
				"COMMENT ON TABLE u IS 'users';\n" +
				"COMMENT ON COLUMN u.name IS 'the name';\n" +
				"COMMENT ON INDEX u_name IS 'by name';\n" +
				"CREATE SEQUENCE public.s OWNED BY u.id;\n",
			qualified: "CREATE SCHEMA app;\nCREATE TABLE u (id int PRIMARY KEY);\n" +
				"ALTER TABLE public.u ADD COLUMN name text;\n" +
				"CREATE INDEX u_name ON public.u (name);\n" +
				"COMMENT ON TABLE public.u IS 'users';\n" +
				"COMMENT ON COLUMN public.u.name IS 'the name';\n" +
				"COMMENT ON INDEX public.u_name IS 'by name';\n" +
				"CREATE SEQUENCE public.s OWNED BY public.u.id;\n",
		},
		{
			name: "a view body",
			document: "CREATE SCHEMA app;\nCREATE TABLE u (id int);\nCREATE TABLE app.w (id int);\nSET search_path TO app, public;\n" +
				"CREATE VIEW v AS SELECT u.id FROM u JOIN w ON w.id = u.id JOIN pg_class ON false;\n",
			qualified: "CREATE SCHEMA app;\nCREATE TABLE u (id int);\nCREATE TABLE app.w (id int);\n" +
				"CREATE VIEW app.v AS SELECT u.id FROM \"public\".u JOIN \"app\".w ON w.id = u.id JOIN pg_class ON false;\n",
		},
		{
			name: "calls, casts and sequences",
			document: "CREATE SCHEMA app;\nCREATE TYPE mood AS ENUM ('x');\nSET search_path TO app, public;\n" +
				"CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\nCREATE SEQUENCE s;\n" +
				"CREATE TABLE w (x int DEFAULT f(), y bigint DEFAULT nextval('s'), m mood DEFAULT 'x'::mood, z text DEFAULT lower('A'));\n",
			qualified: "CREATE SCHEMA app;\nCREATE TYPE mood AS ENUM ('x');\n" +
				"CREATE FUNCTION app.f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\nCREATE SEQUENCE app.s;\n" +
				"CREATE TABLE app.w (x int DEFAULT app.f(), y bigint DEFAULT nextval('app.s'), m public.mood DEFAULT 'x'::public.mood, " +
				"z text DEFAULT lower('A'));\n",
		},
		{
			name:      "a quoted first schema",
			document:  "CREATE SCHEMA \"App\";\nSET search_path TO \"App\", public;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE SCHEMA \"App\";\nCREATE TABLE \"App\".t (id int);\n",
		},
		{
			name: "a grant on a table of the second schema",
			document: "CREATE SCHEMA app;\nCREATE TABLE u (id int);\nSET search_path TO app, public;\n" +
				"GRANT SELECT ON u TO reader;\n",
			qualified: "CREATE SCHEMA app;\nCREATE TABLE u (id int);\nGRANT SELECT ON public.u TO reader;\n",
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

// TestRead_SearchPathOfSeveralSchemas_FailurePath refuses a name of one part
// after a search path of several schemas where the server's answer turns on
// something the document does not say: whether the first schema exists, or
// which schema holds a name the document does not declare. Measured on
// PostgreSQL 19.0: with no CREATE SCHEMA app, `SET search_path TO app,
// public; CREATE TABLE t (id int)` creates public.t on a database that has no
// app, and app.t on one that has.
func TestRead_SearchPathOfSeveralSchemas_FailurePath(t *testing.T) {
	rows := []struct {
		name     string
		document string
		wantErr  string
	}{
		{
			name:     "a first schema the file does not create",
			document: "SET search_path TO app, public;\nCREATE TABLE t (id int);\n",
			wantErr: `line 2, column 14: unsupported feature: t is created in the first schema of the path ` +
				`SET search_path TO app, public sets that exists; the file does not create app before this statement, so ` +
				`the reader does not know whether the server holds it; create the schema in the file first, or qualify the name`,
		},
		{
			name:     "a schema created after the table",
			document: "SET search_path TO app, public;\nCREATE TABLE t (id int);\nCREATE SCHEMA app;\n",
			wantErr:  `line 2, column 14: unsupported feature: t is created in the first schema of the path .*`,
		},
		{
			name:     "a table a key references that the file does not declare",
			document: "CREATE SCHEMA app;\nSET search_path TO app, public;\nCREATE TABLE c (u_id int REFERENCES u (id));\n",
			wantErr: `line 3, column 37: expected foreign key reference: unsupported feature: u is found along the path SET search_path TO app, public sets, ` +
				`and the file declares no relation of that name in any schema of it; the server takes the first schema of ` +
				`the path that holds one, which the reader does not know; qualify the name`,
		},
		{
			name:     "a table ALTER TABLE names that the file does not declare",
			document: "CREATE SCHEMA app;\nSET search_path TO app, public;\nALTER TABLE u ADD COLUMN x int;\n",
			wantErr:  `line 3, column 13: unsupported feature: u is found along the path .*`,
		},
		{
			name:     "a table a comment names that the file does not declare",
			document: "CREATE SCHEMA app;\nSET search_path TO app, public;\nCOMMENT ON TABLE u IS 'x';\n",
			wantErr:  `line 3, column 18: unsupported feature: u is found along the path .*`,
		},
		{
			name:     "a type a comment names as a table",
			document: "CREATE SCHEMA app;\nCREATE TYPE u AS ENUM ('x');\nSET search_path TO app, public;\nCOMMENT ON TABLE u IS 'x';\n",
			wantErr:  `line 4, column 18: unsupported feature: u is found along the path .*`,
		},
		{
			name:     "a sequence a default names that the file does not declare",
			document: "CREATE SCHEMA app;\nSET search_path TO app, public;\nCREATE TABLE w (y bigint DEFAULT nextval('s'));\n",
			wantErr:  `(?s).*s is found along the path SET search_path TO app, public sets, and the file declares no relation.*`,
		},
		{
			name: "a LANGUAGE sql body that reads a relation by one part",
			document: "CREATE SCHEMA app;\nSET search_path TO app, public;\nCREATE TABLE t (id int);\n" +
				"CREATE FUNCTION g() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM t $$;\n",
			wantErr: `(?s).*the LANGUAGE sql body of app\.g names t by a name of one part after SET search_path TO app, public; ` +
				`the server checks the body along that path.*`,
		},
		{
			name: "a function of the path that pg_catalog holds too",
			document: "CREATE SCHEMA app;\nSET search_path TO app, public;\nCREATE FUNCTION lower(int) RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n" +
				"CREATE TABLE w (z int DEFAULT lower(1));\n",
			wantErr: `(?s).*lower is called by one name part after SET search_path TO app, public, where the file declares a ` +
				`function of that name in app, and pg_catalog holds one too.*write app\.lower or pg_catalog\.lower`,
		},
		{
			name:     "a statement whose names the reader does not look up along the path",
			document: "CREATE SCHEMA app;\nCREATE SEQUENCE app.s;\nSET search_path TO app, public;\nALTER SEQUENCE s OWNED BY NONE;\n",
			wantErr:  `(?s).*SET search_path TO app, public names more than one schema.*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, _, err := sqlschema.Read([]byte(row.document), platform.Postgres)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(got.Tables, qt.HasLen, 0)
		})
	}
}
