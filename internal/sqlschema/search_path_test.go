package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/sqlschema"
)

// TestRead_SearchPath_HappyPath reads a PostgreSQL document that sets the
// search path as the document that writes every name the server would create
// or find with its schema: each row's document and its qualified spelling
// read as one schema. Measured on PostgreSQL 19: after `SET search_path TO
// srb_b_a`, CREATE TABLE t1 creates srb_b_a.t1. Read without the path, every
// object landed in the default schema.
func TestRead_SearchPath_HappyPath(t *testing.T) {
	rows := []struct {
		name      string
		document  string
		qualified string
	}{
		{
			name: "a bare drop index follows the path",
			document: "CREATE SCHEMA a; CREATE TABLE public.t (id int); CREATE INDEX i ON public.t (id);\n" +
				"SET search_path TO a; CREATE TABLE t (id int); CREATE INDEX i ON t (id); DROP INDEX i;",
			qualified: "CREATE SCHEMA a; CREATE TABLE public.t (id int); CREATE INDEX i ON public.t (id);\n" +
				"CREATE TABLE a.t (id int);",
		},
		{
			name:      "a sequence default in a schema with a dollar sign",
			document:  "CREATE SCHEMA app$prod; SET search_path TO app$prod; CREATE SEQUENCE s; CREATE TABLE t (id int DEFAULT nextval('s'));",
			qualified: "CREATE SCHEMA app$prod; CREATE SEQUENCE app$prod.s; CREATE TABLE app$prod.t (id int DEFAULT nextval('app$prod.s'));",
		},
		{
			name: "a path of one schema",
			document: "CREATE SCHEMA a;\nSET search_path TO a;\n" +
				"CREATE TABLE t (id int PRIMARY KEY);\n" +
				"CREATE TABLE u (id int PRIMARY KEY, t_id int REFERENCES t (id));\n" +
				"CREATE INDEX u_t ON u (t_id);\n" +
				"ALTER TABLE u ADD COLUMN name text;\n" +
				"CREATE SEQUENCE s;\n" +
				"CREATE VIEW v AS SELECT 1 AS x;\n" +
				"CREATE MATERIALIZED VIEW m AS SELECT 1 AS x;\n",
			qualified: "CREATE SCHEMA a;\n" +
				"CREATE TABLE a.t (id int PRIMARY KEY);\n" +
				"CREATE TABLE a.u (id int PRIMARY KEY, t_id int REFERENCES a.t (id));\n" +
				"CREATE INDEX u_t ON a.u (t_id);\n" +
				"ALTER TABLE a.u ADD COLUMN name text;\n" +
				"CREATE SEQUENCE a.s;\n" +
				"CREATE VIEW a.v AS SELECT 1 AS x;\n" +
				"CREATE MATERIALIZED VIEW a.m AS SELECT 1 AS x;\n",
		},
		{
			name:      "a function",
			document:  "SET search_path TO a;\nCREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n",
			qualified: "CREATE FUNCTION a.f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n",
		},
		{
			name: "a replaced function and a procedure",
			document: "SET search_path TO a;\nCREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n" +
				"CREATE PROCEDURE p() LANGUAGE sql AS $$ SELECT 1 $$;\n",
			qualified: "CREATE OR REPLACE FUNCTION a.f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n" +
				"CREATE PROCEDURE a.p() LANGUAGE sql AS $$ SELECT 1 $$;\n",
		},
		{
			name:      "an enum type",
			document:  "SET search_path TO a;\nCREATE TYPE mood AS ENUM ('x');\nCREATE TABLE t (m mood);\n",
			qualified: "CREATE TYPE a.mood AS ENUM ('x');\nCREATE TABLE a.t (m a.mood);\n",
		},
		{
			name: "grants on a table, a sequence and a routine, and on the schema",
			document: "CREATE TABLE t (id int);\nCREATE SCHEMA a;\nSET search_path TO a;\n" +
				"CREATE TABLE t (id int);\nCREATE SEQUENCE s;\n" +
				"CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n" +
				"GRANT SELECT ON t TO r;\nGRANT USAGE ON SEQUENCE s TO r;\n" +
				"GRANT EXECUTE ON FUNCTION f() TO r;\nGRANT USAGE ON SCHEMA a TO r;\n",
			qualified: "CREATE TABLE t (id int);\nCREATE SCHEMA a;\n" +
				"CREATE TABLE a.t (id int);\nCREATE SEQUENCE a.s;\n" +
				"CREATE FUNCTION a.f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n" +
				"GRANT SELECT ON a.t TO r;\nGRANT USAGE ON SEQUENCE a.s TO r;\n" +
				"GRANT EXECUTE ON FUNCTION a.f() TO r;\nGRANT USAGE ON SCHEMA a TO r;\n",
		},
		{
			name:      "SESSION and a string constant",
			document:  "SET SESSION search_path = 'a';\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE a.t (id int);\n",
		},
		{
			name:      "a quoted schema keeps its case",
			document:  "SET search_path TO \"App\";\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE \"App\".t (id int);\n",
		},
		{
			name:      "a trailing pg_catalog",
			document:  "SET search_path TO a, pg_catalog;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE a.t (id int);\n",
		},
		{
			name:      "the default schema alone, as pg_dump wrote it before version 10.3",
			document:  "SET search_path = public, pg_catalog;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE public.t (id int);\n",
		},
		{
			name:      "the server's default path",
			document:  "SET search_path TO a;\nSET search_path TO \"$user\", public;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE t (id int);\n",
		},
		{
			name:      "DEFAULT selects the default path",
			document:  "SET search_path TO a;\nSET search_path TO DEFAULT;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE t (id int);\n",
		},
		{
			name:      "RESET selects the default path",
			document:  "SET search_path TO a;\nRESET search_path;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE t (id int);\n",
		},
		{
			name:      "RESET ALL selects the default path",
			document:  "SET search_path TO a;\nRESET ALL;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE t (id int);\n",
		},
		{
			name:      "a later path replaces an unfollowed one",
			document:  "SET search_path TO a, b;\nSET search_path TO b;\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE b.t (id int);\n",
		},
		{
			name:      "a set_config value",
			document:  "SELECT pg_catalog.set_config('search_path', 'A', false);\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE a.t (id int);\n",
		},
		{
			name:      "pg_dump's empty path before qualified names",
			document:  "SELECT pg_catalog.set_config('search_path', '', false);\nCREATE TABLE public.t (id int);\n",
			qualified: "CREATE TABLE public.t (id int);\n",
		},
		{
			name:      "pg_dump's empty path before a schema's owner",
			document:  "SELECT pg_catalog.set_config('search_path', '', false);\nCREATE SCHEMA app;\nALTER SCHEMA app OWNER TO postgres;\nCREATE TABLE app.t (id int);\n",
			qualified: "CREATE SCHEMA app;\nALTER SCHEMA app OWNER TO postgres;\nCREATE TABLE app.t (id int);\n",
		},
		{
			name:      "a path of two schemas before qualified names",
			document:  "SET search_path TO a, b;\nCREATE TABLE a.t (id int);\nCREATE TABLE b.u (id int);\n",
			qualified: "CREATE TABLE a.t (id int);\nCREATE TABLE b.u (id int);\n",
		},
		{
			name:      "SET LOCAL before qualified names",
			document:  "SET LOCAL search_path TO a;\nCREATE TABLE a.t (id int);\n",
			qualified: "CREATE TABLE a.t (id int);\n",
		},
		{
			name: "comments on objects found along the path",
			document: "CREATE TABLE t (id int, body text);\nCREATE SCHEMA a;\nSET search_path TO a;\n" +
				"CREATE TABLE t (id int, body text);\nCREATE INDEX i ON t (id);\nCREATE VIEW v AS SELECT 1 AS x;\n" +
				"ALTER TABLE t ADD CONSTRAINT k CHECK (id > 0);\n" +
				"COMMENT ON TABLE t IS 'on a';\nCOMMENT ON COLUMN t.body IS 'column of a';\n" +
				"COMMENT ON INDEX i IS 'index of a';\nCOMMENT ON VIEW v IS 'view of a';\n" +
				"COMMENT ON CONSTRAINT k ON t IS 'check of a';\nCOMMENT ON SCHEMA a IS 'schema';\n",
			qualified: "CREATE TABLE t (id int, body text);\nCREATE SCHEMA a;\n" +
				"CREATE TABLE a.t (id int, body text);\nCREATE INDEX i ON a.t (id);\nCREATE VIEW a.v AS SELECT 1 AS x;\n" +
				"ALTER TABLE a.t ADD CONSTRAINT k CHECK (id > 0);\n" +
				"COMMENT ON TABLE a.t IS 'on a';\nCOMMENT ON COLUMN a.t.body IS 'column of a';\n" +
				"COMMENT ON INDEX a.i IS 'index of a';\nCOMMENT ON VIEW a.v IS 'view of a';\n" +
				"COMMENT ON CONSTRAINT k ON a.t IS 'check of a';\nCOMMENT ON SCHEMA a IS 'schema';\n",
		},
		{
			name:      "a qualified comment target stays as written",
			document:  "CREATE TABLE t (id int);\nSET search_path TO a;\nCOMMENT ON TABLE public.t IS 'x';\n",
			qualified: "CREATE TABLE t (id int);\nCOMMENT ON TABLE public.t IS 'x';\n",
		},
		{
			name:      "another setting changes nothing",
			document:  "SET client_encoding = 'UTF8';\nSELECT pg_catalog.set_config('lock_timeout', '0', false);\nCREATE TABLE t (id int);\n",
			qualified: "CREATE TABLE t (id int);\n",
		},
		{
			name:      "a view body reads the path's table",
			document:  "SET search_path TO a;\nCREATE TABLE t (id int);\nCREATE VIEW v AS SELECT id FROM t;\n",
			qualified: "CREATE TABLE a.t (id int);\nCREATE VIEW a.v AS SELECT id FROM \"a\".t;\n",
		},
		{
			name:      "a view body keeps a pg_catalog relation",
			document:  "SET search_path TO a;\nCREATE VIEW v AS SELECT relname FROM pg_class;\n",
			qualified: "CREATE VIEW a.v AS SELECT relname FROM pg_class;\n",
		},
		{
			name:      "a materialized view body reads the path's table",
			document:  "SET search_path TO a;\nCREATE TABLE t (id int);\nCREATE MATERIALIZED VIEW mv AS SELECT id FROM t;\n",
			qualified: "CREATE TABLE a.t (id int);\nCREATE MATERIALIZED VIEW a.mv AS SELECT id FROM \"a\".t;\n",
		},
		{
			name:      "pg_dump's empty path before a qualified view body",
			document:  "SELECT pg_catalog.set_config('search_path', '', false);\nCREATE TABLE public.t (id int);\nCREATE VIEW public.v AS SELECT t.id FROM public.t;\n",
			qualified: "CREATE TABLE public.t (id int);\nCREATE VIEW public.v AS SELECT t.id FROM public.t;\n",
		},
		{
			name:      "a PL/pgSQL body keeps its names",
			document:  "SET search_path TO a;\nCREATE TABLE t (id int);\nCREATE FUNCTION g() RETURNS bigint LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM t); END $$;\n",
			qualified: "CREATE TABLE a.t (id int);\nCREATE FUNCTION a.g() RETURNS bigint LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM t); END $$;\n",
		},
		{
			name:      "a LANGUAGE sql body that qualifies its relation",
			document:  "SET search_path TO a;\nCREATE TABLE t (id int);\nCREATE FUNCTION g() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM a.t $$;\n",
			qualified: "CREATE TABLE a.t (id int);\nCREATE FUNCTION a.g() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM a.t $$;\n",
		},
		{
			name:      "pg_dump's empty path before a LANGUAGE sql body",
			document:  "SELECT pg_catalog.set_config('search_path', '', false);\nCREATE FUNCTION public.g() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM t $$;\n",
			qualified: "CREATE FUNCTION public.g() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM t $$;\n",
		},
		{
			name:      "pg_dump 10.2's serial column after a path of one schema",
			document:  "SET search_path = a, pg_catalog;\nCREATE TABLE orders (id integer NOT NULL);\nCREATE SEQUENCE orders_id_seq START WITH 1;\nALTER SEQUENCE orders_id_seq OWNED BY orders.id;\nALTER TABLE ONLY orders ALTER COLUMN id SET DEFAULT nextval('orders_id_seq'::regclass);\n",
			qualified: "CREATE TABLE a.orders (id integer NOT NULL);\nCREATE SEQUENCE a.orders_id_seq START WITH 1;\nALTER SEQUENCE a.orders_id_seq OWNED BY a.orders.id;\nALTER TABLE ONLY a.orders ALTER COLUMN id SET DEFAULT nextval('a.orders_id_seq'::regclass);\n",
		},
		{
			name:      "a sequence owned in CREATE SEQUENCE",
			document:  "SET search_path TO a;\nCREATE TABLE t (id int);\nCREATE SEQUENCE s OWNED BY t.id;\n",
			qualified: "CREATE TABLE a.t (id int);\nCREATE SEQUENCE a.s OWNED BY a.t.id;\n",
		},
		{
			name:      "ALTER INDEX renames the path's index",
			document:  "SET search_path TO a;\nCREATE TABLE t (id int);\nCREATE INDEX ti ON t (id);\nALTER INDEX ti RENAME TO tj;\n",
			qualified: "CREATE TABLE a.t (id int);\nCREATE INDEX ti ON a.t (id);\nALTER INDEX a.ti RENAME TO tj;\n",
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

// TestRead_SearchPath_PostgresFamily_HappyPath reads a CockroachDB and a
// YugabyteDB document that sets the search path as the document that writes
// each name with its schema. Measured on CockroachDB v26.4.2 and YugabyteDB
// 2026.1.2.0: after `SET search_path TO app`, CREATE TABLE t, CREATE VIEW v
// and a REFERENCES t clause create and find app.t, app.v and app.t.
// CockroachDB also keeps the body of a routine with app. in front of each
// table it reads or writes, in SQL and in PL/pgSQL; YugabyteDB keeps a
// PL/pgSQL body as written, as PostgreSQL does.
func TestRead_SearchPath_PostgresFamily_HappyPath(t *testing.T) {
	rows := []struct {
		name      string
		dialect   string
		document  string
		qualified string
	}{
		{
			name: "CockroachDB tables, a key and a view", dialect: platform.CockroachDB,
			document: "SET search_path TO a;\nCREATE TABLE t (id int PRIMARY KEY);\n" +
				"CREATE TABLE u (id int PRIMARY KEY, t_id int REFERENCES t (id));\nCREATE VIEW v AS SELECT id FROM t;\n",
			qualified: "CREATE TABLE a.t (id int PRIMARY KEY);\n" +
				"CREATE TABLE a.u (id int PRIMARY KEY, t_id int REFERENCES a.t (id));\nCREATE VIEW a.v AS SELECT id FROM \"a\".t;\n",
		},
		{
			name: "YugabyteDB tables, a key and a view", dialect: platform.YugabyteDB,
			document: "SET search_path TO a;\nCREATE TABLE t (id int PRIMARY KEY);\n" +
				"CREATE TABLE u (id int PRIMARY KEY, t_id int REFERENCES t (id));\nCREATE VIEW v AS SELECT id FROM t;\n",
			qualified: "CREATE TABLE a.t (id int PRIMARY KEY);\n" +
				"CREATE TABLE a.u (id int PRIMARY KEY, t_id int REFERENCES a.t (id));\nCREATE VIEW a.v AS SELECT id FROM \"a\".t;\n",
		},
		{
			name: "a CockroachDB SQL function that reads a table", dialect: platform.CockroachDB,
			document: "SET search_path TO a;\nCREATE TABLE t2 (id int PRIMARY KEY);\n" +
				"CREATE FUNCTION g() RETURNS INT LANGUAGE SQL AS $$ SELECT count(*) FROM t2 $$;\n",
			qualified: "CREATE TABLE a.t2 (id int PRIMARY KEY);\n" +
				"CREATE FUNCTION a.g() RETURNS INT LANGUAGE SQL AS $$ SELECT count(*) FROM \"a\".t2 $$;\n",
		},
		{
			name: "a CockroachDB procedure that writes a table", dialect: platform.CockroachDB,
			document: "SET search_path TO a;\nCREATE TABLE t2 (id int PRIMARY KEY);\n" +
				"CREATE PROCEDURE pr() LANGUAGE SQL AS $$ INSERT INTO t2 VALUES (3) $$;\n",
			qualified: "CREATE TABLE a.t2 (id int PRIMARY KEY);\n" +
				"CREATE PROCEDURE a.pr() LANGUAGE SQL AS $$ INSERT INTO \"a\".t2 VALUES (3) $$;\n",
		},
		{
			name: "a CockroachDB PL/pgSQL function", dialect: platform.CockroachDB,
			document: "SET search_path TO a;\nCREATE TABLE t2 (id int PRIMARY KEY);\n" +
				"CREATE FUNCTION k() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM t2); END $$;\n",
			qualified: "CREATE TABLE a.t2 (id int PRIMARY KEY);\n" +
				"CREATE FUNCTION a.k() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM \"a\".t2); END $$;\n",
		},
		{
			name: "a YugabyteDB PL/pgSQL function", dialect: platform.YugabyteDB,
			document: "SET search_path TO a;\nCREATE TABLE t2 (id int PRIMARY KEY);\n" +
				"CREATE FUNCTION k() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM t2); END $$;\n",
			qualified: "CREATE TABLE a.t2 (id int PRIMARY KEY);\n" +
				"CREATE FUNCTION a.k() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM t2); END $$;\n",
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

// TestRead_SearchPath_PostgresFamily_FailurePath refuses a name of one part
// where the server refuses it or reads it along another path. Measured on
// CockroachDB v26.4.2: after a SET search_path to the empty string, CREATE
// TABLE fails with 42602; on YugabyteDB 2026.1.2.0 it fails with "no schema
// has been selected to create in". A YugabyteDB LANGUAGE sql body is checked along the path
// and read along the caller's, as PostgreSQL's is.
func TestRead_SearchPath_PostgresFamily_FailurePath(t *testing.T) {
	rows := []struct {
		name     string
		dialect  string
		document string
		wantErr  string
	}{
		{
			name: "a CockroachDB empty path", dialect: platform.CockroachDB,
			document: "SET search_path = '';\nCREATE TABLE t (id int PRIMARY KEY);\n",
			wantErr:  `(?s).*SET search_path = '' selects no schema.*`,
		},
		{
			name: "a YugabyteDB empty path", dialect: platform.YugabyteDB,
			document: "SET search_path = '';\nCREATE TABLE t (id int PRIMARY KEY);\n",
			wantErr:  `(?s).*SET search_path = '' selects no schema.*`,
		},
		{
			name: "a CockroachDB function body after a path of two schemas", dialect: platform.CockroachDB,
			document: "SET search_path TO a, b;\nCREATE FUNCTION a.g() RETURNS INT LANGUAGE SQL AS $$ SELECT count(*) FROM t2 $$;\n",
			wantErr:  `(?s).*t2 is found along the path SET search_path TO a, b sets, and the file declares no relation of that name.*`,
		},
		{
			name: "a YugabyteDB LANGUAGE sql body", dialect: platform.YugabyteDB,
			document: "SET search_path TO a;\nCREATE TABLE t2 (id int PRIMARY KEY);\n" +
				"CREATE FUNCTION g() RETURNS INT LANGUAGE SQL AS $$ SELECT count(*) FROM t2 $$;\n",
			wantErr: `(?s).*the LANGUAGE sql body of a\.g names t2 by a name of one part after the search path selected a.*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			got, _, err := sqlschema.Read([]byte(row.document), row.dialect)
			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(got.Tables, qt.HasLen, 0)
		})
	}
}

// TestRead_SearchPath_FailurePath refuses a name of one part after a search
// path the reader cannot follow, and names the statement that set it. The
// rows the server refuses were measured on PostgreSQL 19: an empty path
// answers `no schema has been selected to create in`, and pg_catalog first
// answers `permission denied to create "pg_catalog.t10"`. After "$user", a
// the server creates in the schema of the role's name when it exists.
func TestRead_SearchPath_FailurePath(t *testing.T) {
	rows := []struct {
		name     string
		document string
		wantErr  string
	}{
		{
			name:     "a path of two schemas whose first the file does not create",
			document: "SET search_path TO a, b;\nCREATE TABLE t (id int);\n",
			wantErr: `line 2, column 14: unsupported feature: t is created in the first schema of the path SET search_path TO a, b ` +
				`sets that exists; the file does not create a before this statement, so the reader does not know whether the ` +
				`server holds it; create the schema in the file first, or qualify the name`,
		},
		{
			name:     "a path whose first schema may not exist",
			document: "SET search_path TO missing, public;\nCREATE VIEW v AS SELECT 1 AS x;\n",
			wantErr:  `(?s).*v is created in the first schema of the path SET search_path TO missing, public sets that exists.*`,
		},
		{
			name:     "an empty path",
			document: "SET search_path = '';\nCREATE TABLE t (id int);\n",
			wantErr:  `(?s).*SET search_path = '' selects no schema.*no schema has been selected to create in.*`,
		},
		{
			name:     "only $user",
			document: "SET search_path TO \"$user\";\nCREATE SEQUENCE s;\n",
			wantErr:  `(?s).*SET search_path TO "\$user" names "\$user", the schema named after the role.*`,
		},
		{
			name:     "$user before another schema",
			document: "SET search_path TO \"$user\", a, pg_catalog;\nCREATE TABLE t (id int);\n",
			wantErr:  `(?s).*names "\$user", the schema named after the role.*`,
		},
		{
			name:     "pg_catalog first",
			document: "SET search_path TO pg_catalog, a;\nCREATE TABLE t (id int);\n",
			wantErr:  `(?s).*SET search_path TO pg_catalog, a creates an object of one name part in pg_catalog.*`,
		},
		{
			name:     "pg_temp first",
			document: "SET search_path TO pg_temp, a;\nCREATE TABLE t (id int);\n",
			wantErr:  `(?s).*creates an object of one name part in pg_temp.*`,
		},
		{
			name:     "SET LOCAL",
			document: "SET LOCAL search_path TO a;\nCREATE TABLE t (id int);\n",
			wantErr:  `(?s).*SET LOCAL search_path TO a lasts until its transaction ends.*`,
		},
		{
			name:     "a set_config local to its transaction",
			document: "SELECT set_config('search_path', 'a', true);\nCREATE TABLE t (id int);\n",
			wantErr:  `(?s).*set_config\('search_path', 'a', true\) lasts until its transaction ends.*`,
		},
		{
			name:     "a set_config that computes its value",
			document: "SELECT set_config('search_path', 'a' || ',b', false);\nCREATE TABLE t (id int);\n",
			wantErr:  `(?s).*sets the search path in a form the reader does not read.*`,
		},
		{
			name:     "a LANGUAGE sql body that reads the path's table by one part",
			document: "SET search_path TO a;\nCREATE TABLE t (id int);\nCREATE FUNCTION g() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM t $$;\n",
			wantErr:  `(?s).*the LANGUAGE sql body of a\.g names t by a name of one part after the search path selected a.*`,
		},
		{
			name:     "a LANGUAGE sql procedure that writes the path's table by one part",
			document: "SET search_path TO a;\nCREATE TABLE t (id int);\nCREATE PROCEDURE pr() LANGUAGE sql AS $$ INSERT INTO t VALUES (3) $$;\n",
			wantErr:  `(?s).*the LANGUAGE sql body of a\.pr names t by a name of one part after the search path selected a.*`,
		},
		{
			name:     "a view body after a path of two schemas",
			document: "SET search_path TO a, b;\nCREATE VIEW a.v AS SELECT id FROM t;\n",
			wantErr: `line 2, column 19: unsupported feature: t is found along the path SET search_path TO a, b sets, and the ` +
				`file declares no relation of that name in any schema of it; the server takes the first schema of the path ` +
				`that holds one, which the reader does not know; qualify the name`,
		},
		{
			name:     "ALTER SEQUENCE after a path of two schemas",
			document: "CREATE SEQUENCE a.s;\nSET search_path TO a, b;\nALTER SEQUENCE s OWNED BY NONE;\n",
			wantErr:  `(?s).*SET search_path TO a, b names more than one schema.*`,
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
