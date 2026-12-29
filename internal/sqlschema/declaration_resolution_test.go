package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlschema"
)

func TestReadRelationResolution(t *testing.T) {
	for _, tc := range []struct{ name, dialect, prefix, input, want string }{
		{"trailing comma", "sqlserver", "", "CREATE TABLE t(a int,);", "CREATE TABLE t(a int);"},
		{"trailing comma", "clickhouse", "", "CREATE TABLE t(a Int32,) ENGINE=Memory;", "CREATE TABLE t(a Int32) ENGINE=Memory;"},
		{"drop table", "postgres", "CREATE SCHEMA app; CREATE TABLE app.u(id int PRIMARY KEY); CREATE TABLE public.u(id int PRIMARY KEY); DROP TABLE app.u; SET search_path TO app,public;", "CREATE TABLE c(id int REFERENCES u(id));", "CREATE TABLE c(id int REFERENCES public.u(id));"},
		{"drop view", "postgres", "CREATE SCHEMA app; CREATE VIEW app.u AS SELECT 1 AS id; CREATE TABLE public.u(id int); DROP VIEW app.u; SET search_path TO app,public;", "CREATE VIEW v AS SELECT id FROM u;", "CREATE VIEW v AS SELECT id FROM \"public\".u;"},
		{"drop materialized view", "postgres", "CREATE SCHEMA app; CREATE MATERIALIZED VIEW app.u AS SELECT 1 AS id; CREATE TABLE public.u(id int); DROP MATERIALIZED VIEW app.u; SET search_path TO app,public;", "CREATE VIEW v AS SELECT id FROM u;", "CREATE VIEW v AS SELECT id FROM \"public\".u;"},
		{"drop index", "postgres", "CREATE SCHEMA app; CREATE TABLE app.t(i int); CREATE INDEX u ON app.t(i); CREATE TABLE public.u(id int); DROP INDEX app.u; SET search_path TO app,public;", "CREATE TABLE c(id int REFERENCES u(id));", "CREATE TABLE c(id int REFERENCES public.u(id));"},
		{"index visibility", "cockroachdb", "CREATE TABLE t(a int, INDEX k(a)); CREATE SCHEMA app; SET search_path=app,public; CREATE TABLE t(a int, INDEX k(a));", "ALTER INDEX t@k NOT VISIBLE;", "ALTER INDEX app.t@k NOT VISIBLE;"},
		{"owner on path", "postgres", "CREATE SCHEMA app; SET search_path TO app,public; CREATE VIEW v AS SELECT 1 AS x;", "ALTER VIEW v OWNER TO bob;", "ALTER VIEW app.v OWNER TO bob;"},
		{"view", "postgres", "CREATE VIEW v AS SELECT 1 AS x;", "ALTER TABLE v OWNER TO bob;", "ALTER VIEW v OWNER TO bob;"},
		{"materialized view", "postgres", "CREATE MATERIALIZED VIEW v AS SELECT 1 AS x;", "ALTER TABLE public.v OWNER TO bob;", "ALTER MATERIALIZED VIEW v OWNER TO bob;"},
		{"view comment", "postgres", "CREATE VIEW public.v AS SELECT 1 AS x;", "COMMENT ON VIEW v IS 'note';", "COMMENT ON VIEW public.v IS 'note';"},
		{"materialized comment", "postgres", "CREATE MATERIALIZED VIEW v AS SELECT 1 AS x;", "COMMENT ON MATERIALIZED VIEW public.v IS 'note';", "COMMENT ON MATERIALIZED VIEW v IS 'note';"},
		{"sequence comment", "postgres", "CREATE SEQUENCE s;", "COMMENT ON SEQUENCE public.s IS 'note';", "COMMENT ON SEQUENCE s IS 'note';"},
		{"type comment", "postgres", "CREATE TYPE e AS ENUM('a');", "COMMENT ON TYPE public.e IS 'note';", "COMMENT ON TYPE e IS 'note';"},
		{"function comment", "postgres", "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'select 1';", "COMMENT ON FUNCTION public.f() IS 'note';", "COMMENT ON FUNCTION f() IS 'note';"},
		{"constraint comment", "postgres", "CREATE TABLE t(a int, CONSTRAINT u UNIQUE(a));", "COMMENT ON CONSTRAINT u ON public.t IS 'note';", "COMMENT ON CONSTRAINT u ON t IS 'note';"},
		{"guarded add", "postgres", "CREATE TABLE t(a int);", "ALTER TABLE IF EXISTS ONLY t ADD IF NOT EXISTS b int; ALTER TABLE t ADD IF NOT EXISTS b int;", "ALTER TABLE t ADD COLUMN b int;"},
		{"absent table", "postgres", "CREATE TABLE t(a int);", "ALTER TABLE IF EXISTS absent ADD COLUMN b int; CREATE TABLE absent(b int);", "CREATE TABLE absent(b int);"},
		{"colliding serial sequence", "postgres", "CREATE TABLE users_id_seq(i int); CREATE TABLE users(id serial PRIMARY KEY);", "GRANT SELECT ON users_id_seq1 TO app;", "GRANT SELECT ON SEQUENCE users_id_seq1 TO app;"},
		{"serial revoke", "postgres", "CREATE TABLE users(id serial PRIMARY KEY); GRANT SELECT ON users_id_seq TO app;", "REVOKE SELECT ON SEQUENCE users_id_seq FROM app;", "REVOKE SELECT ON users_id_seq FROM app;"},
		{"serial grant", "postgres", "CREATE TABLE users(id serial PRIMARY KEY);", "GRANT SELECT ON users_id_seq TO app;", "GRANT SELECT ON SEQUENCE users_id_seq TO app;"},
		{"identity grant", "postgres", "CREATE TABLE users(id int GENERATED ALWAYS AS IDENTITY);", "GRANT SELECT ON users_id_seq TO app;", "GRANT SELECT ON SEQUENCE users_id_seq TO app;"},
		{"identity revoke", "postgres", "CREATE TABLE users(id int GENERATED ALWAYS AS IDENTITY (SEQUENCE NAME public.custom)); GRANT SELECT ON SEQUENCE public.custom TO app;", "REVOKE SELECT ON public.custom FROM app;", "REVOKE SELECT ON SEQUENCE public.custom FROM app;"},
		{"editionable procedure", "oracle", "", "CREATE OR REPLACE EDITIONABLE PROCEDURE p(a IN NUMBER) AS BEGIN NULL; END;\n/", "CREATE OR REPLACE PROCEDURE p(a IN NUMBER) AS BEGIN NULL; END;\n/"},
		{"editionable function", "oracle", "", "CREATE EDITIONABLE FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;", "CREATE FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;"},
		{"editionable trigger", "oracle", "CREATE TABLE t(a number);", "CREATE OR REPLACE EDITIONABLE TRIGGER tr AFTER INSERT ON t BEGIN NULL; END;", "CREATE OR REPLACE TRIGGER tr AFTER INSERT ON t BEGIN NULL; END;"},
	} {
		t.Run(tc.dialect+"/"+tc.name, func(t *testing.T) {
			c := qt.New(t)
			want, _, err := readWithOwners([]byte(tc.prefix+"\n"+tc.want), tc.dialect)
			c.Assert(err, qt.IsNil)
			got, _, err := readWithOwners([]byte(tc.prefix+"\n"+tc.input), tc.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

func TestReadCommentOnColumnWithDot(t *testing.T) {
	c := qt.New(t)
	db, _, err := sqlschema.Read([]byte(`CREATE TABLE t("a.b" int); COMMENT ON COLUMN t."a.b" IS 'note';`), "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields[0].Comment, qt.Equals, "note")
}

func TestReadImplicitPrimaryKey(t *testing.T) {
	for _, dialect := range []string{"postgres", "sqlite", "sqlserver", "oracle", "cockroachdb", "yugabytedb"} {
		for _, tc := range []struct{ name, child, parent, columns string }{
			{"inline", "CREATE TABLE c(a int REFERENCES p", "CREATE TABLE p(id int PRIMARY KEY);", "(id)"},
			{"composite", "CREATE TABLE c(a int,b int,FOREIGN KEY(a,b) REFERENCES p", "CREATE TABLE p(x int NOT NULL,y int NOT NULL, PRIMARY KEY(y,x));", "(y,x)"},
		} {
			t.Run(dialect+"/"+tc.name, func(t *testing.T) {
				c := qt.New(t)
				tail := " ON DELETE CASCADE);" + tc.parent
				want, _, err := readWithOwners([]byte(tc.child+tc.columns+tail), dialect)
				c.Assert(err, qt.IsNil)
				got, _, err := readWithOwners([]byte(tc.child+tail), dialect)
				c.Assert(err, qt.IsNil)
				c.Assert(got, qt.DeepEquals, want)
			})
		}
	}
}

func TestReadDeclarationRefusals(t *testing.T) {
	for _, tc := range []struct{ dialect, input, want string }{
		{"postgres", "CREATE TABLE t(i int,);", "after a comma"},
		{"mysql", "CREATE TABLE t(i int,);", "after a comma"},
		{"sqlite", "CREATE TABLE t(i int,);", "after a comma"},
		{"cockroachdb", "CREATE TABLE t(i int,);", "after a comma"},
		{"postgres", "CREATE TABLE p(id int); CREATE TABLE c(a int REFERENCES p);", "primary key.*p"},
		{"postgres", "CREATE TABLE p(a int,b int,PRIMARY KEY(a,b)); CREATE TABLE c(x int REFERENCES p);", "primary key.*p"},
		{"mysql", "CREATE TABLE c(a int,FOREIGN KEY(a) REFERENCES p);", "REFERENCES.*column"},
		{"postgres", "CREATE VIEW v AS SELECT 1 AS x; COMMENT ON VIEW app.v IS 'note';", "does not declare"},
		{"postgres", "CREATE SCHEMA app; SET search_path TO app,public; ALTER VIEW missing OWNER TO r;", "SET search_path"},
		{"postgres", "CREATE INDEX ON t(a);", "index name"},
		{"sqlite", "ALTER TABLE IF EXISTS t ADD COLUMN a int;", "ALTER TABLE IF EXISTS"},
		{"oracle", "CREATE FUNCTION IF NOT EXISTS f RETURN NUMBER IS BEGIN RETURN 1; END;", "IF NOT EXISTS"},
		{"oracle", "CREATE NONEDITIONABLE PROCEDURE p AS BEGIN NULL; END;", "NONEDITIONABLE.*support"},
		{"mysql", "CREATE FUNCTION f(n int) RETURNS int LANGUAGE JAVASCRIPT USING (lib1 AS l) AS $$return l.f(n)$$;", "USING"},
		{"mysql", "CREATE PROCEDURE pr(IN n int) LANGUAGE JAVASCRIPT USING (lib1 AS l) AS $$ l.f(n) $$;", "USING"},
		{"mysql", "CREATE FUNCTION f() RETURNS int DETERMINISTIC WIBBLE (x) RETURN 1;", "WIBBLE"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			c := qt.New(t)
			_, _, err := readWithOwners([]byte(tc.input), tc.dialect)
			c.Assert(err, qt.ErrorMatches, "(?s).*"+tc.want+".*")
		})
	}
}
