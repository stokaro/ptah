//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestSchemaApplyCreatesOwnerObjectsAlongTheSearchPathE2E applies a
// PostgreSQL schema file that sets the search path and then enables row
// security, creates a policy, a publication and a domain by names of one
// part, then reads the catalog back. psql acts on app.t and creates the
// domain in app; read without the path, the switch and the policy named
// public.t, and the publication and the domain went to public.
func TestSchemaApplyCreatesOwnerObjectsAlongTheSearchPathE2E(t *testing.T) {
	c := qt.New(t)
	target := postgresScratchURLOn(c, dbtarget.PostgreSQL, "ptah_search_path_owner")
	schema := "CREATE SCHEMA app;\nCREATE TABLE public.t (id int PRIMARY KEY);\nSET search_path TO app;\n" +
		"CREATE TABLE t (id int PRIMARY KEY);\nALTER TABLE t ENABLE ROW LEVEL SECURITY;\n" +
		"CREATE POLICY p ON t USING (true);\nCREATE PUBLICATION ptah_path_pub FOR TABLE t;\n" +
		"CREATE DOMAIN d AS int;\nCREATE TABLE u (id int PRIMARY KEY, x d);\n"

	again := schemaSelectionApply(c, target, schema)

	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT relnamespace::regnamespace::text || '.' || relname || ' ' || relrowsecurity::text " +
			"FROM pg_class WHERE relname = 't' ORDER BY 1",
		"SELECT schemaname || '.' || tablename || ' ' || policyname FROM pg_policies",
		"SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = 'ptah_path_pub'",
		"SELECT domain_schema || '.' || domain_name FROM information_schema.columns WHERE table_name = 'u' AND column_name = 'x'",
	}), qt.DeepEquals, [][]string{{"app.t true", "public.t false"}, {"app.t p"}, {"app.t"}, {"app.d"}})
}

// TestSchemaApplyBindsTypesAndCallsAlongTheSearchPathE2E applies a
// PostgreSQL schema file that declares an enum and functions after the search
// path and names them by one part in a column type, a default cast, a default
// call, a check, a generated column, an index expression, a trigger and a
// view, then reads the catalog back. psql binds each to the object of app;
// created as written in the plan's session, which sets no path, the column
// type failed with 42704 and the default with 42883.
func TestSchemaApplyBindsTypesAndCallsAlongTheSearchPathE2E(t *testing.T) {
	c := qt.New(t)
	target := postgresScratchURLOn(c, dbtarget.PostgreSQL, "ptah_search_path_calls")
	schema := "CREATE SCHEMA app;\nSET search_path TO app;\n" +
		"CREATE TYPE mood AS ENUM ('x', 'y');\n" +
		"CREATE FUNCTION f(i int) RETURNS int LANGUAGE sql IMMUTABLE AS $$ SELECT 1 $$;\n" +
		"CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;\n" +
		"CREATE TABLE t (id int PRIMARY KEY, m mood DEFAULT 'x'::mood, n int DEFAULT f(1) CHECK (f(n) = 1),\n" +
		"  g int GENERATED ALWAYS AS (f(id)) STORED);\n" +
		"CREATE INDEX t_f ON t (f(id));\n" +
		"CREATE TRIGGER t_tr BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION tf();\n" +
		"CREATE VIEW v AS SELECT f(1) AS x;\n"

	again := schemaSelectionApply(c, target, schema)

	c.Assert(again, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'app.t'::regclass AND attname = 'm'",
		"SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'app.t'::regclass ORDER BY adnum",
		"SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'app.t'::regclass AND contype = 'c'",
		"SELECT pg_get_indexdef('app.t_f'::regclass)",
		"SELECT tgfoid::regproc::text FROM pg_trigger WHERE tgname = 't_tr'",
		"SELECT pg_get_viewdef('app.v'::regclass)",
	}), qt.DeepEquals, [][]string{
		{"app.mood"},
		{"'x'::app.mood", "app.f(1)", "app.f(id)"},
		{"CHECK ((app.f(n) = 1))"},
		{"CREATE INDEX t_f ON app.t USING btree (app.f(id))"},
		{"app.tf"},
		{" SELECT app.f(1) AS x;"},
	})
}
