//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"net/url"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// familySearchPathScratch creates a scratch database on engine and returns
// the URL that names it with scheme, so the run reads the schema file in that
// engine's dialect rather than PostgreSQL's.
func familySearchPathScratch(c *qt.C, engine dbtarget.Engine, scheme, prefix string) string {
	c.Helper()
	adminURL := dbtarget.URL(c, engine)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, adminURL))
	c.Assert(err, qt.IsNil)
	name := fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
	createE2EDatabase(c, c.Context(), admin, name)
	c.Cleanup(func() {
		dropPostgresFamilyE2EDatabase(c, admin, name)
		c.Check(admin.Close(), qt.IsNil)
	})
	parsed, err := url.Parse(replaceDatabaseName(c, adminURL, name))
	c.Assert(err, qt.IsNil)
	parsed.Scheme = scheme
	return parsed.String()
}

// TestSchemaApplyFollowsSearchPathOnThePostgresFamilyE2E applies a schema
// file that sets the search path and creates its objects without a schema on
// CockroachDB and on YugabyteDB, then reads the catalog back. Each server
// creates the objects in the schema the path selects, and the key finds its
// table along the path, as psql does on PostgreSQL. Read without the path,
// every object went to public.
func TestSchemaApplyFollowsSearchPathOnThePostgresFamilyE2E(t *testing.T) {
	rows := []struct {
		name   string
		engine dbtarget.Engine
		scheme string
	}{
		{name: "CockroachDB", engine: dbtarget.CockroachDB, scheme: "cockroachdb"},
		{name: "YugabyteDB", engine: dbtarget.YugabyteDB, scheme: "yugabytedb"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			target := familySearchPathScratch(c, row.engine, row.scheme, "ptah_family_path")
			schema := "CREATE SCHEMA app;\nSET search_path TO app;\n" +
				"CREATE TABLE t (id int PRIMARY KEY);\n" +
				"CREATE TABLE u (id int PRIMARY KEY, t_id int REFERENCES t (id));\n" +
				"CREATE VIEW v AS SELECT id FROM t;\n"

			again := schemaSelectionApply(c, target, schema)

			c.Assert(again, qt.Contains, "Schema is synced")
			c.Assert(catalogReadBack(c, target, []string{
				"SELECT table_schema || '.' || table_name FROM information_schema.tables " +
					"WHERE table_name IN ('t', 'u', 'v') ORDER BY 1",
				"SELECT ccu.table_schema || '.' || ccu.table_name FROM information_schema.table_constraints tc " +
					"JOIN information_schema.constraint_column_usage ccu ON ccu.constraint_name = tc.constraint_name " +
					"AND ccu.constraint_schema = tc.constraint_schema " +
					"WHERE tc.constraint_type = 'FOREIGN KEY' AND tc.table_name = 'u'",
			}), qt.DeepEquals, [][]string{{"app.t", "app.u", "app.v"}, {"app.t"}})
		})
	}
}

// TestSchemaApplyBindsACockroachDBRoutineBodyAlongTheSearchPathE2E applies a
// schema file whose function body reads a table by one name part after the
// path, with a table of that name in public too, and calls the function from
// a session with the default path. CockroachDB binds the body to app.t2 when
// psql creates the function; created as written in the plan's session, the
// body read public.t2 instead.
func TestSchemaApplyBindsACockroachDBRoutineBodyAlongTheSearchPathE2E(t *testing.T) {
	c := qt.New(t)
	target := familySearchPathScratch(c, dbtarget.CockroachDB, "cockroachdb", "ptah_family_body")
	schema := "CREATE SCHEMA app;\nCREATE TABLE public.t2 (id int PRIMARY KEY);\n" +
		"SET search_path TO app;\nCREATE TABLE t2 (id int PRIMARY KEY);\n" +
		"CREATE FUNCTION g() RETURNS INT LANGUAGE SQL AS $$ SELECT count(*)::INT FROM t2 $$;\n"

	again := schemaSelectionApply(c, target, schema)

	c.Assert(again, qt.Contains, "Schema is synced")
	_, err := connectDevDialect(c, target).ExecContext(c.Context(), "INSERT INTO app.t2 VALUES (1), (2)")
	c.Assert(err, qt.IsNil)
	c.Assert(catalogReadBack(c, target, []string{"SELECT app.g()::STRING"}), qt.DeepEquals, [][]string{{"2"}})
}
