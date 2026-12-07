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
