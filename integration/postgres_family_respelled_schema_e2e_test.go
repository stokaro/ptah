//go:build integration

package integration_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"
)

// respelledSchemas are schema files holding an object the server stores in a
// spelling of its own. stored reads that spelling back from the catalog, and
// want is what each engine answers, so a row shows the two engines differ
// where the reading has to: a comparison that reads the stored spelling as
// written plans the object again on every run.
var respelledSchemas = []struct {
	name   string
	schema string
	stored string
	want   map[string]string
}{
	{
		// stokaro/ptah#6895: CockroachDB qualifies the call by the routine's
		// schema.
		name: "a default that calls a function",
		schema: `CREATE FUNCTION g() RETURNS int8 LANGUAGE sql AS $$ SELECT 7::int8 $$;
CREATE TABLE t (id int8 PRIMARY KEY, v int8 DEFAULT g());
`,
		stored: `SELECT column_default FROM information_schema.columns WHERE table_name = 't' AND column_name = 'v'`,
		want:   map[string]string{"CockroachDB": "public.g()", "PostgreSQL": "g()"},
	},
}

// TestSchemaApplySettlesWhatTheServerRespellsE2E applies each schema file and
// plans once more: the plan is empty. The catalog read shows the server stored
// the object in its own spelling, which is what the comparison has to settle.
func TestSchemaApplySettlesWhatTheServerRespellsE2E(t *testing.T) {
	for _, engine := range replayCleanupEngines {
		for _, history := range respelledSchemas {
			t.Run(engine.name+"/"+history.name, func(t *testing.T) {
				c := qt.New(t)
				target := declaredSchemaTarget(c, engine.engine)
				file := writeDeclaredSchemaFile(c, "schema.sql", history.schema)

				applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
				c.Assert(respelledCatalogAnswer(c, target, history.stored), qt.Equals, history.want[engine.name])
				settled := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")
				c.Assert(settled.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", settled.Stdout, settled.Stderr))
				c.Assert(settled.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			})
		}
	}
}

// respelledCatalogAnswer runs query against target and returns the one value
// it answers.
func respelledCatalogAnswer(c *qt.C, target, query string) string {
	c.Helper()
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, target))
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	var answer string
	c.Assert(db.QueryRowContext(c.Context(), query).Scan(&answer), qt.IsNil)
	return answer
}
