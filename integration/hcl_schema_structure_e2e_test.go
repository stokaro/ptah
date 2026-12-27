//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestHCLInspectKeepsTablesOfOneNameSeparateE2E reads a PostgreSQL schema
// holding two items tables. Both declare id, but each has a different second
// column. Comparing against the HCL must keep both definitions intact.
func TestHCLInspectKeepsTablesOfOneNameSeparateE2E(t *testing.T) {
	c := qt.New(t)
	target := databaseBuiltFrom(c, `
CREATE SCHEMA main;
CREATE TABLE public.items (id integer PRIMARY KEY, x integer);
CREATE TABLE main.items (id integer PRIMARY KEY, y integer);
`)
	inspected := runPtahIn(c, "schema", "inspect", "--db-url", target, "--format", "hcl")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, `column "x"`)
	c.Assert(inspected.Stdout, qt.Contains, `column "y"`)

	description := writeDescription(c, "schema.hcl", inspected.Stdout)
	compared := runPtahIn(c, "schema", "compare", "--db-url", target, "--schema-file", description, "--exit-code")
	c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
}

// TestHCLInspectKeepsBothForeignKeysOverOneColumnE2E inspects a table with
// two keys over one column, then plans the HCL against that same database.
func TestHCLInspectKeepsBothForeignKeysOverOneColumnE2E(t *testing.T) {
	const document = `
CREATE TABLE a (id int PRIMARY KEY);
CREATE TABLE b (id int PRIMARY KEY);
CREATE TABLE c (
  ref int NOT NULL,
  CONSTRAINT fk_a FOREIGN KEY (ref) REFERENCES a(id) ON DELETE CASCADE,
  CONSTRAINT fk_b FOREIGN KEY (ref) REFERENCES b(id)
);
`
	for _, engine := range uniqueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.builtDB(c, document)
			inspected := runPtahIn(c, "schema", "inspect", "--db-url", target, "--format", "hcl")
			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Contains, `foreign_key "fk_a"`)
			c.Assert(inspected.Stdout, qt.Contains, `foreign_key "fk_b"`)

			description := writeDescription(c, "schema.hcl", inspected.Stdout)
			compared := runPtahIn(c, "schema", "compare", "--db-url", target, "--schema-file", description, "--exit-code")
			c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
		})
	}
}

// TestOracleHCLEmptyIdentityAlwaysGeneratesE2E applies the empty Oracle
// identity block, reads the generation back from the catalog, and plans
// against the same table again.
func TestOracleHCLEmptyIdentityAlwaysGeneratesE2E(t *testing.T) {
	c := qt.New(t)
	ctx := t.Context()
	_, target, conn := oracleCaseSensitiveAccount(c, ctx)
	description := writeDescription(c, "schema.hcl", `
table "ITEMS" {
  column "ID" {
    type = NUMBER(10)
    identity {}
  }
}
`)

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", description, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	generation := accountNames(c, ctx, conn,
		"SELECT generation_type FROM user_tab_identity_cols WHERE table_name = 'ITEMS' AND column_name = 'ID'")
	c.Assert(generation, qt.DeepEquals, []string{"ALWAYS"})

	compared := runPtahIn(c, "schema", "compare", "--db-url", target, "--schema-file", description, "--exit-code")
	c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
}
