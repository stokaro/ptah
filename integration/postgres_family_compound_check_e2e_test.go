//go:build integration

package integration_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// compoundCheckTable is the table every row builds with SQL, its CHECKs
// unnamed so that the server names them.
const compoundCheckTable = `CREATE TABLE accounts (id int PRIMARY KEY, n int, a int, s text%s)`

// compoundCheckSchema is the HCL file that declares accounts with the check
// blocks or the checks list it is given, unlabeled.
func compoundCheckSchema(checks string) string {
	return `schema "public" {}

table "accounts" {
  schema = schema.public
  column "id" {
    type = int
  }
  column "n" {
    type = int
    null = true
  }
  column "a" {
    type = int
    null = true
  }
  column "s" {
    type = text
    null = true
  }
  primary_key {
    columns = [column.id]
  }
` + checks + `}
`
}

// compoundChecks are unnamed CHECKs whose condition holds more than one
// operation. The server stores each with a parenthesis around every
// operation, which stored reads back, and names it; the HCL file leaves it
// unlabeled, so Ptah derives a name of its own. The comparison pairs the two
// by condition, read by the PostgreSQL operator precedence (stokaro/ptah#7357).
var compoundChecks = []struct {
	name   string
	checks string
	hcl    string
	stored map[string]string
}{
	{
		name:   "AND",
		checks: ", CHECK (n > 0 AND n < 100)",
		hcl:    "  check {\n    expr = \"n > 0 AND n < 100\"\n  }\n",
		stored: map[string]string{
			"CockroachDB": "check_n_n CHECK (((n > 0) AND (n < 100)))",
			"PostgreSQL":  "accounts_n_check CHECK (((n > 0) AND (n < 100)))",
		},
	},
	{
		name:   "AND inside OR",
		checks: ", CHECK (n > 0 OR n IS NULL AND n <> 5)",
		hcl:    "  check {\n    expr = \"n > 0 OR n IS NULL AND n <> 5\"\n  }\n",
		stored: map[string]string{
			"CockroachDB": "check_n_n_n CHECK (((n > 0) OR ((n IS NULL) AND (n != 5))))",
			"PostgreSQL":  "accounts_n_check CHECK (((n > 0) OR ((n IS NULL) AND (n <> 5))))",
		},
	},
	{
		name:   "a checks list",
		checks: ", CHECK (n > 0 AND n < 100)",
		hcl:    "  checks = [\"n > 0 AND n < 100\"]\n",
		stored: map[string]string{
			"CockroachDB": "check_n_n CHECK (((n > 0) AND (n < 100)))",
			"PostgreSQL":  "accounts_n_check CHECK (((n > 0) AND (n < 100)))",
		},
	},
	{
		// PostgreSQL names the CHECK over n and a accounts_check, the name
		// the file's first unlabeled block takes for another condition.
		name:   "IN and LIKE beside a name the file derives",
		checks: ", CHECK (n > 0 AND n < 100), CHECK (n IN (1, 2, 3) OR a > 0), CHECK (s LIKE 'a%' OR s IS NULL)",
		hcl: "  check {\n    expr = \"n > 0 AND n < 100\"\n  }\n" +
			"  check {\n    expr = \"n IN (1, 2, 3) OR a > 0\"\n  }\n" +
			"  check {\n    expr = \"s LIKE 'a%' OR s IS NULL\"\n  }\n",
		stored: map[string]string{
			"CockroachDB": "check_n_a CHECK (((n IN (1, 2, 3)) OR (a > 0))), " +
				"check_n_n CHECK (((n > 0) AND (n < 100))), " +
				"check_s_s CHECK (((s LIKE 'a%'::text) OR (s IS NULL)))",
			"PostgreSQL": "accounts_check CHECK (((n = ANY (ARRAY[1, 2, 3])) OR (a > 0))), " +
				"accounts_n_check CHECK (((n > 0) AND (n < 100))), " +
				"accounts_s_check CHECK (((s ~~ 'a%'::text) OR (s IS NULL)))",
		},
	},
}

// compoundCheckCatalog reads back the CHECKs of accounts, as
// `<name> <definition>` in name order.
const compoundCheckCatalog = `SELECT string_agg(conname || ' ' || pg_get_constraintdef(oid), ', ' ORDER BY conname)
FROM pg_constraint WHERE contype = 'c' AND conrelid = 'accounts'::regclass`

// TestSchemaApplyPairsAnUnnamedCompoundCheckE2E builds accounts with SQL and
// plans the HCL file that declares the same CHECKs unlabeled: nothing is
// planned.
func TestSchemaApplyPairsAnUnnamedCompoundCheckE2E(t *testing.T) {
	for _, engine := range replayCleanupEngines {
		for _, test := range compoundChecks {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				target := declaredSchemaTarget(c, engine.engine)
				execPostgresFamilySQL(c, c.Context(), target, strings.Replace(compoundCheckTable, "%s", test.checks, 1))
				file := writeDeclaredSchemaFile(c, "schema.hcl", compoundCheckSchema(test.hcl))

				planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

				c.Assert(respelledCatalogAnswer(c, target, compoundCheckCatalog), qt.Equals, test.stored[engine.name])
				c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
				c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			})
		}
	}
}

// TestSchemaApplyReplacesAnUnnamedCompoundCheckOfAnotherConditionE2E is the
// control: an unlabeled block whose condition differs from the one the table
// holds plans the CHECK added and the held one dropped.
func TestSchemaApplyReplacesAnUnnamedCompoundCheckOfAnotherConditionE2E(t *testing.T) {
	for _, engine := range replayCleanupEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := declaredSchemaTarget(c, engine.engine)
			execPostgresFamilySQL(c, c.Context(), target, strings.Replace(compoundCheckTable, "%s", ", CHECK (n > 0 AND n < 100)", 1))
			file := writeDeclaredSchemaFile(c, "schema.hcl", compoundCheckSchema("  check {\n    expr = \"n > 0 AND n < 101\"\n  }\n"))

			planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

			c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
			c.Assert(planned.Stdout, qt.Contains, `ADD CONSTRAINT "accounts_check" CHECK (n > 0 AND n < 101)`)
			c.Assert(planned.Stdout, qt.Contains, `DROP CONSTRAINT "`+compoundCheckHeldName[engine.name]+`"`)
		})
	}
}

// compoundCheckHeldName is the name each engine gives the unnamed CHECK
// (n > 0 AND n < 100) of accounts.
var compoundCheckHeldName = map[string]string{"CockroachDB": "check_n_n", "PostgreSQL": "accounts_n_check"}

// TestSchemaApplyKeepsAListOverCastElementsE2E builds a table whose CHECKs
// hold an IN on a numeric and on a char(3) column. PostgreSQL stores each
// element with a cast the declaration does not write, which stored reads
// back, and plans nothing for the HCL file that declares the same lists
// (stokaro/ptah#7357).
func TestSchemaApplyKeepsAListOverCastElementsE2E(t *testing.T) {
	c := qt.New(t)
	target := declaredSchemaTarget(c, dbtarget.PostgreSQL)
	execPostgresFamilySQL(c, c.Context(), target, `CREATE TABLE accounts (id int PRIMARY KEY, n numeric, c char(3),
  CONSTRAINT n_listed CHECK (n IN (1, 2)), CONSTRAINT c_listed CHECK (c IN ('a', 'b')))`)
	file := writeDeclaredSchemaFile(c, "schema.hcl", `schema "public" {}

table "accounts" {
  schema = schema.public
  column "id" {
    type = int
  }
  column "n" {
    type = numeric
    null = true
  }
  column "c" {
    type = char(3)
    null = true
  }
  primary_key {
    columns = [column.id]
  }
  check "n_listed" {
    expr = "n IN (1, 2)"
  }
  check "c_listed" {
    expr = "c IN ('a', 'b')"
  }
}
`)

	planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run")

	c.Assert(respelledCatalogAnswer(c, target, compoundCheckCatalog), qt.Equals,
		"c_listed CHECK ((c = ANY (ARRAY['a'::bpchar, 'b'::bpchar]))), "+
			"n_listed CHECK ((n = ANY (ARRAY[(1)::numeric, (2)::numeric])))",
	)
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
}
