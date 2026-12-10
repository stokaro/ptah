//go:build integration

package integration_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// serverNamedCheckEngine is an engine that names a CHECK declared without a
// name itself, and the means to hold one there.
type serverNamedCheckEngine struct {
	name string
	// database creates an empty database and answers its URL.
	database func(c *qt.C) string
	// create creates accounts with an unnamed table CHECK (n > 0).
	create string
	// columnType is the HCL type of the columns of accounts.
	columnType string
	// held reads the name of the CHECK (n > 0) the server gave accounts.
	held string
	// heldName matches that name.
	heldName string
}

var serverNamedCheckEngines = []serverNamedCheckEngine{
	{
		name: "PostgreSQL",
		database: func(c *qt.C) string {
			return createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), "DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
		},
		create:     "CREATE TABLE accounts (id int PRIMARY KEY, n int NOT NULL, CHECK (n > 0))",
		columnType: "int",
		held:       "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint WHERE contype = 'c' AND conrelid = 'accounts'::regclass",
		heldName:   "accounts_n_check",
	},
	{
		name: "MySQL",
		database: func(c *qt.C) string {
			_, url := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin).database(c, "ck")
			return url
		},
		create:     "CREATE TABLE accounts (id int PRIMARY KEY, n int NOT NULL, CHECK (n > 0))",
		columnType: "int",
		held:       "SELECT GROUP_CONCAT(CONSTRAINT_NAME ORDER BY CONSTRAINT_NAME) FROM information_schema.CHECK_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = DATABASE()",
		heldName:   "accounts_chk_1",
	},
	{
		name: "MariaDB",
		database: func(c *qt.C) string {
			_, url := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin).database(c, "ck")
			return url
		},
		create:     "CREATE TABLE accounts (id int PRIMARY KEY, n int NOT NULL, CHECK (n > 0))",
		columnType: "int",
		held:       "SELECT GROUP_CONCAT(CONSTRAINT_NAME ORDER BY CONSTRAINT_NAME) FROM information_schema.CHECK_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = DATABASE()",
		heldName:   "CONSTRAINT_1",
	},
	{
		name:       "Oracle",
		database:   oracleScratchURL,
		create:     "CREATE TABLE accounts (id NUMBER(10) PRIMARY KEY, n NUMBER(10) NOT NULL, CHECK (n > 0))",
		columnType: "NUMBER(10)",
		held:       "SELECT constraint_name FROM user_constraints WHERE table_name = 'ACCOUNTS' AND constraint_type = 'C' AND search_condition_vc = 'n > 0'",
		heldName:   `SYS_C[0-9]+`,
	},
}

// accountsHCL is an HCL schema of accounts, keyed on id, whose columns take
// columnType, with checks the HCL that declares its CHECKs.
func accountsHCL(columnType, checks string) string {
	return fmt.Sprintf(`table "accounts" {
  column "id" {
    type = %[1]s
  }
  column "n" {
    type = %[1]s
  }
  primary_key {
    columns = [column.id]
  }
  %[2]s
}
`, columnType, checks)
}

// TestApplyAnUnnamedHCLCheckOverAServerNamedCheckE2E applies an HCL schema
// whose CHECK names nothing, a check block with no label or an entry of the
// table's checks list, to a table holding the same CHECK under the name the
// server gave it. The name the HCL reader gives such a CHECK is Ptah's, so it
// pairs with the server's: the apply plans nothing and the server's name stays.
// Taken as written, the name plans ADD CONSTRAINT accounts_check and drops the
// server's CHECK, on every engine here.
func TestApplyAnUnnamedHCLCheckOverAServerNamedCheckE2E(t *testing.T) {
	declarations := []struct {
		name  string
		check string
	}{
		{name: "a check block with no label", check: "check {\n    expr = \"n > 0\"\n  }"},
		{name: "a checks list", check: `checks = ["n > 0"]`},
	}
	for _, engine := range serverNamedCheckEngines {
		for _, declaration := range declarations {
			t.Run(engine.name+"/"+declaration.name, func(t *testing.T) {
				c := qt.New(t)
				database := engine.database(c)
				execOn(c, database, engine.create)
				schema := writeDescription(c, "schema.hcl", accountsHCL(engine.columnType, declaration.check))
				before := heldColumns(c, database, engine.held)

				applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
				after := heldColumns(c, database, engine.held)

				c.Assert(before, qt.Matches, engine.heldName)
				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
				c.Assert(after, qt.Equals, before)
			})
		}
	}
}

// TestApplyAnUnnamedHCLCheckOfAnotherConditionE2E is the control: an unnamed
// HCL CHECK whose condition differs from the server-named CHECK the table
// holds is another CHECK, so the plan adds it under the name Ptah gives it and
// drops the server's.
func TestApplyAnUnnamedHCLCheckOfAnotherConditionE2E(t *testing.T) {
	tests := []struct {
		engine  serverNamedCheckEngine
		added   string
		dropped string
	}{
		{engine: serverNamedCheckEngines[0], added: `ADD CONSTRAINT "accounts_check" CHECK (n > 1)`, dropped: `DROP CONSTRAINT "accounts_n_check"`},
		{engine: serverNamedCheckEngines[1], added: "ADD CONSTRAINT `accounts_check` CHECK (n > 1)", dropped: "DROP CONSTRAINT `accounts_chk_1`"},
		{engine: serverNamedCheckEngines[2], added: "ADD CONSTRAINT `accounts_check` CHECK (n > 1)", dropped: "DROP CONSTRAINT `CONSTRAINT_1`"},
		{engine: serverNamedCheckEngines[3], added: "ADD CONSTRAINT accounts_check CHECK (n > 1)", dropped: `DROP CONSTRAINT "' || generated_name || '"`},
	}
	for _, test := range tests {
		t.Run(test.engine.name, func(t *testing.T) {
			c := qt.New(t)
			database := test.engine.database(c)
			execOn(c, database, test.engine.create)
			schema := writeDescription(c, "schema.hcl", accountsHCL(test.engine.columnType, "check {\n    expr = \"n > 1\"\n  }"))

			plan := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--dry-run")

			c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
			c.Assert(plan.Stdout, qt.Contains, test.added)
			c.Assert(plan.Stdout, qt.Contains, test.dropped)
		})
	}
}
