//go:build integration

package dbschema_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// routineSettingsDocument renders a DEFINER function pinning its search_path,
// written in the format whose reader this test drives.
var routineSettingsDocument = map[string]string{"schema.hcl": `
schema "%[1]s" {}

function "pinned" {
  schema   = schema.%[1]s
  lang     = SQL
  return   = integer
  as       = "SELECT 1"
  security = DEFINER
  set = {
    search_path = "%[1]s"
  }
}
`}

// TestPostgresLiveRoutineSettingsConverge is the test the `set` reader could
// not have been wired without.
//
// A SECURITY DEFINER routine without a pinned search_path resolves unqualified
// names through whatever the caller set, so the clause being dropped was a
// hazard rather than a cosmetic loss. Three steps only a server answers:
//
//  1. The rendered SET clause is one PostgreSQL takes. It sits after the
//     language and security clauses and before the body, and an offline test
//     comparing strings cannot tell a valid position from an invalid one.
//  2. pg_proc.proconfig reports the setting back. The reader quotes its value
//     as SQL so a rollback can render it, and comparison normalizes that
//     spelling against the declaration.
//  3. Comparing the same document against what the server now holds finds
//     nothing to do.
func TestPostgresLiveRoutineSettingsConverge(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)

	c.Assert(strings.Join(planDocument(c, conn, schemaName, routineSettingsDocument), "\n"),
		qt.Contains, "SET search_path = '"+schemaName+"'")

	live := settleDocument(c, conn, schemaName, routineSettingsDocument)
	c.Assert(live.Functions, qt.HasLen, 1)
	c.Assert(live.Functions[0].Settings, qt.DeepEquals, []string{"search_path='" + schemaName + "'"})
}

// TestPostgresLiveRoutineWithoutSettingsCarriesNone is the control for the read
// above.
//
// A reader reporting a setting for every routine would satisfy the assertions
// there while telling the comparison nothing, and a routine that declared no
// SET clause has to come back with none.
func TestPostgresLiveRoutineWithoutSettingsCarriesNone(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)
	document := map[string]string{"schema.hcl": `
schema "%[1]s" {}

function "plain" {
  schema   = schema.%[1]s
  lang     = SQL
  return   = integer
  as       = "SELECT 1"
  security = DEFINER
}
`}

	c.Assert(strings.Join(planDocument(c, conn, schemaName, document), "\n"), qt.Not(qt.Contains), "SET ")

	live := settleDocument(c, conn, schemaName, document)
	c.Assert(live.Functions, qt.HasLen, 1)
	c.Assert(live.Functions[0].Settings, qt.HasLen, 0)
}
