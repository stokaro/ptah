//go:build integration

package dbschema_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbtarget"
)

// returnFormsDocument declares one set-returning function and one returning a
// table, in the format whose reader this test drives.
//
// The table's columns are written in reverse alphabetical order, and the body
// returns them in that order, so a parser that sorted the columns would declare
// a row shape the body does not produce and the server would refuse it.
var returnFormsDocument = map[string]string{"schema.hcl": `
schema "%[1]s" {}

function "fs" {
  schema     = schema.%[1]s
  lang       = SQL
  return     = integer
  return_set = true
  as         = "SELECT 1"
}

function "ft" {
  schema = schema.%[1]s
  lang   = SQL
  as     = "SELECT 'x'::text, 1"
  return_table = {
    zz = text
    aa = integer
  }
}
`}

// TestPostgresLiveRoutineReturnFormsConverge is the test these two clauses
// could not have been added without.
//
// Each step is one only a server answers:
//
//  1. `RETURNS SETOF integer` and `RETURNS TABLE(zz text, aa integer)` are
//     statements this engine accepts, in the column order the document wrote.
//     A parser that sorted the table's columns would declare a row the body
//     does not produce, and the refusal names a type mismatch rather than an
//     ordering, so no offline assertion would have located it.
//  2. pg_get_function_result reports both clauses back. It prints the keyword
//     uppercase and the type names lowercase, which is the spelling the model
//     has to hold.
//  3. Comparing the document against what the server now holds finds nothing
//     to do. The comparison is a string equality, so a lowercased keyword on
//     either side is an apply loop rather than a cosmetic difference.
func TestPostgresLiveRoutineReturnFormsConverge(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)

	planned := strings.Join(planDocument(c, conn, schemaName, returnFormsDocument), "\n")
	c.Assert(planned, qt.Contains, "RETURNS SETOF integer")
	c.Assert(planned, qt.Contains, "RETURNS TABLE(zz text, aa integer)")

	live := settleDocument(c, conn, schemaName, returnFormsDocument)
	c.Assert(live.Functions, qt.HasLen, 2)
	c.Assert(liveReturnsOf(c, live.Functions, "fs"), qt.Equals, "SETOF integer")
	c.Assert(liveReturnsOf(c, live.Functions, "ft"), qt.Equals, "TABLE(zz text, aa integer)")
}

// liveReturnsOf returns the read-back return clause of the named routine.
func liveReturnsOf(c *qt.C, functions []catalog.Function, name string) string {
	for _, function := range functions {
		if function.Name == name {
			return function.Returns
		}
	}
	c.Fatalf("no function named %q in the read schema", name)
	return ""
}
