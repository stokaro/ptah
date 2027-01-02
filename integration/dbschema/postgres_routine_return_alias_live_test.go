//go:build integration

package dbschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// returnAliasDocument declares routines whose return types are written with the
// aliases a server accepts rather than the spellings it reports back.
var returnAliasDocument = map[string]string{"schema.hcl": `
schema "%[1]s" {}

function "scalar" {
  schema = schema.%[1]s
  lang   = SQL
  return = int
  as     = "SELECT 1"
}

function "wide" {
  schema = schema.%[1]s
  lang   = SQL
  return = float8
  as     = "SELECT 1.0::float8"
}

function "rows" {
  schema     = schema.%[1]s
  lang       = SQL
  return     = int4
  return_set = true
  as         = "SELECT 1"
}
`}

// TestPostgresLiveRoutineReturnAliasConverges is the test this fold could not
// have been added without.
//
// The declaration and the catalog do not use the same spellings: `int4` is what
// a server accepts and `integer` is what pg_get_function_result reports. The
// comparison is a string equality, so such a routine was planned for
// replacement on every run -- the plan applied, changed nothing because the
// routine was already what the statement said, and was planned again
// (stokaro/ptah#3155).
//
// Only a server can produce the second spelling, which is why an offline test
// cannot see this at all: both sides of an offline comparison come from the
// same declaration.
func TestPostgresLiveRoutineReturnAliasConverges(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)

	live := settleDocument(c, conn, schemaName, returnAliasDocument)

	c.Assert(live.Functions, qt.HasLen, 3)
}

// TestPostgresLiveRoutineReturnDifferenceIsStillPlanned is the control.
//
// A fold wide enough to hide a real change would report a routine as unchanged
// while the server returns something else, which is worse than the churn it
// removes. `bigint` and `integer` are two types, not two spellings of one.
func TestPostgresLiveRoutineReturnDifferenceIsStillPlanned(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)
	_, err := conn.ExecContext(c.Context(),
		`CREATE FUNCTION "`+schemaName+`".scalar() RETURNS integer LANGUAGE sql AS 'SELECT 1'`)
	c.Assert(err, qt.IsNil)

	wanted := loadDocument(c, conn, schemaName, map[string]string{"schema.hcl": `
schema "%[1]s" {}

function "scalar" {
  schema = schema.%[1]s
  lang   = SQL
  return = bigint
  as     = "SELECT 1"
}
`})
	diff := compareDeclared(c, conn, wanted, schemaName)

	c.Assert(diff.FunctionsModified, qt.HasLen, 1)
	c.Assert(diff.FunctionsModified[0].Changes["returns"], qt.Equals, "integer -> bigint")
}
