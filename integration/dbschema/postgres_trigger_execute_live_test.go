//go:build integration

package dbschema_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// triggerExecuteDocument declares one function and two triggers that share it,
// which is the arrangement a per-trigger body cannot express.
var triggerExecuteDocument = map[string]string{"schema.hcl": `
schema "%[1]s" {}

table "t" {
  schema = schema.%[1]s
  column "id" { type = int }
}

function "shared_touch" {
  schema = schema.%[1]s
  lang   = PLpgSQL
  return = trigger
  as     = "BEGIN RETURN NEW; END;"
}

trigger "t_before" {
  on = table.t
  before {
    update = true
  }
  foreach = ROW
  execute {
    function = function.shared_touch
  }
}

trigger "t_after" {
  on = table.t
  after {
    insert = true
  }
  foreach = ROW
  execute {
    function = function.shared_touch
  }
}
`}

// TestPostgresLiveTriggerExecuteConverges is the test this reader could not
// have been wired without.
//
// Two triggers share one function, which a per-trigger body cannot express: a
// body makes Ptah generate a private function per trigger. Three steps only a
// server answers:
//
//  1. The rendered statements bind both triggers to the declared function, and
//     the server accepts them. A trigger naming a function that does not exist
//     is refused there, so this also proves the ordering puts the function
//     first.
//  2. pg_trigger reports the function each trigger executes, which is what the
//     comparison reads.
//  3. Comparing the document against what the server holds finds nothing to do.
func TestPostgresLiveTriggerExecuteConverges(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)

	planned := strings.Join(planDocument(c, conn, schemaName, triggerExecuteDocument), "\n")
	// Qualified, which is the half a local run against `public` cannot see: an
	// unqualified name is resolved through search_path, and a schema the
	// document just created is not on it.
	c.Assert(planned, qt.Contains, `EXECUTE FUNCTION "`+schemaName+`"."shared_touch"()`)
	// One function, not one per trigger. A body would have produced two.
	c.Assert(planned, qt.Not(qt.Contains), "ptah_trigger_")
	c.Assert(strings.Count(planned, "RETURNS trigger"), qt.Equals, 1)

	live := settleDocument(c, conn, schemaName, triggerExecuteDocument)
	c.Assert(live.Triggers, qt.HasLen, 2)
	c.Assert(live.Functions, qt.HasLen, 1)
}
