//go:build integration

package dbschema_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/postgres/pgroutine"
	"ptah.run/internal/dbtarget"
)

// plannerPropertiesDocument renders a function carrying the given attribute
// lines, in the format whose reader this test drives.
func plannerPropertiesDocument(attrs string) map[string]string {
	return map[string]string{"schema.hcl": `
schema "%[1]s" {}

function "planned" {
  schema = schema.%[1]s
  lang   = SQL
  return = integer
  as     = "SELECT 1"
  ` + attrs + `
}
`}
}

// TestPostgresLiveRoutinePlannerPropertiesConverge is the test the two
// attributes could not have been added without.
//
// Each step is one only a server answers:
//
//  1. The clauses are accepted where the renderer puts them. PostgreSQL takes
//     the routine's attributes in any order but refuses an unknown one, and an
//     offline test comparing strings cannot tell an accepted statement from a
//     rejected one.
//  2. pg_proc reports both back. proleakproof is a boolean and proparallel is a
//     single character the reader maps to a word, so this is where the catalog's
//     spelling and the model's meet.
//  3. Comparing the same document against what the server now holds finds
//     nothing to do -- the apply loop this would otherwise create.
func TestPostgresLiveRoutinePlannerPropertiesConverge(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)
	document := plannerPropertiesDocument(`
  leakproof = true
  parallel  = SAFE`)

	planned := strings.Join(planDocument(c, conn, schemaName, document), "\n")
	c.Assert(planned, qt.Contains, "LEAKPROOF")
	c.Assert(planned, qt.Contains, "PARALLEL SAFE")

	live := settleDocument(c, conn, schemaName, document)
	c.Assert(live.Functions, qt.HasLen, 1)
	properties, _, err := pgroutine.PropertiesOf(live.Functions[0].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(properties.Leakproof, qt.IsTrue)
	c.Assert(properties.Parallel, qt.Equals, "SAFE")
}

// TestPostgresLiveRoutineWithoutPlannerPropertiesConverges is the control for
// the read above, and the one that proves the UNSAFE fold is needed.
//
// A routine stating no level renders no clause, and the catalog reports UNSAFE
// for it regardless. Without the fold those two are different strings and the
// routine is planned for replacement on every run; with it the comparison is
// empty. A reader reporting both properties as set would also pass the test
// above while telling the comparison nothing.
func TestPostgresLiveRoutineWithoutPlannerPropertiesConverges(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)
	document := plannerPropertiesDocument(`volatility = STABLE`)

	planned := strings.Join(planDocument(c, conn, schemaName, document), "\n")
	c.Assert(planned, qt.Not(qt.Contains), "LEAKPROOF")
	c.Assert(planned, qt.Not(qt.Contains), "PARALLEL")

	live := settleDocument(c, conn, schemaName, document)
	c.Assert(live.Functions, qt.HasLen, 1)
	properties, _, err := pgroutine.PropertiesOf(live.Functions[0].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(properties.Leakproof, qt.IsFalse)
	// The server names the default even though the declaration did not.
	c.Assert(properties.Parallel, qt.Equals, "")
}

// TestPostgresLiveRoutinePlannerPropertyDifferenceIsPlanned pins that a
// property the server does not have is a difference rather than silence.
//
// The convergence tests pass just as well when nothing is compared, so this
// drives the opposite case: a database holding the defaults against a
// declaration asking for both properties has to produce a change.
func TestPostgresLiveRoutinePlannerPropertyDifferenceIsPlanned(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)
	settleDocument(c, conn, schemaName, plannerPropertiesDocument(`volatility = STABLE`))

	wanted := loadDocument(c, conn, schemaName, plannerPropertiesDocument(`
  volatility = STABLE
  leakproof  = true
  parallel   = SAFE`))
	diff := compareDeclared(c, conn, wanted, schemaName)

	c.Assert(diff.FunctionsModified, qt.HasLen, 1)
	c.Assert(diff.FunctionsModified[0].Changes, qt.HasLen, 0)
	c.Assert(diff.FunctionsModified[0].FeatureChanges, qt.HasLen, 1)
	change := diff.FunctionsModified[0].FeatureChanges[0].Value.(*pgroutine.PropertiesChange)
	c.Assert(change.Before, qt.IsNil)
	c.Assert(change.After, qt.DeepEquals, &pgroutine.DesiredProperties{Leakproof: true, Parallel: "SAFE"})
}
