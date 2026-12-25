package atlasschema_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
)

// splitRegionsSchema declares the rows of regions in two files.
func splitRegionsSchema(first, second schemamodel.ManagedRow) *schemamodel.Database {
	db := regionsSchema(first)
	other := db.ManagedData[0]
	other.File = "more-regions.yaml"
	other.Rows = []schemamodel.ManagedRow{second}
	db.ManagedData = append(db.ManagedData, other)
	return db
}

// TestPreparePlanFile_TwoDeclarationsOfOneTableConverge_HappyPath plans nothing
// for a table that holds the rows of both files.
func TestPreparePlanFile_TwoDeclarationsOfOneTableConverge_HappyPath(t *testing.T) {
	c := qt.New(t)
	conn := managedDataConnection(c, "joined.db")
	desired := func() *schemamodel.Database {
		return splitRegionsSchema(regionRow("CZ", "Czechia", 2), regionRow("NO", "Norway", 1))
	}
	applyPlan(c, conn, desired())

	plan, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		Desired: desired(),
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.Statements, qt.HasLen, 0)
	var count int
	c.Assert(conn.QueryRowContext(context.Background(), "SELECT count(*) FROM regions").Scan(&count), qt.IsNil)
	c.Assert(count, qt.Equals, 2)
}

// TestPreparePlanFile_TwoDeclarationsOfOneRow_FailurePath refuses the plan and
// names both files.
func TestPreparePlanFile_TwoDeclarationsOfOneRow_FailurePath(t *testing.T) {
	c := qt.New(t)
	conn := managedDataConnection(c, "joined-twice.db")

	_, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		Desired: splitRegionsSchema(regionRow("NO", "Norway", 1), regionRow("NO", "Norge", 1)),
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.ErrorMatches, `(?s).*regions\.yaml, more-regions\.yaml: datadiff: desired rows 0 and 1 both declare the key code=NO`)
}
