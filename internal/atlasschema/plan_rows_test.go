package atlasschema_test

import (
	"context"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"
	digest "github.com/opencontainers/go-digest"

	"ptah.run/core/dataext"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
)

// A plan that restores a declared value writes the same SQL whatever the row
// said before, so two plans computed against different row values were one plan,
// and applying it overwrote a row that changed after it was reviewed
// (stokaro/ptah#3378). The plan now records the rows it read, and applying it
// reads them again.
func TestVerifyPlanTargetRefusesAPlanWhoseDeclaredRowsMoved(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	conn := managedDataConnection(c, "rows-moved.db")
	applyPlan(c, conn, regionsSchema(regionRow("NO", "Norway", 1)))
	_, err := conn.ExecContext(ctx, `UPDATE regions SET name = 'Edited once' WHERE code = 'NO'`)
	c.Assert(err, qt.IsNil)

	plan, err := atlasschema.PreparePlanFile(ctx, conn, atlasschema.PlanFileOptions{
		Desired: regionsSchema(regionRow("NO", "Norway", 1)),
		Runtime: must.Must(builtin.New())})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.ManagedRows, qt.DeepEquals, []atlasschema.PlanRowSet{{
		Table: "regions", Keys: []string{"code"}, Columns: []string{"code", "name", "rank"},
	}})
	c.Assert(plan.RowsFingerprint, qt.Matches, `sha256:[0-9a-f]{64}`)
	c.Assert(targetErr(atlasschema.VerifyPlanTarget(ctx, conn, plan, must.Must(builtin.New()))), qt.IsNil)

	_, err = conn.ExecContext(ctx, `UPDATE regions SET name = 'Edited twice' WHERE code = 'NO'`)
	c.Assert(err, qt.IsNil)

	err = targetErr(atlasschema.VerifyPlanTarget(ctx, conn, plan, must.Must(builtin.New())))
	c.Assert(err, qt.ErrorMatches,
		`pre-planned migration is stale: the declared rows it reads no longer hold what the plan was computed against .*`)
	var stale *atlasschema.StalePlanError
	c.Assert(err, qt.ErrorAs, &stale)
	c.Assert(stale.Rows, qt.IsTrue)
	c.Assert(stale.PlanFingerprint, qt.Equals, plan.RowsFingerprint)
	c.Assert(stale.DatabaseFingerprint, qt.Not(qt.Equals), plan.RowsFingerprint)

	// The same statements, computed against different rows, are a different
	// plan: a consumer that binds an approval to the plan sees a new one.
	replanned, err := atlasschema.PreparePlanFile(ctx, conn, atlasschema.PlanFileOptions{
		Desired: regionsSchema(regionRow("NO", "Norway", 1)),
		Runtime: must.Must(builtin.New())})
	c.Assert(err, qt.IsNil)
	c.Assert(planSQL(replanned), qt.Equals, planSQL(plan))
	c.Assert(replanned.RowsFingerprint, qt.Not(qt.Equals), plan.RowsFingerprint)
	c.Assert(replanned.Name, qt.Not(qt.Equals), plan.Name)
}

// The rows a plan covers are the columns the declaration manages. A column it
// does not manage belongs to somebody else, and a change there leaves the plan
// exactly as current as it was.
func TestVerifyPlanTargetIgnoresAColumnTheDeclarationDoesNotManage(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	conn := managedDataConnection(c, "rows-unmanaged.db")
	applyPlan(c, conn, regionsSchema(regionRow("NO", "Norway", 1)))
	_, err := conn.ExecContext(ctx, `UPDATE regions SET name = 'Edited once' WHERE code = 'NO'`)
	c.Assert(err, qt.IsNil)
	plan, err := atlasschema.PreparePlanFile(ctx, conn, atlasschema.PlanFileOptions{
		Desired: regionsSchema(regionRow("NO", "Norway", 1)),
		Runtime: must.Must(builtin.New())})
	c.Assert(err, qt.IsNil)

	_, err = conn.ExecContext(ctx, `UPDATE regions SET note = 'written by an application' WHERE code = 'NO'`)
	c.Assert(err, qt.IsNil)

	c.Assert(targetErr(atlasschema.VerifyPlanTarget(ctx, conn, plan, must.Must(builtin.New()))), qt.IsNil)
}

// A table the plan creates holds nothing to read, so nothing is recorded for it:
// the structural fingerprint already refuses the plan if the table appears.
func TestPreparePlanFileRecordsNoRowsForATableItCreates(t *testing.T) {
	c := qt.New(t)
	conn := managedDataConnection(c, "rows-fresh.db")

	plan, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		Desired: regionsSchema(regionRow("NO", "Norway", 1)),
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.ManagedRows, qt.IsNil)
	c.Assert(plan.RowsFingerprint, qt.Equals, "")
}

// A plan that declares no rows reads as it always did, down to its name, so a
// plan saved before this change and one saved after it agree.
func TestPreparePlanFileWithoutDeclaredRowsKeepsItsName(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	conn := connectPlanSQLite(c, filepath.Join(dir, "no-rows.db"))
	desired := writePlanDesiredSchema(c, dir, "CREATE TABLE users (id INTEGER PRIMARY KEY);\n")

	plan, err := atlasschema.PreparePlanFile(context.Background(), conn, atlasschema.PlanFileOptions{
		ToURLs:  []string{desired},
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.ManagedRows, qt.IsNil)
	c.Assert(plan.RowsFingerprint, qt.Equals, "")
	sum := digest.FromString(plan.FromFingerprint + "\n" + plan.ToFingerprint).Encoded()
	c.Assert(plan.Name, qt.Equals, "plan_"+sum[:12])
}

// changingRows runs the competing statement after the planner has read both
// the catalog and the managed rows, before it renders their difference.
type changingRows struct {
	atlasschema.PlanRuntime
	conn   *dbschema.DatabaseConnection
	change string
}

func (r changingRows) DataServices(target string) (dataext.Services, error) {
	services, err := r.PlanRuntime.DataServices(target)
	services.Rows = r
	return services, err
}

func (r changingRows) TypeRows(ctx context.Context, req dataext.RowsRequest) (dataext.TypedRows, error) {
	_, err := r.conn.ExecContext(ctx, r.change)
	return dataext.TypedRows{ColumnTypes: req.DeclaredTypes, Live: req.Live, Desired: req.Desired}, err
}

func TestPreparePlanFileRefusesChangesDuringComparison(t *testing.T) {
	for _, tc := range []struct {
		name, change string
		rows         bool
	}{
		{"schema", `ALTER TABLE regions ADD COLUMN extra TEXT`, false},
		{"rows", `UPDATE regions SET name = 'concurrent' WHERE code = 'NO'`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			conn := managedDataConnection(c, "changed.db")
			applyPlan(c, conn, regionsSchema(regionRow("NO", "first", 1)))
			runtime := changingRows{PlanRuntime: must.Must(builtin.New()), conn: conn, change: tc.change}
			_, err := atlasschema.PreparePlanFile(t.Context(), conn, atlasschema.PlanFileOptions{
				Desired: regionsSchema(regionRow("NO", "planned", 1)), Runtime: runtime,
			})
			var stale *atlasschema.StalePlanError
			c.Assert(err, qt.ErrorAs, &stale)
			c.Assert(stale.Rows, qt.Equals, tc.rows)
		})
	}
}

func TestApplyRuntimePlanRechecksManagedRows(t *testing.T) {
	c := qt.New(t)
	ctx := t.Context()
	conn := managedDataConnection(c, "rows-confirmation.db")
	applyPlan(c, conn, regionsSchema(regionRow("NO", "first", 1)))
	plan, err := atlasschema.PrepareApply(ctx, conn, atlasschema.ApplyRuntimeOptions{
		Runtime: must.Must(builtin.New()), Desired: regionsSchema(regionRow("NO", "planned", 1)), RecheckTarget: true,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.RecheckTarget(ctx, nil), qt.IsNil)
	_, err = conn.ExecContext(ctx, `UPDATE regions SET name = 'concurrent' WHERE code = 'NO'`)
	c.Assert(err, qt.IsNil)
	err = plan.RecheckTarget(ctx, nil)
	var stale *atlasschema.StalePlanError
	c.Assert(err, qt.ErrorAs, &stale)
	c.Assert(stale.Rows, qt.IsTrue)
}
