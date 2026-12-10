package chreverse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/featureplan"
	"ptah.run/core/plangraph"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chplan"
	"ptah.run/dialect/clickhouse/chreverse"
	"ptah.run/dialect/clickhouse/chschema"
)

func workloadUnder(parent string, settings ...chschema.WorkloadSetting) chschema.WorkloadEntity {
	return chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: parent, Settings: settings}}
}

func diskResource(disk string) chschema.WorkloadEntity {
	return chschema.WorkloadEntity{Resource: &chschema.Resource{Clauses: []chschema.ResourceClause{{Access: chschema.DiskRead, Disk: disk}}}}
}

func observedEntity(entity chschema.WorkloadEntity) *chschema.ObservedWorkloadEntity {
	return &chschema.ObservedWorkloadEntity{WorkloadEntity: entity}
}

func desiredEntity(entity chschema.WorkloadEntity) *chschema.DesiredWorkloadEntity {
	return &chschema.DesiredWorkloadEntity{WorkloadEntity: entity}
}

func workloadChange(name string, change *chdiff.WorkloadEntity) schemaext.ChangeRecord {
	return schemaext.ChangeRecord{Subject: chschema.WorkloadEntityRef(name), Value: change}
}

func reverseWorkloads(c *qt.C, records ...schemaext.ChangeRecord) []schemaext.Reversal {
	c.Helper()
	return must.Must(chreverse.WorkloadEntityService{}.ReverseChanges(c.Context(), schemaext.ReversalRequest{Target: "clickhouse", Changes: records}))
}

// Each inverse restores what the server held before the forward change: a
// creation is dropped, a drop is created again from the captured definition,
// and a replacement is replaced back. The forward state is the entity the
// forward change leaves, and none is left by a drop.
func TestWorkloadEntityReversal(t *testing.T) {
	held := workloadUnder("all", chschema.WorkloadSetting{Name: "weight", Value: "1"})
	planned := workloadUnder("team", chschema.WorkloadSetting{Name: "weight", Value: "3"})
	for _, test := range []struct {
		name          string
		change        *chdiff.WorkloadEntity
		inverseBefore *chschema.ObservedWorkloadEntity
		inverseAfter  *chschema.DesiredWorkloadEntity
		forwardState  schemaext.Value
		strategy      string
	}{
		{
			name:          "a created workload",
			change:        &chdiff.WorkloadEntity{After: desiredEntity(planned)},
			inverseBefore: observedEntity(planned),
			forwardState:  observedEntity(planned),
			strategy:      "drop the created entity with DROP WORKLOAD",
		},
		{
			name:          "a created resource",
			change:        &chdiff.WorkloadEntity{After: desiredEntity(diskResource("default"))},
			inverseBefore: observedEntity(diskResource("default")),
			forwardState:  observedEntity(diskResource("default")),
			strategy:      "drop the created entity with DROP RESOURCE",
		},
		{
			name:         "a dropped workload",
			change:       &chdiff.WorkloadEntity{Before: observedEntity(held)},
			inverseAfter: desiredEntity(held),
			strategy:     "create the dropped entity again from its captured definition with CREATE WORKLOAD",
		},
		{
			name:          "a replaced workload",
			change:        &chdiff.WorkloadEntity{Before: observedEntity(held), After: desiredEntity(planned)},
			inverseBefore: observedEntity(planned),
			inverseAfter:  desiredEntity(held),
			forwardState:  observedEntity(planned),
			strategy:      "replace the entity back with its captured definition with CREATE OR REPLACE WORKLOAD",
		},
		{
			name:          "a replaced resource",
			change:        &chdiff.WorkloadEntity{Before: observedEntity(diskResource("default")), After: desiredEntity(diskResource("s3"))},
			inverseBefore: observedEntity(diskResource("s3")),
			inverseAfter:  desiredEntity(diskResource("default")),
			forwardState:  observedEntity(diskResource("s3")),
			strategy:      "replace the entity back with its captured definition with CREATE OR REPLACE RESOURCE",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			record := workloadChange("leaf", test.change)

			reversals := reverseWorkloads(c, record)

			c.Assert(reversals, qt.HasLen, 1)
			c.Assert(reversals[0].Change.Subject, qt.Equals, record.Subject)
			c.Assert(reversals[0].Change.Value, qt.DeepEquals, schemaext.ChangeValue(&chdiff.WorkloadEntity{Before: test.inverseBefore, After: test.inverseAfter}))
			c.Assert(reversals[0].Strategy, qt.Equals, test.strategy)
			c.Assert(reversals[0].Limitations, qt.IsNil)
			c.Assert(reversals[0].ForwardState, qt.DeepEquals, []schemaext.ProjectedValue{
				{Placement: schemaext.ObjectPlacement, Kind: chschema.WorkloadEntityKind, Value: test.forwardState}})
		})
	}
}

// The inverses share no operand with the forward change, so a planner that
// rewrites one cannot change the captured definition.
func TestWorkloadEntityReversalCopiesTheOperands(t *testing.T) {
	c := qt.New(t)
	before := observedEntity(workloadUnder("all"))
	after := desiredEntity(workloadUnder("team"))

	reversals := reverseWorkloads(c, workloadChange("leaf", &chdiff.WorkloadEntity{Before: before, After: after}))
	inverse := reversals[0].Change.Value.(*chdiff.WorkloadEntity)
	inverse.After.Workload.Parent = "changed"
	inverse.Before.Workload.Parent = "changed"

	c.Assert(before.Workload.Parent, qt.Equals, "all")
	c.Assert(after.Workload.Parent, qt.Equals, "team")
}

// The reverse of a batch that creates a parent, a workload under it and a
// resource the workload names drops the workload before the parent and the
// resource: the server refuses to drop an entity another entity still names.
// A replacement that moved a held workload under the created parent is
// replaced back before the parent goes.
func TestWorkloadEntityReversalPlansChildrenFirst(t *testing.T) {
	c := qt.New(t)
	forward := []schemaext.ChangeRecord{
		workloadChange("team", &chdiff.WorkloadEntity{After: desiredEntity(workloadUnder("all"))}),
		workloadChange("io", &chdiff.WorkloadEntity{After: desiredEntity(diskResource("default"))}),
		workloadChange("leaf", &chdiff.WorkloadEntity{After: desiredEntity(workloadUnder("team",
			chschema.WorkloadSetting{Name: "max_io_requests", Value: "1", Resource: "io"}))}),
		workloadChange("held", &chdiff.WorkloadEntity{Before: observedEntity(workloadUnder("all")), After: desiredEntity(workloadUnder("team"))}),
	}
	reversals := reverseWorkloads(c, forward...)
	inverse := make([]schemaext.ChangeRecord, len(reversals))
	for i, reversal := range reversals {
		inverse[i] = reversal.Change
	}

	result, err := chplan.WorkloadEntityService{}.PlanFeatures(c.Context(), featureplan.Request{Target: "clickhouse", Changes: inverse})

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	c.Assert(result.Contributions, qt.HasLen, 1)
	step := func(name string) plangraph.StepID {
		return plangraph.StepID{Owner: "ptah.run/clickhouse", Name: "workload-entity/" + name}
	}
	c.Assert(result.Contributions[0].Dependencies, qt.DeepEquals, []plangraph.Dependency{
		{Before: step("leaf/drop"), After: step("team/drop")},
		{Before: step("held/alter"), After: step("team/drop")},
		{Before: step("leaf/drop"), After: step("io/drop")},
	})
}

func TestWorkloadEntityReversal_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		target  string
		changes []schemaext.ChangeRecord
		want    error
		message string
	}{
		{
			name: "another target", target: "postgres", want: ptaherr.ErrUnsupportedDialect,
			message: `unsupported database dialect: ClickHouse workload entity reversal on "postgres"`,
		},
		{
			name: "another change", target: "clickhouse", want: schemaext.ErrInvalidValue,
			changes: []schemaext.ChangeRecord{{Subject: chschema.WorkloadEntityRef("leaf"), Value: &chdiff.RowPolicy{}}},
			message: `invalid feature value: reversal requires a ClickHouse workload entity change, got \*chdiff.RowPolicy`,
		},
		{
			name: "a change with no entity", target: "clickhouse", want: schemaext.ErrInvalidValue,
			changes: []schemaext.ChangeRecord{workloadChange("leaf", &chdiff.WorkloadEntity{})},
			message: `no reversal for ClickHouse workload entity "leaf": invalid feature value: a ClickHouse workload entity change requires an entity on at least one side`,
		},
		{
			name: "a resource replaced by a workload", target: "clickhouse", want: schemaext.ErrInvalidValue,
			changes: []schemaext.ChangeRecord{workloadChange("io", &chdiff.WorkloadEntity{
				Before: observedEntity(diskResource("default")), After: desiredEntity(workloadUnder("all"))})},
			message: `no reversal for ClickHouse workload entity "io": invalid feature value: a ClickHouse RESOURCE cannot become a WORKLOAD in place`,
		},
		{
			name: "a subject of another kind", target: "clickhouse", want: schemaext.ErrInvalidValue,
			changes: []schemaext.ChangeRecord{{Subject: chschema.RowPolicyRef("app", "orders", "tenant"), Value: &chdiff.WorkloadEntity{After: desiredEntity(workloadUnder(""))}}},
			message: `invalid feature value: a ClickHouse workload entity reference has kind "ptah.run/clickhouse/workload-entity" and a name alone`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			reversals, err := chreverse.WorkloadEntityService{}.ReverseChanges(c.Context(), schemaext.ReversalRequest{Target: test.target, Changes: test.changes})

			c.Assert(err, qt.ErrorIs, test.want)
			c.Assert(err, qt.ErrorMatches, test.message)
			c.Assert(reversals, qt.IsNil)
		})
	}
}
