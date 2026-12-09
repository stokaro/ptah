package chplan_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/featureplan"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chplan"
	"ptah.run/dialect/clickhouse/chschema"
)

func observedWorkload(parent string, settings ...chschema.WorkloadSetting) *chschema.ObservedWorkloadEntity {
	return &chschema.ObservedWorkloadEntity{WorkloadEntity: chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: parent, Settings: settings}}}
}

func desiredWorkload(parent string, settings ...chschema.WorkloadSetting) *chschema.DesiredWorkloadEntity {
	return &chschema.DesiredWorkloadEntity{WorkloadEntity: chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: parent, Settings: settings}}}
}

func entityChange(name string, change *chdiff.WorkloadEntity) schemaext.ChangeRecord {
	return schemaext.ChangeRecord{Subject: chschema.WorkloadEntityRef(name), Value: change}
}

func step(name string) plangraph.StepID {
	return plangraph.StepID{Owner: "ptah.run/clickhouse", Name: "workload-entity/" + name}
}

// TestWorkloadEntityService_PlanFeatures_HappyPath orders the statements by
// the references between entities: a resource and a parent before the
// workload that names them, and a child before its parent's drop.
func TestWorkloadEntityService_PlanFeatures_HappyPath(t *testing.T) {
	c := qt.New(t)
	io := &chschema.DesiredWorkloadEntity{WorkloadEntity: chschema.WorkloadEntity{Resource: &chschema.Resource{
		Clauses: []chschema.ResourceClause{{Access: chschema.DiskRead, Disk: "default"}}}}}
	request := featureplan.Request{Target: platform.ClickHouse, Changes: []schemaext.ChangeRecord{
		entityChange("leaf", &chdiff.WorkloadEntity{After: desiredWorkload("team", chschema.WorkloadSetting{Name: "max_io_requests", Value: "1", Resource: "io"})}),
		entityChange("io", &chdiff.WorkloadEntity{After: io}),
		entityChange("team", &chdiff.WorkloadEntity{Before: observedWorkload("all"), After: desiredWorkload("all", chschema.WorkloadSetting{Name: "weight", Value: "2"})}),
		entityChange("old", &chdiff.WorkloadEntity{Before: observedWorkload("team")}),
		entityChange("old_child", &chdiff.WorkloadEntity{Before: observedWorkload("old")}),
	}}

	result, err := chplan.WorkloadEntityService{}.PlanFeatures(context.Background(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	c.Assert(result.Contributions, qt.HasLen, 1)
	c.Assert(result.Contributions[0].Dependencies, qt.DeepEquals, []plangraph.Dependency{
		{Before: step("io/create"), After: step("leaf/create")},
		{Before: step("team/alter"), After: step("leaf/create")},
		{Before: step("old_child/drop"), After: step("old/drop")},
	})
	strategies := make([]string, len(result.Changes))
	for i, change := range result.Changes {
		strategies[i] = change.Strategy
	}
	c.Assert(strategies, qt.DeepEquals, []string{
		"create the entity with CREATE WORKLOAD",
		"create the entity with CREATE RESOURCE",
		"replace the entity in place with CREATE OR REPLACE; the entities that name it keep naming it",
		"drop the workload with DROP WORKLOAD; the declaration states its parent but not it",
		"drop the workload with DROP WORKLOAD; the declaration states its parent but not it",
	})
}

func TestWorkloadEntityService_PlanFeatures_FailurePath(t *testing.T) {
	t.Run("form changes in place", func(t *testing.T) {
		c := qt.New(t)
		resource := &chschema.DesiredWorkloadEntity{WorkloadEntity: chschema.WorkloadEntity{Resource: &chschema.Resource{
			Clauses: []chschema.ResourceClause{{Access: chschema.DiskRead}}}}}
		request := featureplan.Request{Target: platform.ClickHouse, Changes: []schemaext.ChangeRecord{
			entityChange("x", &chdiff.WorkloadEntity{Before: observedWorkload(""), After: resource}),
		}}

		result, err := chplan.WorkloadEntityService{}.PlanFeatures(context.Background(), request)

		c.Assert(err, qt.IsNil)
		c.Assert(result.Contributions, qt.HasLen, 0)
		c.Assert(result.Diagnostics, qt.HasLen, 1)
		c.Assert(result.Diagnostics[0].Problem.Message, qt.Matches, `.*a ClickHouse WORKLOAD cannot become a RESOURCE in place.*`)
	})
	t.Run("wrong target", func(t *testing.T) {
		c := qt.New(t)
		result, err := chplan.WorkloadEntityService{}.PlanFeatures(context.Background(), featureplan.Request{Target: platform.MySQL})
		c.Assert(err, qt.ErrorMatches, `.*ClickHouse workload entity planning on "mysql"`)
		c.Assert(result.Complete, qt.IsFalse)
	})
}
