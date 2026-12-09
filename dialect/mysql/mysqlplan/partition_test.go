package mysqlplan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlast"
	"ptah.run/dialect/mysql/mysqldiff"
	"ptah.run/dialect/mysql/mysqlplan"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlpartition"
)

var (
	partitionTable       = objectidentity.NewBuilder(identifier.ForDialect("mysql")).TableParts("", "sales")
	partitionColumn      = objectidentity.NewBuilder(identifier.ForDialect("mysql")).Column("sales", "note")
	partitionOfTheTable  = objectidentity.ID{Kind: objectidentity.Kind(mysqlschema.PartitionKind), Schema: partitionTable.Schema, Name: partitionTable.Name}
	partitionCommonWrite = featureplan.CommonStep{ID: plangraph.StepID{Owner: "ptah.run/common/mysql", Name: "common/000001"},
		Effects: []plangraph.Effect{{Subject: partitionTable, Action: plangraph.Alter}, {Subject: partitionColumn, Action: plangraph.Create}}}
)

// partitionRequest plans the partitioning of the surviving table sales
// changing from before to after, each a clause or empty for none, beside the
// common steps given.
func partitionRequest(before, after string, common ...featureplan.CommonStep) featureplan.Request {
	change := &mysqldiff.Partition{}
	if before != "" {
		change.Before = new(mysqlschema.ObservedPartition(must.Must(mysqlpartition.Parse(before))))
	}
	if after != "" {
		change.After = new(mysqlschema.DesiredPartition(must.Must(mysqlpartition.Parse(after))))
	}
	return featureplan.Request{
		Target: "mysql", Identifiers: identifier.ForDialect("mysql"),
		Changes:     []schemaext.ChangeRecord{{Subject: partitionTable, Value: change}},
		Tables:      []featureplan.Table{{Action: featureplan.AlterTable, Subject: partitionTable}},
		CommonSteps: common,
	}
}

// A step asks for the lifecycle phase, reads the table and alters its
// partitioning, a subject of the table's own, so it shares no writer with the
// common statements that alter the table.
func TestPartitionService_StepShape(t *testing.T) {
	c := qt.New(t)

	result, err := mysqlplan.PartitionService{}.PlanFeatures(t.Context(), partitionRequest("", "HASH (id) PARTITIONS 2", partitionCommonWrite))

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 0)
	id := plangraph.StepID{Owner: mysqlschema.Owner, Name: "table-partition/0/0"}
	c.Assert(result.Contributions, qt.DeepEquals, []plangraph.Contribution[featureplan.Operation]{{
		Owner: mysqlschema.Owner,
		Steps: []plangraph.Step[featureplan.Operation]{{
			ID: id,
			Payload: featureplan.Operation{Role: ast.AlterExtension, Parent: partitionTable, Phase: featureplan.PhaseLifecycle,
				Payload: &mysqlast.AlterPartitioning{Action: mysqlast.Repartition,
					Partitioning: new(must.Must(mysqlpartition.Parse("HASH (id) PARTITIONS 2")))}},
			Effects:     []plangraph.Effect{{Subject: partitionTable, Action: plangraph.Read}, {Subject: partitionOfTheTable, Action: plangraph.Alter}},
			Transaction: plangraph.TransactionAllowed,
			Impact: schemaext.Effect{Impact: schemaext.Behavioral,
				Reason: "the statement rewrites every row of the table into its new layout and blocks writes to it while it runs; its rows are unchanged"},
		}},
	}})
	c.Assert(result.Changes, qt.DeepEquals, []featureplan.ChangePlan{{Subject: partitionTable, Kind: mysqldiff.PartitionKind,
		Strategy: "change the table's partitioning in place with ALTER TABLE", Steps: []plangraph.StepID{id}}})
}

// Each direction of a change takes its place among the table's other
// statements: a removal runs early, before them, and a partitioning the
// table gains or a change that keeps the key runs after them. A change of the
// key beside another change of the table removes the partitioning early and
// writes the declared one after them; alone it is one statement.
func TestPartitionService_Order(t *testing.T) {
	rows := []struct {
		name, before, after string
		common              []featureplan.CommonStep
		wantActions         []string
		wantPlacements      []plangraph.Placement
	}{
		{name: "removed", before: "HASH (id) PARTITIONS 2", common: []featureplan.CommonStep{partitionCommonWrite},
			wantActions: []string{mysqlast.RemovePartitioning}, wantPlacements: []plangraph.Placement{plangraph.PlacementEarly}},
		{name: "gained", after: "HASH (id) PARTITIONS 2", common: []featureplan.CommonStep{partitionCommonWrite},
			wantActions: []string{mysqlast.Repartition}, wantPlacements: []plangraph.Placement{plangraph.PlacementDefault}},
		{name: "a partition added", before: "RANGE (id) (PARTITION p0 VALUES LESS THAN (10))",
			after:       "RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))",
			common:      []featureplan.CommonStep{partitionCommonWrite},
			wantActions: []string{mysqlast.AddPartition}, wantPlacements: []plangraph.Placement{plangraph.PlacementDefault}},
		{name: "a new count of the same key", before: "HASH (id) PARTITIONS 2", after: "HASH (id) PARTITIONS 3",
			common:      []featureplan.CommonStep{partitionCommonWrite},
			wantActions: []string{mysqlast.Repartition}, wantPlacements: []plangraph.Placement{plangraph.PlacementDefault}},
		{name: "another key beside another change", before: "HASH (id) PARTITIONS 2", after: "HASH (note) PARTITIONS 2",
			common:         []featureplan.CommonStep{partitionCommonWrite},
			wantActions:    []string{mysqlast.RemovePartitioning, mysqlast.Repartition},
			wantPlacements: []plangraph.Placement{plangraph.PlacementEarly, plangraph.PlacementDefault}},
		{name: "another key alone", before: "HASH (id) PARTITIONS 2", after: "KEY (id) PARTITIONS 2",
			wantActions: []string{mysqlast.Repartition}, wantPlacements: []plangraph.Placement{plangraph.PlacementDefault}},
		{name: "another key beside a common step that only reads the table", before: "HASH (id) PARTITIONS 2", after: "HASH (note) PARTITIONS 2",
			common: []featureplan.CommonStep{{ID: plangraph.StepID{Owner: "ptah.run/common/mysql", Name: "common/000001"},
				Effects: []plangraph.Effect{{Subject: partitionTable, Action: plangraph.Read}}}},
			wantActions: []string{mysqlast.Repartition}, wantPlacements: []plangraph.Placement{plangraph.PlacementDefault}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := mysqlplan.PartitionService{}.PlanFeatures(t.Context(), partitionRequest(row.before, row.after, row.common...))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Diagnostics, qt.HasLen, 0)
			c.Assert(result.Contributions, qt.HasLen, 1)
			var actions []string
			var placements []plangraph.Placement
			var ids []plangraph.StepID
			for _, step := range result.Contributions[0].Steps {
				actions = append(actions, step.Payload.Payload.(*mysqlast.AlterPartitioning).Action)
				placements = append(placements, step.Placement)
				ids = append(ids, step.ID)
			}
			c.Assert(actions, qt.DeepEquals, row.wantActions)
			c.Assert(placements, qt.DeepEquals, row.wantPlacements)
			var chain []plangraph.Dependency
			for i := 1; i < len(ids); i++ {
				chain = append(chain, plangraph.Dependency{Before: ids[i-1], After: ids[i]})
			}
			c.Assert(result.Contributions[0].Dependencies, qt.DeepEquals, chain)
		})
	}
}
