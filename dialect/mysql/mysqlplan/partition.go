package mysqlplan

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlast"
	"ptah.run/dialect/mysql/mysqldiff"
	"ptah.run/dialect/mysql/mysqlschema"
)

// PartitionService plans a change to the partitioning of a table that
// survives, as the statements [mysqlast.PartitionChanges] returns, and
// accounts for the partitioning of every other table through the common table
// operations: CREATE TABLE writes it, DROP TABLE removes it, and a rebuilt
// table is created with it. Its zero value is ready for concurrent use.
//
// The statements run after every common statement that changes the table, so
// a column or a primary key the declared partitioning needs exists first.
type PartitionService struct{}

// PlanFeatures returns complete receipts or a completed refusal with no
// usable prefix. Errors describe invalid requests or cancellation.
func (PartitionService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if ctx == nil {
		return featureplan.Result{}, fmt.Errorf("%w: planning requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return featureplan.Result{}, err
	}
	if request.Target != platform.MySQL && request.Target != platform.MariaDB {
		return featureplan.Result{}, fmt.Errorf("%w: MySQL partitioning planning on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if len(request.ParentKinds) > 0 && !slices.Equal(request.ParentKinds, []schemaext.Kind{mysqlschema.PartitionKind}) {
		return featureplan.Result{}, fmt.Errorf("%w: unsupported MySQL partitioning parent kinds", schemaext.ErrInvalidValue)
	}
	result := featureplan.Result{Complete: true}
	for i, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		contribution, plan, err := planPartition(request, record, i)
		if err != nil {
			return refusal(mysqldiff.PartitionKind, "MySQL partitioning", err, new(i), nil), nil
		}
		if len(contribution.Steps) > 0 {
			result.Contributions = append(result.Contributions, contribution)
		}
		result.Changes = append(result.Changes, plan)
	}
	for i, table := range request.Tables {
		if table.Action == "" || len(request.ParentKinds) == 0 {
			continue
		}
		strategy, err := partitionStrategy(table.Action)
		if err != nil {
			return refusal(mysqlschema.PartitionKind, "MySQL partitioning", err, nil, new(i)), nil
		}
		result.Parents = append(result.Parents, featureplan.ParentPlan{Subject: table.Subject, Kind: mysqlschema.PartitionKind, Action: table.Action, Strategy: strategy})
	}
	return result, ctx.Err()
}

func partitionStrategy(action featureplan.ParentAction) (string, error) {
	switch action {
	case featureplan.CreateTable:
		return "CREATE TABLE writes the declared partitioning", nil
	case featureplan.AlterTable:
		return "the table keeps the partitioning it holds unless a planned partitioning change writes the declared one", nil
	case featureplan.DropTable:
		return "remove the partitions with the table", nil
	case featureplan.RebuildTable:
		return "the rebuilt table is created with the declared partitioning", nil
	default:
		return "", fmt.Errorf("MySQL partitioning has no plan for parent action %q", action)
	}
}

func planPartition(request featureplan.Request, record schemaext.ChangeRecord, position int) (plangraph.Contribution[featureplan.Operation], featureplan.ChangePlan, error) {
	var contribution plangraph.Contribution[featureplan.Operation]
	plan := featureplan.ChangePlan{Subject: record.Subject, Kind: mysqldiff.PartitionKind}
	change, ok := record.Value.(*mysqldiff.Partition)
	if !ok || record.Subject.Kind != objectidentity.KindTable {
		return contribution, plan, fmt.Errorf("%w: expected a MySQL partitioning change on a table", schemaext.ErrInvalidValue)
	}
	if err := mysqldiff.ValidatePartition(change); err != nil {
		return contribution, plan, err
	}
	table := slices.IndexFunc(request.Tables, func(table featureplan.Table) bool { return table.Subject.Key() == record.Subject.Key() })
	if table >= 0 && request.Tables[table].Action == featureplan.RebuildTable {
		plan.Strategy = "the rebuilt table is created with the declared partitioning"
		return contribution, plan, nil
	}
	if table >= 0 && request.Tables[table].Action != "" && request.Tables[table].Action != featureplan.AlterTable {
		return contribution, plan, fmt.Errorf("%w: a partitioning change of %s requires a surviving table", schemaext.ErrInvalidValue, record.Subject)
	}
	var before, after *mysqlschema.Partitioning
	if change.Before != nil {
		before = new(mysqlschema.Partitioning(*change.Before))
	}
	if change.After != nil {
		after = new(mysqlschema.Partitioning(*change.After))
	}
	operations := mysqlast.PartitionChanges(before, after)
	contribution.Owner = mysqlschema.Owner
	var previous *plangraph.StepID
	for i, operation := range operations {
		if err := operation.Validate(); err != nil {
			return contribution, plan, err
		}
		id := plangraph.StepID{Owner: contribution.Owner, Name: fmt.Sprintf("table-partition/%d/%d", position, i)}
		contribution.Steps = append(contribution.Steps, plangraph.Step[featureplan.Operation]{
			ID:      id,
			Payload: featureplan.Operation{Role: ast.AlterExtension, Parent: record.Subject, Payload: operation},
			Effects: []plangraph.Effect{{Subject: record.Subject, Action: plangraph.Alter}},
			// A MySQL-family DDL statement commits whatever transaction it
			// runs in, as the common statements around it do.
			Transaction: plangraph.TransactionAllowed, Impact: operation.Effect(),
		})
		for _, common := range request.CommonSteps {
			if touches(common.Effects, record.Subject) {
				contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: common.ID, After: id})
			}
		}
		if previous != nil {
			contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: *previous, After: id})
		}
		previous = new(id)
		plan.Steps = append(plan.Steps, id)
	}
	plan.Strategy = "change the table's partitioning in place with ALTER TABLE"
	return contribution, plan, nil
}

// touches reports an effect on table or on an object of it.
func touches(effects []plangraph.Effect, table objectidentity.ID) bool {
	for _, effect := range effects {
		if effect.Subject.Key() == table.Key() || indexOf(effect.Subject, table) {
			return true
		}
	}
	return false
}
