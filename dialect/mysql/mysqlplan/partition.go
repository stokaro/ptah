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
	"ptah.run/internal/mysqlpartition"
)

// PartitionService plans a change to the partitioning of a table that
// survives, as the statements [mysqlast.PartitionChanges] returns, and
// accounts for the partitioning of every other table through the common table
// operations: CREATE TABLE writes it, DROP TABLE removes it, and a rebuilt
// table is created with it. Its zero value is ready for concurrent use.
//
// The server holds a partitioned table to its partitioning: every unique key,
// the primary key included, must hold each column the partitioning uses
// (ERROR 1503), such a column cannot be dropped (ERROR 3855), and no foreign
// key may point into the table (ERROR 1506). So where the plan changes the
// table, or a key into it, the order depends on the direction:
//
//   - REMOVE PARTITIONING runs before every other change of the table, so the
//     old partitioning does not refuse a key, a column or a foreign key
//     change it would not allow.
//   - PARTITION BY on a table that has none, and the changes that keep the
//     method and the key (ADD, DROP and REORGANIZE PARTITION, and a new count
//     of HASH or KEY partitions), run after every other change of the table,
//     so the columns and keys the declared partitioning needs exist first and
//     the foreign keys it cannot have are gone.
//   - A change of the method or the key, where the plan changes the table in
//     another way too, removes the partitioning first and partitions the
//     table again last, which rewrites the table twice; without another
//     change it is one PARTITION BY.
//
// Each step asks for the lifecycle phase, reads the table and alters its
// partitioning, a subject of the table's own, so the host orders it against
// the table's common statements. A removal is placed early, and the host runs
// it at the start of its span; any other step runs at the end of the span,
// since the host runs a step of the default placement after the common steps
// its dependencies leave unordered. That reaches a foreign key of another
// table, which names no effect on this one.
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
	contribution.Owner = mysqlschema.Owner
	subject := partitioningSubject(record.Subject)
	var previous *plangraph.StepID
	for i, statement := range partitionStatements(before, after, request.CommonSteps, record.Subject) {
		if err := statement.operation.Validate(); err != nil {
			return contribution, plan, err
		}
		id := plangraph.StepID{Owner: contribution.Owner, Name: fmt.Sprintf("table-partition/%d/%d", position, i)}
		contribution.Steps = append(contribution.Steps, plangraph.Step[featureplan.Operation]{
			ID: id,
			Payload: featureplan.Operation{Role: ast.AlterExtension, Parent: record.Subject, Payload: statement.operation,
				Phase: featureplan.PhaseLifecycle},
			Effects: []plangraph.Effect{{Subject: record.Subject, Action: plangraph.Read}, {Subject: subject, Action: plangraph.Alter}},
			// A MySQL-family DDL statement commits whatever transaction it
			// runs in, as the common statements around it do.
			Transaction: plangraph.TransactionAllowed, Impact: statement.operation.Effect(), Placement: statement.placement,
		})
		if previous != nil {
			contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: *previous, After: id})
		}
		previous = new(id)
		plan.Steps = append(plan.Steps, id)
	}
	plan.Strategy = "change the table's partitioning in place with ALTER TABLE"
	return contribution, plan, nil
}

// partitioningSubject is the subject a step that changes the partitioning of
// table alters: the table's identity under the partitioning's kind. A
// statement that changes the table writes the table, which has one writer in
// a plan, the host's common steps; the partitioning is the owner's own.
func partitioningSubject(table objectidentity.ID) objectidentity.ID {
	table.Kind = objectidentity.Kind(mysqlschema.PartitionKind)
	return table
}

// partitionStatement is one statement of a partitioning change and where it
// runs among the table's other statements.
type partitionStatement struct {
	operation *mysqlast.AlterPartitioning
	placement plangraph.Placement
}

// partitionStatements returns the statements that change table, partitioned
// as before, into one partitioned as after, with the placement each takes, as
// [PartitionService] orders them beside the common steps.
func partitionStatements(before, after *mysqlschema.Partitioning, steps []featureplan.CommonStep, table objectidentity.ID) []partitionStatement {
	operations := mysqlast.PartitionChanges(before, after)
	rekeyed := before != nil && after != nil && !mysqlpartition.SameKey(*before, *after)
	if rekeyed && touchedByCommon(steps, table) {
		operations = append([]*mysqlast.AlterPartitioning{{Action: mysqlast.RemovePartitioning}}, operations...)
	}
	statements := make([]partitionStatement, 0, len(operations))
	for _, operation := range operations {
		placement := plangraph.PlacementDefault
		if operation.Action == mysqlast.RemovePartitioning {
			placement = plangraph.PlacementEarly
		}
		statements = append(statements, partitionStatement{operation: operation, placement: placement})
	}
	return statements
}

// touchedByCommon reports whether a common step changes table: writes it, or
// writes a column, an index or a key of it.
func touchedByCommon(steps []featureplan.CommonStep, table objectidentity.ID) bool {
	return slices.ContainsFunc(steps, func(step featureplan.CommonStep) bool { return touches(step.Effects, table) })
}

// touches reports a write of table or of an object of it.
func touches(effects []plangraph.Effect, table objectidentity.ID) bool {
	for _, effect := range effects {
		if effect.Action != plangraph.Read && (effect.Subject.Key() == table.Key() || indexOf(effect.Subject, table)) {
			return true
		}
	}
	return false
}
