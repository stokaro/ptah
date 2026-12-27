package chplan

import (
	"context"
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chkey"
)

// ColumnService plans changes to the CODEC and TTL of columns a table keeps.
// Each change is a step of chast.ModifyColumnStorage, which keeps the column's
// type, default, comment and rows, or two steps where a common step changes
// the column's type. A table the plan creates, rebuilds
// or alters needs no step of its own: CREATE TABLE and ADD COLUMN write the
// declared clauses, and MODIFY COLUMN keeps the clauses a column holds. Its
// zero value supports concurrent use without database access.
type ColumnService struct{}

// PlanFeatures returns complete receipts or a completed refusal with no usable
// prefix. A TTL is set with the column's type as the server holds it, so the
// step runs ahead of any common step that changes the column, whose MODIFY
// COLUMN keeps the TTL.
//
// A codec fits some types and not others: measured on 24.10 and 26.11, CREATE
// TABLE and MODIFY COLUMN refuse T64 on a String with code 431, and a MODIFY
// COLUMN that changes the type refuses to leave a codec the new type cannot
// take. So where a common step changes the column's type, nullability or
// generation, a codec the declaration sets is set after it, and the codec the
// server holds is removed before it. Errors describe invalid requests or
// cancellation.
func (ColumnService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if ctx == nil {
		return featureplan.Result{}, fmt.Errorf("%w: column storage planning requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return featureplan.Result{}, err
	}
	if request.Target != platform.ClickHouse {
		return featureplan.Result{}, fmt.Errorf("%w: ClickHouse column storage planning on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	result := featureplan.Result{Complete: true}
	for i, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		contribution, plan, err := planColumnChange(request, record, i)
		if err != nil {
			refused := refusal(chdiff.ColumnKind, err, new(i), nil)
			refused.Diagnostics[0].Problem.Feature = "ClickHouse column storage planning"
			return refused, nil
		}
		result.Contributions = append(result.Contributions, contribution)
		result.Changes = append(result.Changes, plan)
	}
	for _, table := range request.Tables {
		if table.Action == "" || len(request.ParentKinds) == 0 {
			continue
		}
		result.Parents = append(result.Parents, featureplan.ParentPlan{
			Subject: table.Subject, Kind: chschema.ColumnKind, Action: table.Action, Strategy: columnParentStrategy(table.Action),
		})
	}
	return result, ctx.Err()
}

// columnParentStrategy says what becomes of the columns' clauses when the
// common plan acts on their table.
func columnParentStrategy(action featureplan.ParentAction) string {
	switch action {
	case featureplan.CreateTable:
		return "CREATE TABLE writes each column's declared codec and TTL"
	case featureplan.RebuildTable:
		return "the new table takes each column's codec and TTL from its declaration"
	case featureplan.DropTable:
		return "the columns' codecs and TTLs go with the table"
	default:
		return "a column the plan adds takes its declared codec and TTL, and MODIFY COLUMN keeps the clauses a column holds"
	}
}

func planColumnChange(request featureplan.Request, record schemaext.ChangeRecord, position int) (plangraph.Contribution[featureplan.Operation], featureplan.ChangePlan, error) {
	var contribution plangraph.Contribution[featureplan.Operation]
	plan := featureplan.ChangePlan{Subject: record.Subject, Kind: chdiff.ColumnKind}
	change, ok := record.Value.(*chdiff.Column)
	if !ok || record.Subject.Kind != objectidentity.KindColumn || record.Subject.Name.Empty() || record.Subject.Parent.Empty() {
		return contribution, plan, fmt.Errorf("%w: expected a ClickHouse change on a column", schemaext.ErrInvalidValue)
	}
	if err := chdiff.ValidateColumn(change); err != nil {
		return contribution, plan, err
	}
	table, found := columnTable(request, record.Subject)
	if !found {
		return contribution, plan, fmt.Errorf("%w: column %s belongs to no captured table", schemaext.ErrInvalidValue, record.Subject)
	}
	altering, retyping := commonAlters(request, record.Subject)
	first := &chast.ModifyColumnStorage{Column: record.Subject.Name.Source, Change: *change}
	var last *chast.ModifyColumnStorage
	if retyping && change.CodecChanges() && change.After.Codec != "" {
		last = &chast.ModifyColumnStorage{Column: first.Column, Change: chdiff.Column{
			Before: chdiff.ColumnClauses{TTL: change.After.TTL}, After: change.After,
		}}
		first.Change.After.Codec = ""
	}
	if first.SetsTTL() {
		held, found := heldType(table, record.Subject.Name.Source)
		if !found {
			return contribution, plan, fmt.Errorf("%w: column %s has no captured type, which setting its TTL names", schemaext.ErrInvalidValue, record.Subject)
		}
		first.Type = held
	}
	contribution.Owner = "ptah.run/clickhouse"
	// The step writes the column's clauses, a subject of their own: the
	// common plan owns the column, and a subject has one writer. Reading the
	// column orders the step against a common step that changes it.
	clauses := record.Subject
	clauses.Kind = objectidentity.Kind(chschema.ColumnKind)
	step := func(name string, operation *chast.ModifyColumnStorage) plangraph.StepID {
		id := plangraph.StepID{Owner: contribution.Owner, Name: name}
		contribution.Steps = append(contribution.Steps, plangraph.Step[featureplan.Operation]{
			ID: id, Payload: featureplan.Operation{Role: ast.AlterExtension, Parent: table.Subject, Payload: operation},
			Effects: []plangraph.Effect{
				{Subject: table.Subject, Action: plangraph.Read}, {Subject: record.Subject, Action: plangraph.Read},
				{Subject: clauses, Action: plangraph.Alter},
			},
			Transaction: plangraph.TransactionForbidden, Impact: operation.Effect(),
		})
		plan.Steps = append(plan.Steps, id)
		return id
	}
	if first.Change.CodecChanges() || first.Change.TTLChanges() {
		id := step(fmt.Sprintf("column/%d", position), first)
		for _, common := range altering {
			contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: id, After: common})
		}
		if first.Change.TTLChanges() {
			contribution.Dependencies = append(contribution.Dependencies, columnTTLDependencies(request, table, record.Subject, change, id)...)
		}
	}
	if last != nil {
		id := step(fmt.Sprintf("column/%d/codec", position), last)
		for _, common := range altering {
			contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: common, After: id})
		}
	}
	plan.Strategy = "change the column's codec or TTL in place; the column keeps its values"
	return contribution, plan, nil
}

// columnTTLDependencies orders a TTL around changes to the other columns it
// reads. The column that owns the TTL has its own ordering because setting a
// TTL also names that column's type.
func columnTTLDependencies(request featureplan.Request, table featureplan.Table, column objectidentity.ID, change *chdiff.Column, id plangraph.StepID) []plangraph.Dependency {
	columns := capturedColumns(request, table)
	before := chkey.ReferencedColumns(change.Before.TTL, columns)
	after := chkey.ReferencedColumns(change.After.TTL, columns)
	var dependencies []plangraph.Dependency
	for _, common := range request.CommonSteps {
		if common.Parent.Key() != table.Subject.Key() || common.ColumnMetadataOnly {
			continue
		}
		for _, effect := range common.Effects {
			if !columnOf(effect.Subject, table.Subject) || effect.Subject.Key() == column.Key() {
				continue
			}
			reads := usesColumn(request, table, after, effect.Subject)
			switch {
			case reads && (effect.Action == plangraph.Create || effect.Action == plangraph.Alter):
				dependencies = append(dependencies, plangraph.Dependency{Before: common.ID, After: id})
			case !reads && (effect.Action == plangraph.Drop || effect.Action == plangraph.Alter) && usesColumn(request, table, before, effect.Subject):
				dependencies = append(dependencies, plangraph.Dependency{Before: id, After: common.ID})
			}
		}
	}
	return dependencies
}

// commonAlters lists the common steps that alter column, and reports whether
// one of them changes more than its comment or default.
func commonAlters(request featureplan.Request, column objectidentity.ID) ([]plangraph.StepID, bool) {
	var steps []plangraph.StepID
	retyping := false
	for _, common := range request.CommonSteps {
		for _, effect := range common.Effects {
			if effect.Subject.Key() == column.Key() && effect.Action == plangraph.Alter {
				steps = append(steps, common.ID)
				retyping = retyping || !common.ColumnMetadataOnly
			}
		}
	}
	return steps, retyping
}

// columnTable is the captured table column belongs to.
func columnTable(request featureplan.Request, column objectidentity.ID) (featureplan.Table, bool) {
	for _, table := range request.Tables {
		if columnOf(column, table.Subject) {
			return table, true
		}
	}
	return featureplan.Table{}, false
}

// heldType is the type of the named column as the server prints it.
func heldType(table featureplan.Table, name string) (string, bool) {
	for _, column := range table.Current.Table.Columns {
		if column.Name == name && column.DataType != "" {
			return column.DataType, true
		}
	}
	return "", false
}
