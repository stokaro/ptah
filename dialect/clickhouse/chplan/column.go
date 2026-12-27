package chplan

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
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chkey"
	"ptah.run/internal/modelast"
)

// ColumnService plans changes to the CODEC and TTL of columns a table keeps.
// Each change is a step of chast.ModifyColumnStorage, which keeps the column's
// type, default, comment and rows, or two steps where a common step changes
// the column's type or a column its TTL reads. A table the plan creates, rebuilds
// or alters needs no step of its own: CREATE TABLE and ADD COLUMN write the
// declared clauses, and MODIFY COLUMN keeps the clauses a column holds. Its
// zero value supports concurrent use without database access.
type ColumnService struct{}

// PlanFeatures returns complete receipts or a completed refusal with no usable
// prefix. A clause is changed with the column's type as the server holds it,
// ahead of any common step that changes the column, whose MODIFY COLUMN keeps
// the clause. Two cases need a second step after the common ones.
//
// A codec fits some types and not others: measured on 24.10 and 26.11, CREATE
// TABLE and MODIFY COLUMN refuse T64 on a String with code 431, and a MODIFY
// COLUMN that changes the type refuses to leave a codec the new type cannot
// take. So where a common step changes the column's type, nullability or
// generation, a codec the declaration sets is set after it, and the codec the
// server holds is removed before it.
//
// A TTL reads columns, and the server resolves them when the statement runs:
// measured on 24.10 and 26.12, a TTL over a column the table does not have yet
// is refused with code 47. So a TTL over a column a common step adds or changes
// the type of is set after that step. The TTL the server holds goes before a
// step that changes the type of a column it reads, and it goes or is replaced
// before one that drops such a column. Errors describe invalid requests or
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
	expiry := ttlOrder(request, table, change)
	between := betweenSteps(change, expiry)
	if retyping && change.CodecChanges() {
		// The held codec may not fit the type to come.
		between.Codec = ""
	}
	first := &chast.ModifyColumnStorage{Column: record.Subject.Name.Source, Change: chdiff.Column{Before: change.Before, After: between}}
	last := &chast.ModifyColumnStorage{Column: first.Column, Change: chdiff.Column{Before: between, After: change.After}}
	if err := nameTTLType(first, table, record.Subject, heldType); err != nil {
		return contribution, plan, err
	}
	typeAfter := heldType
	if retyping {
		typeAfter = declaredType
	}
	if err := nameTTLType(last, table, record.Subject, typeAfter); err != nil {
		return contribution, plan, err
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
		following := altering
		if first.Change.TTLChanges() {
			following = slices.Concat(altering, expiry.retyped, expiry.dropped)
		}
		contribution.Dependencies = append(contribution.Dependencies, ordered([]plangraph.StepID{id}, following)...)
	}
	if last.Change.CodecChanges() || last.Change.TTLChanges() {
		preceding := slices.Concat(altering, expiry.after, plan.Steps)
		id := step(fmt.Sprintf("column/%d/after", position), last)
		contribution.Dependencies = append(contribution.Dependencies, ordered(preceding, []plangraph.StepID{id})...)
		if last.Change.TTLChanges() && last.Change.Before.TTL != "" {
			contribution.Dependencies = append(contribution.Dependencies, ordered([]plangraph.StepID{id}, expiry.dropped)...)
		}
	}
	plan.Strategy = "change the column's codec or TTL in place; the column keeps its values"
	return contribution, plan, nil
}

// betweenSteps is what the column holds after the first step of its change and
// before the second: the declared clauses, with the old TTL, or none, where the
// new one has to wait.
func betweenSteps(change *chdiff.Column, expiry ttlSteps) chdiff.ColumnClauses {
	between := change.After
	if len(expiry.after) > 0 {
		between.TTL = change.Before.TTL
	}
	if len(expiry.after) > 0 && expiry.clear {
		between.TTL = ""
	}
	return between
}

// nameTTLType gives operation the type typeOf returns for the column, which
// 24.10 requires in the statement that sets a TTL.
func nameTTLType(operation *chast.ModifyColumnStorage, table featureplan.Table, column objectidentity.ID, typeOf func(featureplan.Table, string) (string, bool)) error {
	if !operation.SetsTTL() {
		return nil
	}
	stated, found := typeOf(table, column.Name.Source)
	if !found {
		return fmt.Errorf("%w: column %s has no captured type, which setting its TTL names", schemaext.ErrInvalidValue, column)
	}
	operation.Type = stated
	return nil
}

// ordered puts each step of before ahead of each step of after.
func ordered(before, after []plangraph.StepID) []plangraph.Dependency {
	dependencies := make([]plangraph.Dependency, 0, len(before)*len(after))
	for _, first := range before {
		for _, second := range after {
			dependencies = append(dependencies, plangraph.Dependency{Before: first, After: second})
		}
	}
	return dependencies
}

// ttlSteps are the common steps the TTL change of one column is ordered
// against.
type ttlSteps struct {
	// after are the steps the new TTL is set after: each adds a column it
	// reads or changes the type of one.
	after []plangraph.StepID
	// retyped and dropped are the steps that change the type of a column the
	// old TTL reads, and the ones that drop one.
	retyped, dropped []plangraph.StepID
	// clear reports that the old TTL has to go before the new one can be set.
	clear bool
}

// ttlOrder reads, from the columns the two TTL expressions of change name, how
// its statements are ordered against the common steps of the table. A change
// that leaves the TTL alone is ordered against none.
func ttlOrder(request featureplan.Request, table featureplan.Table, change *chdiff.Column) ttlSteps {
	var steps ttlSteps
	if !change.TTLChanges() {
		return steps
	}
	columns := capturedColumns(request, table)
	before, after := chkey.ReferencedColumns(change.Before.TTL, columns), chkey.ReferencedColumns(change.After.TTL, columns)
	for _, common := range request.CommonSteps {
		if common.Parent.Key() != table.Subject.Key() || common.ColumnMetadataOnly {
			continue
		}
		for _, effect := range common.Effects {
			if !columnOf(effect.Subject, table.Subject) {
				continue
			}
			alters, drops := effect.Action == plangraph.Alter, effect.Action == plangraph.Drop
			if (alters || effect.Action == plangraph.Create) && usesColumn(request, table, after, effect.Subject) {
				steps.after = append(steps.after, common.ID)
			}
			if alters && usesColumn(request, table, before, effect.Subject) {
				steps.retyped = append(steps.retyped, common.ID)
			}
			if drops && usesColumn(request, table, before, effect.Subject) {
				steps.dropped = append(steps.dropped, common.ID)
			}
		}
	}
	steps.clear = len(steps.retyped) > 0
	return steps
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

// declaredType is the type of the named column as the plan writes it.
func declaredType(table featureplan.Table, name string) (string, bool) {
	for _, field := range table.Desired.Fields {
		if field.Name != name {
			continue
		}
		mapping, err := chcolumn.Type(modelast.FromField(field, table.Desired.Enums, platform.ClickHouse))
		return mapping.Type, err == nil && mapping.Type != ""
	}
	return "", false
}
