// Package chplan plans ClickHouse-owned storage changes from captured table
// state and contributes operations to the host's complete dependency graph.
package chplan

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemavalidation"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/internal/chsql"
	"ptah.run/internal/chkey"
)

// Service plans changes to the sorting key, sampling key, TTL rules and
// settings of a surviving MergeTree table in place, and checks the storage
// dependencies of common column operations. A change to the engine, PARTITION
// BY or PRIMARY KEY is refused by name: ClickHouse has no ALTER TABLE for them.
// A planner that creates the table again takes such a change out of the
// request, asking [RecreationReason], and the service then accounts for the
// table's rebuild as a parent operation. When the
// sorting key gains an expression, the operation takes over the table's column
// additions, because ClickHouse adds to the key only columns the same ALTER
// TABLE adds. Its zero value supports concurrent use without database access.
type Service struct{}

// PlanFeatures returns complete receipts or a completed refusal with no usable
// prefix. Errors describe invalid requests or cancellation. A successful reply
// must join the host graph before any operation is rendered or executed.
func (Service) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if ctx == nil {
		return featureplan.Result{}, fmt.Errorf("%w: planning requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return featureplan.Result{}, err
	}
	if request.Target != platform.ClickHouse {
		return featureplan.Result{}, fmt.Errorf("%w: ClickHouse planning on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if len(request.ParentKinds) > 0 && !slices.Equal(request.ParentKinds, []schemaext.Kind{chschema.TableKind}) {
		return featureplan.Result{}, fmt.Errorf("%w: unsupported ClickHouse parent kinds", schemaext.ErrInvalidValue)
	}
	result := featureplan.Result{Complete: true}
	for i, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		planned, err := planChange(request, record, i)
		if err != nil {
			if canceled := ctx.Err(); canceled != nil {
				return featureplan.Result{}, canceled
			}
			return refusal(chdiff.TableKind, err, new(i), nil), nil
		}
		result.Contributions = append(result.Contributions, planned.contribution)
		result.Rewrites = append(result.Rewrites, planned.rewrites...)
		result.Changes = append(result.Changes, featureplan.ChangePlan{
			Subject: record.Subject, Kind: chdiff.TableKind, Strategy: planned.strategy,
			Steps: []plangraph.StepID{planned.contribution.Steps[0].ID},
		})
	}
	for i, table := range request.Tables {
		if table.Action == "" {
			continue
		}
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		strategy, err := assessParent(request, table)
		if err != nil {
			if canceled := ctx.Err(); canceled != nil {
				return featureplan.Result{}, canceled
			}
			return refusal(chschema.TableKind, err, nil, new(i)), nil
		}
		result.Parents = append(result.Parents, featureplan.ParentPlan{Subject: table.Subject, Kind: chschema.TableKind, Action: table.Action, Strategy: strategy})
	}
	if err := ctx.Err(); err != nil {
		return featureplan.Result{}, err
	}
	return result, nil
}

// RecreationReason reports whether ClickHouse can make change only by creating
// the table again, and if so which limit of the server says so, in a sentence
// without a final stop. That is the case for a change of a table's engine,
// PARTITION BY or PRIMARY KEY, of a setting the server fixes when the table is
// created, of an ORDER BY that MODIFY ORDER BY cannot make, and any change to a
// table outside the MergeTree family. It is also the case for a new sorting-key
// expression over a column the table has, which MODIFY ORDER BY takes only over
// columns it adds: existing names the columns of the table as it is, and
// declared those of the declaration. Service refuses such a change, so a
// planner that creates the table again takes it out of the request first. A
// change that is invalid, or refused for another reason, reports false.
func RecreationReason(change *chdiff.Table, existing, declared []string) (string, bool) {
	if change == nil {
		return "", false
	}
	if err := chsql.ValidateStorageChange(change.Before, change.After); err != nil {
		if required, ok := errors.AsType[*chsql.RecreateRequired](err); ok {
			return required.Limit, true
		}
		return "", false
	}
	after, err := change.After.Observed()
	if err != nil || chsql.SameKey(change.Before.OrderBy, after.OrderBy) {
		return "", false
	}
	key, err := chsql.SortingKey(change.Before.OrderBy, after.OrderBy, after.PrimaryKey)
	if err != nil {
		return "", false
	}
	universe := slices.Concat(existing, declared)
	slices.Sort(universe)
	used := referencedColumns(slices.Compact(universe), key.Added...)
	for _, name := range existing {
		if used[name] {
			return existingKeyColumn(name).(*chsql.RecreateRequired).Limit, true
		}
	}
	return "", false
}

func refusal(kind schemaext.Kind, err error, change, parent *int) featureplan.Result {
	code := schemavalidation.UnsupportedFeature
	if errors.Is(err, schemaext.ErrInvalidValue) {
		code = schemavalidation.InvalidSchema
	}
	return featureplan.Result{Complete: true, Diagnostics: []featureplan.Diagnostic{{
		Problem: schemavalidation.Diagnostic{Code: code, Kind: string(kind), Feature: "ClickHouse storage planning", Message: err.Error()},
		Change:  change, Parent: parent,
	}}}
}

// plannedChange is one table's storage operation, the common column additions
// it takes over, and the strategy its receipt states.
type plannedChange struct {
	contribution plangraph.Contribution[featureplan.Operation]
	rewrites     []plangraph.Rewrite
	strategy     string
}

func planChange(request featureplan.Request, record schemaext.ChangeRecord, index int) (plannedChange, error) {
	change, ok := record.Value.(*chdiff.Table)
	if !ok || change == nil {
		return plannedChange{}, fmt.Errorf("%w: expected ClickHouse table change", schemaext.ErrInvalidValue)
	}
	if err := chsql.ValidateStorageChange(change.Before, change.After); err != nil {
		return plannedChange{}, err
	}
	indexOfTable := slices.IndexFunc(request.Tables, func(table featureplan.Table) bool { return table.Subject.Key() == record.Subject.Key() })
	if indexOfTable < 0 {
		return plannedChange{}, fmt.Errorf("%w: table change requires captured parent state", schemaext.ErrInvalidValue)
	}
	table := request.Tables[indexOfTable]
	if table.Action != "" && table.Action != featureplan.AlterTable {
		return plannedChange{}, fmt.Errorf("%w: a storage change requires a surviving table outside a rebuild", schemaext.ErrInvalidValue)
	}
	before, after, err := capturedStorage(table)
	if err != nil {
		return plannedChange{}, err
	}
	projected, err := change.After.Observed()
	if err != nil {
		return plannedChange{}, err
	}
	if !chsql.SameTable(before, change.Before) || !chsql.SameTable(after, projected) {
		return plannedChange{}, fmt.Errorf("%w: storage change disagrees with captured parent operands", schemaext.ErrInvalidValue)
	}
	if err := keepsNullableKey(table, before, after); err != nil {
		return plannedChange{}, err
	}
	owner := "ptah.run/clickhouse"
	id := plangraph.StepID{Owner: owner, Name: fmt.Sprintf("table-storage/%d", index)}
	additions, err := keyColumnAdditions(request, table, before, after)
	if err != nil {
		return plannedChange{}, err
	}
	payload := &chast.AlterStorage{Change: *change.CloneChange().(*chdiff.Table), Columns: additions.columns}
	if err := payload.Validate(); err != nil {
		return plannedChange{}, err
	}
	subject := table.Subject
	subject.Kind = objectidentity.Kind(chschema.TableKind)
	step := plangraph.Step[featureplan.Operation]{
		ID:          id,
		Payload:     featureplan.Operation{Role: ast.AlterExtension, Parent: table.Subject, Payload: payload, Notes: additions.notes},
		Effects:     []plangraph.Effect{{Subject: table.Subject, Action: plangraph.Read}, {Subject: subject, Action: plangraph.Alter}},
		Transaction: plangraph.TransactionForbidden, Impact: payload.Effect(),
	}
	step.Effects = withEffects(step.Effects, additions.effects...)
	dependencies, effects, err := storageDependencies(request, table, before, after, id, additions)
	if err != nil {
		return plannedChange{}, err
	}
	step.Effects = withEffects(step.Effects, effects...)
	planned := plannedChange{
		contribution: plangraph.Contribution[featureplan.Operation]{Owner: owner, Steps: []plangraph.Step[featureplan.Operation]{step}, Dependencies: dependencies},
		strategy:     strategy(before, after, additions.columns),
	}
	if len(additions.steps) > 0 {
		planned.rewrites = []plangraph.Rewrite{{Sources: additions.steps, Replacement: id}}
	}
	return planned, nil
}

// keepsNullableKey refuses a change that turns allow_nullable_key off while
// the sorting key the table keeps holds an element that can be NULL.
// ClickHouse refuses such a table at CREATE TABLE and accepts the ALTER:
// measured on 26.3, `MODIFY SETTING allow_nullable_key = 0` runs on a table
// with a Nullable key element, and the table it leaves cannot be created
// again from its own description. A table that relies on the server's
// merge_tree default reads with the setting stated
// ([chkey.DependsOnServerNullableKey]), so a declaration that leaves it out would
// otherwise reset it on every apply.
func keepsNullableKey(table featureplan.Table, before, after *chschema.ObservedTable) error {
	if !chkey.AllowsNullableKey(before.Settings) || chkey.AllowsNullableKey(after.Settings) {
		return nil
	}
	types := make(map[string]string, len(table.Current.Table.Columns))
	for _, column := range table.Current.Table.Columns {
		types[column.Name] = column.DataType
	}
	if !chkey.KeyHoldsNull(after.OrderBy, types) {
		return nil
	}
	return fmt.Errorf("%w: the sorting key holds an element that can be NULL, which ClickHouse accepts only while allow_nullable_key is on; "+
		"keep allow_nullable_key = 1 in the table's SETTINGS", ptaherr.ErrUnsupportedFeature)
}

func strategy(before, after *chschema.ObservedTable, columns []chast.Column) string {
	clauses := chsql.Changed(before, after)
	names := make([]string, len(clauses))
	for i, clause := range clauses {
		names[i] = string(clause)
	}
	result := "change " + strings.Join(names, ", ") + " in place after the column additions the new clauses need and before removals of columns only the old ones use"
	if len(columns) > 0 {
		result += "; the table's new columns are added in the ALTER TABLE that changes the sorting key"
	}
	return result
}

func capturedStorage(table featureplan.Table) (before, after *chschema.ObservedTable, err error) {
	coverage := table.Current.FeatureCoverage
	if !table.Current.HasTable() || coverage.Representation() != schemaext.Observed || coverage.Lookup(chschema.TableKind, table.Subject).State != schemaext.Complete {
		return nil, nil, fmt.Errorf("%w: ClickHouse storage requires complete captured observation coverage", schemaext.ErrInvalidValue)
	}
	before, found, err := schemaext.FacetAs[*chschema.ObservedTable](table.Current.Table.Facets, chschema.TableKind)
	if err != nil || !found {
		return nil, nil, fmt.Errorf("%w: captured ClickHouse storage observation is missing or invalid", schemaext.ErrInvalidValue)
	}
	if err := chschema.ValidateObserved(before); err != nil {
		return nil, nil, err
	}
	if table.Action == featureplan.DropTable {
		return before, nil, nil
	}
	if knowledge, found := table.Desired.FeatureCoverage.SubjectKnowledge(chschema.TableKind, table.Subject); found &&
		(knowledge.State == schemaext.Uninspected || knowledge.State == schemaext.Unrepresentable) {
		return nil, nil, fmt.Errorf("%w: captured ClickHouse declaration has a storage knowledge limit: %s", schemaext.ErrInvalidValue, knowledge.Reason)
	}
	desired, found, err := schemaext.FacetAs[*chschema.DesiredTable](table.Desired.Table.Facets, chschema.TableKind)
	if err != nil || !found || !table.Desired.HasTable() {
		return nil, nil, fmt.Errorf("%w: captured ClickHouse storage declaration is missing or invalid", schemaext.ErrInvalidValue)
	}
	after, err = desired.Observed()
	return before, after, err
}
