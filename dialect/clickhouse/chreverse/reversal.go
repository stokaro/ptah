// Package chreverse reverses captured ClickHouse storage changes and reports
// data that restoring the definition cannot recover.
package chreverse

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/internal/chsql"
	"ptah.run/internal/ownerservice"
)

var tableOwner = ownerservice.On("ClickHouse", platform.ClickHouse)

// Service reconstructs the storage clauses of a table from complete operands.
// Its zero value is ready for concurrent use and never reads a database.
type Service struct{}

// ReverseChanges preserves input order and returns no partial result on error
// or cancellation. ForwardState is a prediction for planning, never inspection
// evidence. Unsupported storage transitions wrap ErrUnsupportedFeature.
func (Service) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return tableOwner.Reverse(ctx, request, func(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
		change, ok := record.Value.(*chdiff.Table)
		if !ok || change == nil {
			return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires a ClickHouse table change", schemaext.ErrInvalidValue)
		}
		// A change only a table created again can make reverses to one: the
		// planner of the reverse direction creates the table again too, or
		// refuses it in the words of the request it was not given.
		var recreate *chsql.RecreateRequired
		if err := chsql.ValidateStorageChange(change.Before, change.After); err != nil && !errors.As(err, &recreate) {
			return schemaext.Reversal{}, err
		}
		declared, err := change.After.Observed()
		if err != nil {
			return schemaext.Reversal{}, err
		}
		after := chsql.Predicted(change.Before, declared)
		// The table the reverse direction restores, declared as an inspection
		// declares it: a down migration that creates the table again writes
		// the engine a Replicated database takes on every supported line.
		restored := change.Before.Desired()
		restored.Engine.Value = chsql.DeclaredEngine(change.Before)
		return schemaext.Reversal{
			Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: &chdiff.Table{Before: after, After: restored}},
			ForwardState: []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: chschema.TableKind, Value: after.Clone()}},
			Strategy:     strategy(recreate),
			Limitations:  limitations(change.Before, after, recreate),
		}, nil
	})
}

// strategy says how the reverse restores the storage clauses.
func strategy(recreate *chsql.RecreateRequired) string {
	if recreate != nil {
		return "restore the captured storage clauses by creating the table again and copying its rows"
	}
	return "restore the captured storage clauses in place"
}

// limitations says what restoring each changed clause cannot recover. A
// sorting key that gained expressions has nothing to recover: parts sorted by
// the longer key are sorted by the shorter one too. Restoring the sorting key
// does not decide whether the reverse is possible in place; the reverse plan
// checks it against the columns it adds and removes, like any other.
func limitations(before, after *chschema.ObservedTable, recreate *chsql.RecreateRequired) []string {
	var result []string
	if recreate != nil {
		result = append(result, "Restoring the definition creates the table again, which is not atomic: rows written to the table while it runs are lost.")
	}
	for _, clause := range chsql.Changed(before, after) {
		switch clause {
		case chsql.OrderBy:
			if key, _ := chsql.SortingKey(before.OrderBy, after.OrderBy, after.PrimaryKey); key.Dropped > 0 && chsql.MergesByKey(after.Engine) {
				result = append(result, "Restoring the sorting key cannot separate rows the engine merged while the key lacked the dropped expressions.")
			}
		case chsql.TTL:
			result = append(result, "Restoring TTL rules cannot recover rows or values already expired or aggregated, or undo data movement caused by TTL processing.")
		case chsql.Settings:
			result = append(result, "Restoring table settings cannot undo merges, moves, or expirations done under the planned settings.")
		}
	}
	return result
}
