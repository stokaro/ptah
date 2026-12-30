package schemacompare

import (
	"ptah.run/internal/schemastate"
)

// withoutDiffHistory returns the scoped sides of a diff without the migration
// history tables of a side read from a database that the other side does not
// declare. Two databases declare nothing, so neither history is compared.
func withoutDiffHistory(
	fromState, toState schemastate.State,
	fromSide, toSide scopedDiffState,
	dialect string,
	opts Options,
) (from, to scopedDiffState, err error) {
	if from, err = withoutSideHistory(fromState, toState, fromSide, dialect, opts); err != nil {
		return scopedDiffState{}, scopedDiffState{}, err
	}
	if to, err = withoutSideHistory(toState, fromState, toSide, dialect, opts); err != nil {
		return scopedDiffState{}, scopedDiffState{}, err
	}
	return from, to, nil
}

func withoutSideHistory(state, other schemastate.State, side scopedDiffState, dialect string, opts Options) (scopedDiffState, error) {
	if state.Kind != schemastate.KindDatabase {
		return side, nil
	}
	declared := other.Schema
	if other.Kind == schemastate.KindDatabase {
		declared = nil
	}
	rule := state.HistoryTables(opts.Runtime.Selections(), dialect, opts.HistoryTables)
	selectors, err := rule.In(state.DB, declared)
	if err != nil {
		return scopedDiffState{}, err
	}
	if side.database, err = rule.Observed(side.database, selectors); err != nil {
		return scopedDiffState{}, err
	}
	side.schema, err = rule.Desired(side.schema, selectors)
	return side, err
}
