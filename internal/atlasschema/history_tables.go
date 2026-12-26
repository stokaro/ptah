package atlasschema

import (
	"context"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/schemascope"
)

// applyHistory is the migration history tables a plan leaves out of its two
// states; see [atlasfilter.HistoryTables].
type applyHistory struct {
	rule atlasfilter.HistoryTables
	// current and desired are the exclude selectors that name the tables of
	// each side. A desired state that declares its objects has none.
	current, desired []string
}

// applyHistoryOf finds the history tables of a plan from current to placed,
// before any selection narrows either. A table the desired state declares
// stays on both sides. A database given as the desired state declares nothing:
// its history records what was applied there, and is not the target's.
func applyHistoryOf(info catalog.ServerInfo, opts ApplyOptions, current *catalog.Database, placed placedDesired) (applyHistory, error) {
	history := applyHistory{rule: atlasfilter.NewHistoryTables(opts.Runtime.Selections(), info, opts.HistoryTables)}
	declared := placed.database
	if placed.read != nil {
		declared = nil
		var err error
		if history.desired, err = history.rule.In(placed.read, nil); err != nil {
			return applyHistory{}, err
		}
	}
	var err error
	history.current, err = history.rule.In(current, declared)
	return history, err
}

// leaveOut returns both sides without the history tables.
func (h applyHistory) leaveOut(current *catalog.Database, desired *schemamodel.Database) (*catalog.Database, *schemamodel.Database, error) {
	current, err := h.rule.Observed(current, h.current)
	if err != nil {
		return nil, nil, err
	}
	desired, err = h.rule.Desired(desired, h.desired)
	return current, desired, err
}

// selectedStates are the two sides of a plan as the run's selection and the
// migration history leave them.
type selectedStates struct {
	current *catalog.Database
	desired *schemamodel.Database
	// historyLeftOut is [applyComputation.historyLeftOut].
	historyLeftOut []string
}

// selectWithoutHistory selects both sides of a plan by scope and leaves the
// history tables out of what stays.
func selectWithoutHistory(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	current *catalog.Database,
	placed placedDesired,
	scope atlasfilter.Scope,
	opts ApplyOptions,
) (selectedStates, error) {
	history, err := applyHistoryOf(conn.Info(), opts, current, placed)
	if err != nil {
		return selectedStates{}, err
	}
	target := schemascope.Target{Info: conn.Info(), Names: conn}
	selected, desired, err := selectApplyStates(ctx, target, current, placed.database, scope, opts)
	if err != nil {
		return selectedStates{}, err
	}
	selected, desired, err = history.leaveOut(selected, desired)
	return selectedStates{current: selected, desired: desired, historyLeftOut: history.current}, err
}

// withoutDiffHistory returns the scoped sides of a diff without the migration
// history tables of a side read from a database that the other side does not
// declare. Two databases declare nothing, so neither history is compared.
func withoutDiffHistory(
	fromState, toState atlassource.State,
	fromSide, toSide scopedDiffState,
	dialect string,
	opts DiffOptions,
) (from, to scopedDiffState, err error) {
	if from, err = withoutSideHistory(fromState, toState, fromSide, dialect, opts); err != nil {
		return scopedDiffState{}, scopedDiffState{}, err
	}
	if to, err = withoutSideHistory(toState, fromState, toSide, dialect, opts); err != nil {
		return scopedDiffState{}, scopedDiffState{}, err
	}
	return from, to, nil
}

func withoutSideHistory(state, other atlassource.State, side scopedDiffState, dialect string, opts DiffOptions) (scopedDiffState, error) {
	if state.Kind != atlassource.KindDatabase {
		return side, nil
	}
	declared := other.Schema
	if other.Kind == atlassource.KindDatabase {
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
