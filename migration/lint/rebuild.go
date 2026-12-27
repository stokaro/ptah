package lint

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
)

// The rebuild shape is lintkit's (see [lintkit.Rebuilds]). This file keeps
// what only the host knows: the surface it reports on, and where the old
// table's columns come from.

// fileRebuilds finds the table rebuilds of an up migration. SQLite's Atlas
// profile recognizes a replacement only in the shape [atlasRebuildChanges]
// reads: a copy that leaves a column out, or fills it from anything but the
// old column of its name, is reported as a column loss by columnDroppedRule.
//
// Where the run's split judged the rebuild facts, the owner's effects are the
// answer. Whether a copy keeps every column depends on what the old table
// holds, and an owner may know that where the host does not: YDB's reads it
// from the directory's own history, since YDB has no dev database. Elsewhere
// the host matches the shape itself, against the columns the dev database
// reported.
func fileRebuilds(file *File) lintkit.RebuildSteps {
	steps := lintkit.RebuildSteps{Drops: make(map[int]bool), Renames: make(map[int]bool)}
	if !file.IsUp {
		return steps
	}
	if file.compatibility == CompatibilityProfileAtlas {
		if !lintOf(file.dialect).AtlasRebuildColumnDiff {
			return steps
		}
		for index, change := range atlasRebuildChanges(file) {
			steps.Drops[index] = true
			for _, rename := range change.Renames {
				steps.Renames[rename] = true
			}
		}
		return steps
	}
	if file.rebuildChanges != nil {
		for drop, change := range file.rebuildChanges {
			if !change.UnknownColumns && len(change.LostColumns) == 0 {
				steps.Drops[drop] = true
				for _, rename := range change.Renames {
					steps.Renames[rename] = true
				}
			}
		}
		return steps
	}
	if !rebuildsJudged(file) {
		return lintkit.Rebuilds(file.dialect, file.sessionStart, file.contract, baselineColumns(file))
	}
	for i := range file.Statements {
		if file.Statements[i].hasEffect(lintext.FactRebuildDrop) {
			steps.Drops[i] = true
		}
		if file.Statements[i].hasEffect(lintext.FactRebuildRename) {
			steps.Renames[i] = true
		}
	}
	return steps
}

// atlasRebuildChanges are the table replacements SQLite's Atlas profile folds
// into one change of the replaced table, keyed by the DROP TABLE statement:
// those [lintkit.RebuildChanges] reads whose steps are also the shape
// [lintkit.AtlasReplacements] matches, a copy named `new_` and the table's
// name. The community binary folds no other copy: measured on v1.4.0, the
// same full copy under the name tmp_t reports `Dropping table "t"` (DS102)
// and exits 1, and one that leaves a column out reports the table drop too,
// not the column. Without this filter a copy under any name hid its drop, a
// destructive change the binary reports.
//
// The filter narrows and never widens: a `new_` copy that leaves rows behind,
// through a WHERE, a join or a LIMIT, is no rebuild to
// [lintkit.RebuildChanges], and its drop stays reported where the binary,
// which compares schemas and not rows, folds it.
func atlasRebuildChanges(file *File) map[int]lintkit.RebuildChange {
	changes := lintkit.RebuildChanges(file.dialect, file.sessionStart, file.contract, baselineColumns(file))
	folded := make(map[int]lintkit.RebuildChange, len(changes))
	for _, replacement := range lintkit.AtlasReplacements(file.dialect, file.sessionStart, file.contract, file.baseline) {
		if change, ok := changes[replacement.Drop]; ok && change.Create == replacement.Create {
			folded[replacement.Drop] = change
		}
	}
	return folded
}

// rebuildsJudged reports whether the run's split judged the rebuild facts. A
// split judges both or neither ([lintext.ValidateSplit]).
func rebuildsJudged(file *File) bool {
	return slices.Contains(file.judged, lintext.FactRebuildDrop)
}

// baselineColumns says what a replaced table holds before the file runs, from
// the schema state the run read from the dev database.
func baselineColumns(file *File) lintkit.Columns {
	return func(_ int, table string) ([]string, bool) {
		columns := file.baseline.TableColumns(table)
		if len(columns) == 0 {
			return nil, false
		}
		names := make([]string, 0, len(columns))
		for _, column := range columns {
			names = append(names, column.Name)
		}
		return names, true
	}
}

// rebuildBaselineSubjects are the rebuild drops whose copy the dev database
// would check against the old table's columns. A rebuild the run's split
// judged needs no dev database.
//
// Every drop that ends a rebuild's steps is one, whatever its copy writes: a
// copy that fills a column with a constant loses nothing when the old table
// has no such column, and only the starting state shows that. Asking only
// about the drops [lintkit.Rebuilds] keeps without the state would leave that
// copy reported as a drop on a run that had a dev database.
func rebuildBaselineSubjects(file *File) []int {
	if !file.IsUp || rebuildsJudged(file) {
		return nil
	}
	if file.compatibility == CompatibilityProfileAtlas && !lintOf(file.dialect).AtlasRebuildColumnDiff {
		return nil
	}
	return lintkit.RebuildCandidates(file.dialect, file.sessionStart, file.contract)
}

// readPendingRebuilds follows the selected SQLite migrations in application
// order. The target is read only when a file needs to prove its copy.
func readPendingRebuilds(ctx context.Context, files []File, opts Options) error {
	if !lintOf(opts.Dialect).TrackPendingRebuildColumns || opts.ReadRebuildColumnsAtStart == nil {
		return nil
	}
	ordered := inRunOrder(files)
	if !slices.ContainsFunc(ordered, func(file *File) bool {
		return file.Selected && file.IsUp && len(lintkit.RebuildCandidates(file.dialect, file.sessionStart, file.analyzed().contract)) != 0
	}) {
		return nil
	}
	columns, err := opts.ReadRebuildColumnsAtStart(ctx)
	if err != nil {
		return fmt.Errorf("read the target's columns before checking pending table rebuilds: %w", err)
	}
	state := lintkit.NewPendingRebuildState(opts.Dialect, columns)
	for _, file := range ordered {
		if file.Selected && file.IsUp {
			analyzed := file.analyzed()
			analyzed.rebuildChanges = state.Read(analyzed.contract)
		}
	}
	return nil
}
