// Package rebuildrating refines a generated plan's DROP TABLE verdict from
// the columns the planner read on the target.
package rebuildrating

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintscan"
	"ptah.run/migration/safety"
)

// Refine updates the DROP statement of a complete copy in a generated plan.
// Without the original columns, or if a unit contains more than one statement,
// keep its full verdict. Edits and arbitrary SQL have no such starting state.
func Refine(dialect string, current *catalog.Database, assessments []safety.StatementAssessment) {
	described, ok := platform.Lookup(dialect)
	if !ok || !described.Lint.TrackPendingRebuildColumns || current == nil {
		return
	}
	mode := lintscan.ForDialect(dialect)
	var statements []lintext.Statement
	var positions []int
	for i, a := range assessments {
		split := lintscan.Split(a.Statement, mode)
		if len(split) > 1 || a.NativeKind != "" {
			return
		}
		if len(split) == 1 {
			statements = append(statements, split[0])
			positions = append(positions, i)
		}
	}
	changes := lintkit.RebuildChanges(dialect, lintkit.Session{}, statements, func(_ int, name string) ([]string, bool) {
		var columns []string
		for i := range current.Tables {
			table := &current.Tables[i]
			key := lintkit.NormalizeIdent(table.Name)
			if name != key && name != lintkit.NormalizeIdent(table.Schema)+"."+key {
				continue
			}
			if len(columns) > 0 || len(table.Columns) == 0 {
				return nil, false
			}
			for j := range table.Columns {
				columns = append(columns, table.Columns[j].Name)
			}
		}
		return columns, len(columns) > 0
	})
	for drop, change := range changes {
		a := &assessments[positions[drop]]
		if a.Severity != safety.Destructive || change.UnknownColumns {
			continue
		}
		if len(change.LostColumns) > 0 {
			a.Reason = "table rebuild omits existing columns: " + strings.Join(change.LostColumns, ", ")
			continue
		}
		a.Severity = safety.Warning
		a.Reason = "table rebuild copies every row and column before replacing the table"
	}
}
