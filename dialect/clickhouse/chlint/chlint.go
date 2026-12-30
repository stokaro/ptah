// Package chlint checks ClickHouse migrations for work on existing parts.
package chlint

import (
	"context"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/internal/lintkit"
)

// Rules returns the ClickHouse owner's migration rules in code order.
func Rules() []lintext.Rule { return rules().Published() }

// Service checks ClickHouse migrations. Its zero value is safe for concurrent use.
type Service struct{}

// CheckMigrations checks enabled rules in file order. It returns an error
// for cancellation or an invalid request, with no partial result.
func (Service) CheckMigrations(ctx context.Context, request lintext.CheckRequest) (lintext.CheckResult, error) {
	return rules().CheckMigrations(ctx, request)
}

func rules() lintkit.Rules {
	return lintkit.Rules{
		{Rule: lintext.Rule{Name: "rewrite/mutate-column", Title: "column mutation over existing parts", Severity: lintext.Warning, Targets: []string{platform.ClickHouse}},
			Statement: func(_ *lintkit.File, stmt *lintext.Statement) (bool, string) {
				if !lintkit.IsAlterTable(stmt.Words) || !lintkit.AnyAlterClause(stmt.Words, changesType) {
					return false, ""
				}
				return true, "changing a column type or nullability runs a mutation that rewrites the column in every existing part"
			}},
		{Rule: lintext.Rule{Name: "rewrite/exchange-tables", Title: "table rebuild with concurrent writes", Severity: lintext.Warning, Targets: []string{platform.ClickHouse}},
			Statement: func(_ *lintkit.File, stmt *lintext.Statement) (bool, string) {
				_, _, ok := lintkit.ExchangedTables(stmt.Words, stmt.SourceWords)
				if !ok {
					return false, ""
				}
				return true, "a rebuild ending in EXCHANGE TABLES copies every row. Writes to the old table after the copy starts are lost when that table is dropped. Stop writers before copying"
			}},
		{Rule: lintext.Rule{Name: "rewrite/materialize-parts", Title: "materialization over existing parts", Severity: lintext.Warning, Targets: []string{platform.ClickHouse}},
			Statement: func(_ *lintkit.File, stmt *lintext.Statement) (bool, string) {
				if !lintkit.IsAlterTable(stmt.Words) || !lintkit.AnyAlterClause(stmt.Words, materializes) {
					return false, ""
				}
				return true, "materializing an index or projection builds it over every existing part in the selected partitions"
			}},
	}
}

func changesType(clause []string) bool {
	_, ok := lintkit.ColumnTypeModification(clause)
	return ok
}

func materializes(clause []string) bool {
	return lintkit.HasWordPrefix(clause, "MATERIALIZE", "INDEX") || lintkit.HasWordPrefix(clause, "MATERIALIZE", "PROJECTION")
}
