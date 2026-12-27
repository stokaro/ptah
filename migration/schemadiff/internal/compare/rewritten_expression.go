package compare

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/storedexpr"
)

// generatedExpressionUndecided reports a generated column on both sides whose
// expressions the comparison cannot tell apart from two spellings of one: the
// target stores a rewrite of a generated expression, nobody asked a server
// how it spells the declared one, and the two texts differ in more than a
// rewrite is known to change. [generatedColumnDiff] leaves such an expression
// out, and a report has to say so.
func generatedExpressionUndecided(genCol schemamodel.Field, dbCol catalog.Column, dialect string, resolution *config.GeneratedExpression) bool {
	return generatedExpressionIsRewritten(dialect) &&
		(resolution == nil || !resolution.Resolved) &&
		strings.TrimSpace(genCol.GeneratedExpression) != "" &&
		dbCol.GeneratedExpression != nil && strings.TrimSpace(*dbCol.GeneratedExpression) != "" &&
		storedexpr.Compare(genCol.GeneratedExpression, *dbCol.GeneratedExpression, dialect) != storedexpr.Same
}

// recordUndecidedExpression names a generated column of table whose expression
// the comparison left out ([generatedExpressionUndecided]), where the context
// collects them.
func (c TableContext) recordUndecidedExpression(table schemamodel.Table, genCol schemamodel.Field, dbCol catalog.Column, dialect string) {
	if c.undecidedExpressions == nil ||
		!generatedExpressionUndecided(genCol, dbCol, dialect, resolvedExpression(c.Generated, dialect, table.Schema, table.Name, genCol.Name)) {
		return
	}
	*c.undecidedExpressions = append(*c.undecidedExpressions, "generated column "+table.QualifiedName()+"."+genCol.Name)
}

// indexExpressionUndecided reports an index on both sides with a key whose two
// expressions may be one, on a target that stores a rewrite of an expression.
// The rules of such a target take the index as unchanged, and a report has to
// say that a key was not compared.
func indexExpressionUndecided(desired schemamodel.Index, database catalog.Index, dialect string) bool {
	declared, held := effectiveGeneratedIndexParts(desired), effectiveDatabaseIndexParts(database)
	if !generatedExpressionIsRewritten(dialect) || len(declared) != len(held) {
		return false
	}
	for position, part := range declared {
		if strings.TrimSpace(part.Expr) != "" && strings.TrimSpace(held[position].Expr) != "" &&
			storedexpr.Compare(part.Expr, held[position].Expr, dialect) == storedexpr.Undecided {
			return true
		}
	}
	return false
}
