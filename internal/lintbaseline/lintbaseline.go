// Package lintbaseline turns what a schema read found into the starting state
// the migration linter reads. A dev database replay and the apply gate of
// `ptah migrations up`, which reads the target before it refuses a plan, both
// describe a version's starting state through it, so the two give the linter
// the same facts about a constraint. It also says which kinds of object a read
// lists in full, which is what lets the linter show one absent.
package lintbaseline

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/lintext"
)

// Constraints lists every named constraint of schema as the state version
// starts from: its kind, the columns of a key, the condition of a CHECK, and
// whether the server holds it without having checked every row. A constraint
// without a name cannot be the subject of a DROP CONSTRAINT and is left out.
func Constraints(schema *catalog.Database, version int64) []lintext.BaselineConstraint {
	var constraints []lintext.BaselineConstraint
	for _, constraint := range schema.Constraints {
		if strings.TrimSpace(constraint.Name) == "" {
			continue
		}
		kind := constraintKind(constraint.Type)
		held := lintext.BaselineConstraint{
			Version: version,
			Schema:  constraint.Schema,
			Table:   constraint.TableName,
			Name:    constraint.Name,
			Kind:    kind,
			// A disabled constraint checks no row either, and SQL Server
			// marks it untrusted as well.
			NotValid:         constraint.NotValid || constraint.Disabled,
			GeneratedName:    constraint.GeneratedName,
			Match:            constraint.Match,
			NullsNotDistinct: constraint.NullsDistinct != nil && !*constraint.NullsDistinct,
			WithoutOverlaps:  constraint.WithoutOverlaps,
			Period:           constraint.Period,
			Include:          slices.Clone(constraint.IncludeColumns),
			Deferrable:       constraint.Deferrable,
			NotEnforced:      constraint.NotEnforced,
		}
		switch {
		case kind == lintext.BaselineCheck && constraint.CheckClause != nil:
			held.Check = *constraint.CheckClause
		case kind != lintext.BaselineCheck:
			held.Columns = slices.Clone(constraint.ColumnNamesOrDefault())
		}
		if kind == lintext.BaselineForeignKey && constraint.ForeignTable != nil {
			held.ForeignSchema, held.ForeignTable = constraint.ForeignSchema, *constraint.ForeignTable
			held.ForeignColumns = slices.Clone(constraint.ForeignColumnsOrDefault())
			held.OnDelete, held.OnUpdate = deref(constraint.DeleteRule), deref(constraint.UpdateRule)
		}
		constraints = append(constraints, held)
	}
	return constraints
}

// deref is *s, or empty for nil.
func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// constraintKind maps a reader's constraint type to the baseline's kinds.
func constraintKind(readType string) lintext.BaselineConstraintKind {
	switch strings.ToUpper(strings.TrimSpace(readType)) {
	case "PRIMARY KEY":
		return lintext.BaselinePrimaryKey
	case "FOREIGN KEY":
		return lintext.BaselineForeignKey
	case "UNIQUE":
		return lintext.BaselineUnique
	case "CHECK":
		return lintext.BaselineCheck
	default:
		return lintext.BaselineOtherConstraint
	}
}
