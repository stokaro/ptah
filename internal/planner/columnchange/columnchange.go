// Package columnchange reads which properties of a column a comparison changed,
// in the terms an [ast.ModifyColumnOperation] states them.
//
// Every dialect planner states them on the operations it builds, and they
// have to agree. The PostgreSQL renderer writes a clause only for a stated
// property, and migration/safety judges any dialect's restated column by
// them: a MySQL MODIFY or a SQL Server ALTER COLUMN repeats NOT NULL whatever
// changed, and only the stated properties say whether NOT NULL is new. One
// reading of the diff keys serves both, so a key the comparator adds is read
// the same way everywhere.
package columnchange

import (
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
)

// Properties names the properties colDiff changes that an ALTER COLUMN clause
// carries: the type, nullability, the default, the identity and the collation.
// Changes no such clause carries, such as a UNIQUE or PRIMARY KEY flag, are not
// among them.
//
// The keys are the comparator's: a default is recorded under "default" or
// "default_expr", depending on how the live side spelled it.
func Properties(colDiff difftypes.ColumnDiff) ast.ColumnProperties {
	_, typeChanged := colDiff.Changes["type"]
	_, nullabilityChanged := colDiff.Changes["nullable"]
	_, literalDefaultChanged := colDiff.Changes["default"]
	_, expressionDefaultChanged := colDiff.Changes["default_expr"]
	_, identityChanged := colDiff.Changes["identity"]
	_, collationChanged := colDiff.Changes["collation"]
	return ast.ColumnProperties{
		Type:        typeChanged,
		Nullability: nullabilityChanged,
		Default:     literalDefaultChanged || expressionDefaultChanged,
		Identity:    identityChanged,
		Collation:   collationChanged,
	}
}

// PreviousDefault returns the default the live column carried before the change
// colDiff records, and whether the comparison recorded a default change at all.
//
// The two answers are separate because an empty default is a fact too: a
// change recorded as ` -> 7` says the column had no default, while no default
// change says nothing about the default. A renderer that has to remove a
// default needs to know it existed, since ClickHouse refuses `REMOVE DEFAULT`
// on a column that has none, and Oracle has to spell the removal out because a
// MODIFY that omits it keeps the old one.
func PreviousDefault(colDiff difftypes.ColumnDiff) (string, bool) {
	changed := false
	for _, key := range []string{"default", "default_expr"} {
		change, present := colDiff.Changes[key]
		if !present {
			continue
		}
		changed = true
		if before, _, ok := difftypes.CutChange(change); ok {
			return strings.TrimSpace(before), true
		}
	}
	return "", changed
}

// PreviousType is the type the column holds, as the comparison read it, or what the
// `type` entry says in a diff assembled by hand.
func PreviousType(diff difftypes.ColumnDiff) string {
	if diff.PreviousType != "" {
		return diff.PreviousType
	}
	before, _, found := difftypes.CutChange(diff.Changes["type"])
	if !found {
		return ""
	}
	return strings.TrimSpace(before)
}

// SequenceType returns the types the sequence a serial column owns changes between,
// from the `sequence_type` entry, and two empty strings where the sequence keeps
// its type.
func SequenceType(colDiff difftypes.ColumnDiff) (before, after string) {
	before, after, found := difftypes.CutChange(colDiff.Changes["sequence_type"])
	if !found {
		return "", ""
	}
	return strings.TrimSpace(before), strings.TrimSpace(after)
}

// PreviousIdentity is the identity generation the column holds before the change
// colDiff records, from its `identity` entry, and empty where the column holds none or
// the identity does not change.
func PreviousIdentity(colDiff difftypes.ColumnDiff) string {
	before, _, found := difftypes.CutChange(colDiff.Changes["identity"])
	if !found {
		return ""
	}
	return strings.TrimSpace(before)
}

// WasTrue reads the value a boolean property had from its change, such as
// `true -> false` under "nullable" or "unique". It is false where nothing
// changed.
func WasTrue(change string) bool {
	before, _, changed := difftypes.CutChange(change)
	return changed && strings.TrimSpace(before) == "true"
}
