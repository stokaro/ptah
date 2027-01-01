// Package changenode builds the statements for the changes that every planner
// writes alike: a comment, an index the optimizer sees or does not, the options
// of a sequence. The renderer of each target decides how the statement reads
// there, and refuses or reports what the target does not have.
package changenode

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
)

// AppendColumnComment appends the change of the comment of a column of table,
// where change has one, as a statement of its own.
//
// A statement that restates the column does not carry the comment everywhere:
// ClickHouse keeps the comment a column holds under MODIFY COLUMN, and
// PostgreSQL has no comment clause in a column definition. A planner whose
// target restates it with the column does not ask for this one.
func AppendColumnComment(nodes []ast.Node, table string, change difftypes.ColumnDiff) []ast.Node {
	if change.CommentChange == nil {
		return nodes
	}
	return append(nodes, &ast.AlterTableNode{
		Name: table,
		Operations: []ast.AlterOperation{&ast.SetCommentOperation{
			Column:     change.ColumnName,
			Comment:    change.CommentChange.Desired,
			HasCurrent: change.CommentChange.Current != "",
		}},
	})
}

// AppendTableComment appends the change of the comment of a table, where change
// has one.
func AppendTableComment(nodes []ast.Node, change difftypes.TableDiff) []ast.Node {
	if change.CommentChange == nil {
		return nodes
	}
	return append(nodes, &ast.AlterTableNode{
		Name: change.TableName,
		Operations: []ast.AlterOperation{&ast.SetCommentOperation{
			Comment:    change.CommentChange.Desired,
			HasCurrent: change.CommentChange.Current != "",
		}},
	})
}

// AppendIndexVisibility appends the statements that show an index to the
// optimizer or hide it, in place. An engine without invisible indexes refuses
// them in its renderer, by
// [ptah.run/core/platform/capability.InvisibleIndexes], so a declaration that
// hides an index there is not planned as nothing.
func AppendIndexVisibility(nodes []ast.Node, changes []difftypes.IndexVisibilityChange) []ast.Node {
	for _, change := range changes {
		nodes = append(nodes, &ast.AlterTableNode{
			Name: change.TableName,
			Operations: []ast.AlterOperation{&ast.AlterIndexVisibilityOperation{
				IndexName: change.Name, Invisible: change.Invisible,
			}},
		})
	}
	return nodes
}

// AlterSequence is the change of the sequence desired, whose options changes
// names as a comparison writes them. It carries only the options that changed.
func AlterSequence(desired schemamodel.Sequence, changes map[string]string) *ast.AlterSequenceNode {
	node := ast.NewAlterSequence(desired.Name)
	if desired.Schema != "" {
		node.SetSchema(desired.Schema)
	}
	changed := func(option string) bool {
		_, found := changes[option]
		return found
	}
	if changed("as") && desired.AsType != "" {
		node.SetAs(desired.AsType)
	}
	if changed("start") && desired.Start != nil {
		// Turned around, a sequence has reached every start behind its counter in
		// the direction it counted, so its restart asks nothing of the counter.
		node.SetStart(*desired.Start).SetKeepReachedStart(!ReversesSequence(changes["increment"]))
	}
	if changed("increment") && desired.Increment != nil {
		node.SetIncrement(*desired.Increment)
	}
	if changed("minvalue") && desired.MinValue != nil {
		node.SetMinValue(*desired.MinValue)
	}
	if changed("maxvalue") && desired.MaxValue != nil {
		node.SetMaxValue(*desired.MaxValue)
	}
	if changed("cache") && desired.Cache != nil {
		node.SetCache(*desired.Cache)
		node.SetCachePerSession(desired.CachePerSession)
	}
	if changed("cycle") {
		node.SetCycle(desired.Cycle)
	}
	if changed("owned_by") {
		node.SetOwnedBy(cmp.Or(desired.OwnedBy, "NONE"))
	}
	return node
}

// ReversesSequence reports whether change, the change of an increment as the
// comparison writes it, turns the direction of the sequence around.
func ReversesSequence(change string) bool {
	held, declared, changed := difftypes.CutChange(change)
	return changed && strings.HasPrefix(held, "-") != strings.HasPrefix(declared, "-")
}

// SequenceSummary names the options a change of a sequence moves, sorted, for
// the comment above its statement.
func SequenceSummary(change difftypes.SequenceDiff) string {
	return strings.Join(slices.Sorted(maps.Keys(change.Changes)), ", ")
}

// GrantColumns is the column list of the statement a grant plans: its column,
// or none for a privilege on the whole object.
func GrantColumns(grant difftypes.GrantRef) []string {
	if grant.Column == "" {
		return nil
	}
	return []string{grant.Column}
}
