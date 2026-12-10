package mysql

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// columnChangeChecks holds the CHECK constraints that a column type or
// collation change on SQL Server takes out of the way, around every column
// change of the plan.
//
//   - drops are emitted before the column changes, for every CHECK the
//     database holds that reads a column whose type or collation changes.
//   - readds are emitted after the column changes, for the CHECKs the diff
//     neither removes nor replaces: the constraint machinery adds a
//     replacement, and a removed CHECK has nothing to come back.
//   - dropped is the set of CHECKs dropped here, so the constraint machinery
//     does not drop them a second time.
type columnChangeChecks struct {
	drops   []ast.Node
	readds  []ast.Node
	dropped map[constraintHostKey]struct{}
}

// planColumnChangeChecks plans the CHECK constraints a column type or
// collation change on SQL Server has to drop and add back. A change another
// dependent blocks is refused before planning starts, by
// [Planner.refuseColumnChangeDependents].
//
// ALTER COLUMN that changes the type or the collation of a column fails with
// Msg 5074 and Msg 4922 while a CHECK reads the column, enabled or disabled
// alike. Measured on SQL Server 2025: int to bigint or smallint, varchar to
// nvarchar, varchar(10) to varchar(max) and a change of collation fail. A
// longer or shorter length, precision or scale of the same type is accepted,
// but telling the two apart needs the type in the server's spelling on both
// sides, so every type change takes the drop, as [sqlServerColumnChange] does
// for a default. It costs a scan of the table where the CHECK comes back
// enforced.
//
// Each CHECK comes back in the state the database holds it in, before the
// plan validates or disables it. A disabled one is added with WITH NOCHECK
// ADD and disabled again: checked, its ADD fails with error 547 on a row it
// refuses. The CHECKs are read from the table the plan changes: the read on a
// forward plan, and the state the forward plan leaves on a rollback, so a
// rollback puts back what the forward plan left and its own disables and
// validations restore the rest.
func (p *Planner) planColumnChangeChecks(diff *difftypes.SchemaDiff) columnChangeChecks {
	plan := columnChangeChecks{dropped: make(map[constraintHostKey]struct{})}
	if diff == nil || p.targetDialect() != platform.SQLServer {
		return plan
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	removed := make(map[constraintHostKey]bool, len(diff.ConstraintsRemoved))
	for _, info := range diff.ConstraintsRemoved {
		removed[info.Identity] = true
	}
	disables := p.capabilities().Has(capability.DisabledConstraints)
	for _, table := range diff.TablesModified {
		changed, _ := changedColumnsOf(table, semantics)
		if len(changed) == 0 {
			continue
		}
		for _, held := range table.Current.Constraints {
			if !strings.EqualFold(held.Type, "CHECK") || held.CheckClause == nil ||
				!readsAnyColumn(*held.CheckClause, changed, semantics) {
				continue
			}
			identity := constraintscope.Identity(semantics, table.TableName, held.Name)
			plan.drops = append(plan.drops, p.dropConstraintNode(difftypes.ConstraintRemovalInfo{
				Name:            held.Name,
				TableName:       table.TableName,
				Type:            "CHECK",
				GeneratedName:   held.GeneratedName,
				CheckExpression: *held.CheckClause,
			}))
			plan.dropped[identity] = struct{}{}
			if !removed[identity] {
				plan.readds = append(plan.readds, heldCheckAddition(table.TableName, held, disables)...)
			}
		}
	}
	return plan
}

// refuseColumnChangeDependents refuses, on SQL Server, a type or collation
// change of a column that an index, a key or a computed column depends on;
// see [refuseTableColumnChangeDependents].
func (p *Planner) refuseColumnChangeDependents(diff *difftypes.SchemaDiff) error {
	if diff == nil || p.targetDialect() != platform.SQLServer {
		return nil
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, table := range diff.TablesModified {
		_, blocking := changedColumnsOf(table, semantics)
		if err := refuseTableColumnChangeDependents(table, blocking, semantics); err != nil {
			return err
		}
	}
	return nil
}

// heldCheckAddition adds back on table the CHECK held, in the state the
// database holds it in. One the server named goes back without a name, so the
// server names it again, unless it is disabled: the statement that disables
// it names it, so it goes back under the name it held.
func heldCheckAddition(table string, held catalog.Constraint, disables bool) []ast.Node {
	disabled := disables && held.Disabled
	name := held.Name
	if held.GeneratedName && !disabled {
		name = ""
	}
	nodes := []ast.Node{&ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{&ast.AddConstraintOperation{
		Constraint: &ast.ConstraintNode{Type: ast.CheckConstraint, Name: name, Expression: *held.CheckClause},
		Disabled:   disabled,
	}}}}
	if disabled {
		nodes = append(nodes, &ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{
			&ast.DisableConstraintOperation{ConstraintName: name},
		}})
	}
	return nodes
}

// changedColumnsOf answers the columns of table whose type or collation
// changes, as identity keys, and among them the ones whose change SQL Server
// refuses under any dependent: a change of the base type, a move to or from
// max, or a change of collation. Measured on SQL Server 2025, an index over a
// varchar column takes a longer length, and the server refuses int to bigint
// under it.
func changedColumnsOf(table difftypes.TableDiff, semantics identifier.Semantics) (changed, blocking map[string]bool) {
	changed = make(map[string]bool)
	blocking = make(map[string]bool)
	for _, column := range table.ColumnsModified {
		typeChange := strings.TrimSpace(column.Changes["type"])
		collationChange := strings.TrimSpace(column.Changes["collation"])
		if typeChange == "" && collationChange == "" {
			continue
		}
		key := semantics.ColumnIdentityKey(column.ColumnName)
		changed[key] = true
		if collationChange != "" || typeChangeBlocks(typeChange) {
			blocking[key] = true
		}
	}
	return changed, blocking
}

// typeChangeBlocks reports whether the type change written as `held ->
// declared` changes the base type, or moves the column to or from max. A
// change it cannot read blocks.
func typeChangeBlocks(change string) bool {
	if change == "" {
		return false
	}
	held, declared, found := strings.Cut(change, " -> ")
	if !found {
		return true
	}
	heldBase, heldArgs := splitType(held)
	declaredBase, declaredArgs := splitType(declared)
	return heldBase != declaredBase || (heldArgs == "max") != (declaredArgs == "max")
}

// splitType answers the base name of a type and its arguments, both in lower
// case: `VARCHAR(MAX)` is `varchar` and `max`.
func splitType(spelled string) (base, args string) {
	spelled = strings.ToLower(strings.TrimSpace(spelled))
	base, args, _ = strings.Cut(spelled, "(")
	return strings.TrimSpace(base), strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(args), ")"))
}

// refuseTableColumnChangeDependents refuses a type or collation change of a
// column in blocking that an index, a key or a computed column of table
// depends on.
// SQL Server answers the ALTER COLUMN with Msg 5074 and Msg 4922 while one
// stands, measured on SQL Server 2025, and the plan does not take them out of
// the way, so the refusal comes before any statement runs rather than in the
// middle of the migration.
func refuseTableColumnChangeDependents(table difftypes.TableDiff, blocking map[string]bool, semantics identifier.Semantics) error {
	if len(blocking) == 0 {
		return nil
	}
	refuse := func(column, kind, name string) error {
		return fmt.Errorf(
			"%w: the type or collation of column %q of table %q cannot change while %s %q depends on it: "+
				"SQL Server refuses the ALTER COLUMN with error 5074; drop the %s in a change of its own first",
			ptaherr.ErrUnsupportedFeature, column, table.TableName, kind, name, kind,
		)
	}
	keyNames := make(map[string]bool)
	for _, held := range table.Current.Constraints {
		kind := strings.ToUpper(held.Type)
		if kind != "PRIMARY KEY" && kind != "UNIQUE" {
			continue
		}
		keyNames[strings.ToLower(held.Name)] = true
		for _, column := range held.ColumnNamesOrDefault() {
			if blocking[semantics.ColumnIdentityKey(column)] {
				return refuse(column, strings.ToLower(kind)+" constraint", held.Name)
			}
		}
	}
	for _, index := range table.Current.Indexes {
		if index.IsPrimary || keyNames[strings.ToLower(index.Name)] {
			continue
		}
		for _, column := range slices.Concat(index.Columns, index.IncludeColumns) {
			if blocking[semantics.ColumnIdentityKey(column)] {
				return refuse(column, "index", index.Name)
			}
		}
	}
	for _, computed := range table.Current.Table.Columns {
		if computed.GeneratedExpression == nil {
			continue
		}
		for column := range blocking {
			if readsAnyColumn(*computed.GeneratedExpression, map[string]bool{column: true}, semantics) {
				return refuse(columnSpelling(table, column, semantics), "computed column", computed.Name)
			}
		}
	}
	return nil
}

// columnSpelling answers the name of the column of table whose identity key
// is key, as the diff spells it.
func columnSpelling(table difftypes.TableDiff, key string, semantics identifier.Semantics) string {
	for _, column := range table.ColumnsModified {
		if semantics.ColumnIdentityKey(column.ColumnName) == key {
			return column.ColumnName
		}
	}
	return key
}

// readsAnyColumn reports whether the SQL Server expression names one of the
// columns, given as identity keys. It reads every identifier the expression
// holds, bracketed, quoted or bare, so a function name that is also a column
// name counts: the cost of a wrong match is a CHECK dropped and added back.
func readsAnyColumn(expression string, columns map[string]bool, semantics identifier.Semantics) bool {
	lex := lexer.NewLexerWithOptions(expression, dialectlexer.Options(platform.SQLServer))
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return false
		case lexer.TokenIdentifier:
			if columns[semantics.ColumnIdentityKey(unquoteSQLServerIdentifier(token.Value))] {
				return true
			}
		}
	}
}

// unquoteSQLServerIdentifier removes the brackets or double quotes around an
// identifier, undoing the doubled closing character inside.
func unquoteSQLServerIdentifier(spelled string) string {
	switch {
	case len(spelled) >= 2 && spelled[0] == '[' && spelled[len(spelled)-1] == ']':
		return strings.ReplaceAll(spelled[1:len(spelled)-1], "]]", "]")
	case len(spelled) >= 2 && spelled[0] == '"' && spelled[len(spelled)-1] == '"':
		return strings.ReplaceAll(spelled[1:len(spelled)-1], `""`, `"`)
	default:
		return spelled
	}
}
