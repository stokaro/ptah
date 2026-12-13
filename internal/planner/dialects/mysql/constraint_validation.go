package mysql

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/descriptortable"
)

// validateConstraints enables each CHECK and foreign key the database holds
// disabled or unvalidated and the declaration holds validated, as one
// statement on its table, which Oracle writes ENABLE VALIDATE CONSTRAINT. The
// comparison reports one only on a target that takes the statement and only
// for a constraint it neither adds nor recreates, so nothing else in the plan
// touches it. A name the server chose is not the name another database gives
// the same constraint, so the renderer is handed what finds it there, as a
// drop is.
func validateConstraints(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, validation := range diff.ConstraintsValidated {
		result = append(result, &ast.AlterTableNode{
			Name: validation.TableName,
			Operations: []ast.AlterOperation{&ast.ValidateConstraintOperation{
				ConstraintName:  validation.Name,
				GeneratedName:   validation.GeneratedName,
				ForeignKey:      strings.EqualFold(validation.Type, "FOREIGN KEY"),
				Columns:         slices.Clone(validation.Columns),
				CheckExpression: validation.CheckExpression,
				Deferrable:      validation.Deferrable,
				Initially:       validation.Initially,
				ForeignTable:    validation.ForeignTable,
			}},
		})
	}
	return result
}

// disableConstraints disables each CHECK and foreign key the declaration
// disables and the plan leaves enabled otherwise, as one statement on its
// table, which SQL Server writes NOCHECK CONSTRAINT. The comparison reports
// one only for a declaration a target with
// [capability.DisabledConstraints] accepts. It runs after every constraint
// the plan adds, with a new table or alone, so the constraint exists.
//
// The plan's ADD of a constraint it disables here is marked
// [ast.AddConstraintOperation.Disabled], so it checks no row the table
// holds: a row the constraint refuses fails a checked ADD although the
// constraint ends disabled, and a rollback that restores a constraint the
// database held disabled meets exactly such rows.
//
// A CHECK or a foreign key the server named is added back unnamed, so the
// server names it again where the plan runs ([generatedDefinition]). The
// disable pairs with such an ADD of the same definition on its table and
// finds the constraint by that definition among the ones ADD leaves enabled
// and not trusted ([ast.DisableConstraintOperation.Added]). One that pairs
// with no such ADD disables a constraint the database holds, found by its
// definition too, since the name is the one another database gave it.
//
// A foreign key's definition keys the table it references by identity, so
// a disable that names dbo.u, as one of a key the database holds does, pairs
// with an ADD that references u. A paired disable then names the table as
// the ADD does, so its lookup resolves the name the way the ADD did.
func disableConstraints(result []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []ast.Node {
	disables := make(map[disabledMember]bool, len(diff.ConstraintsDisabled))
	unnamed := make(map[disabledMember]int)
	for _, disabled := range diff.ConstraintsDisabled {
		if definition, ok := generatedDefinition(disabled, semantics); ok {
			unnamed[disabledMember{disabled.TableName, definition}]++
			continue
		}
		disables[disabledMember{disabled.TableName, disabled.Name}] = true
	}
	added, spelled := markDisabledAdds(result, disables, unnamed, semantics)
	for _, disabled := range diff.ConstraintsDisabled {
		disable := &ast.DisableConstraintOperation{ConstraintName: disabled.Name}
		if definition, ok := generatedDefinition(disabled, semantics); ok {
			disable.GeneratedName = true
			disable.CheckExpression, disable.Columns, disable.ForeignTable = disabled.CheckExpression, slices.Clone(disabled.Columns), disabled.ForeignTable
			if key := (disabledMember{disabled.TableName, definition}); added[key] > 0 {
				added[key]--
				disable.Added = true
				if table, found := spelled[key]; found {
					disable.ForeignTable = table
				}
			}
		}
		result = append(result, &ast.AlterTableNode{
			Name:       disabled.TableName,
			Operations: []ast.AlterOperation{disable},
		})
	}
	return result
}

// disabledMember is a constraint of a table [disableConstraints] disables: by
// its name, or by its definition where the server named it.
type disabledMember struct{ table, name string }

// markDisabledAdds marks each ADD of result that adds a constraint the plan
// disables: one of a name disables holds, and as many unnamed ones of each
// definition as unnamed counts. It returns how many unnamed ADDs of each
// definition it marked, and the referenced table as such an ADD names it.
func markDisabledAdds(
	result []ast.Node, disables map[disabledMember]bool, unnamed map[disabledMember]int, semantics identifier.Semantics,
) (added map[disabledMember]int, spelled map[disabledMember]string) {
	added, spelled = make(map[disabledMember]int), make(map[disabledMember]string)
	for _, node := range result {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, operation := range alter.Operations {
			add, ok := operation.(*ast.AddConstraintOperation)
			if !ok || add.Constraint == nil {
				continue
			}
			definition := disabledMember{alter.Name, addedDefinition(add.Constraint, semantics)}
			switch {
			case add.Constraint.Name != "" && disables[disabledMember{alter.Name, add.Constraint.Name}]:
				add.Disabled = true
			case add.Constraint.Name == "" && definition.name != "" && !add.Disabled && added[definition] < unnamed[definition]:
				add.Disabled = true
				added[definition]++
				if add.Constraint.Reference != nil {
					spelled[definition] = add.Constraint.Reference.Table
				}
			}
		}
	}
	return added, spelled
}

// generatedDefinition is what finds the constraint disabled disables where
// the server named it: a CHECK's condition, or a foreign key's columns and
// the table it references. ok is false for a constraint a user named, and
// for one whose definition the diff does not carry.
func generatedDefinition(disabled difftypes.ConstraintValidation, semantics identifier.Semantics) (string, bool) {
	switch {
	case !disabled.GeneratedName:
		return "", false
	case strings.EqualFold(disabled.Type, "CHECK") && strings.TrimSpace(disabled.CheckExpression) != "":
		return "CHECK " + strings.TrimSpace(disabled.CheckExpression), true
	case strings.EqualFold(disabled.Type, "FOREIGN KEY") && len(disabled.Columns) > 0 && disabled.ForeignTable != "":
		return foreignKeyDefinition(disabled.Columns, disabled.ForeignTable, semantics), true
	default:
		return "", false
	}
}

// addedDefinition is the definition [generatedDefinition] gives the
// constraint an ADD creates, and empty for a kind no disable finds by its
// definition.
func addedDefinition(constraint *ast.ConstraintNode, semantics identifier.Semantics) string {
	switch {
	case constraint.Type == ast.CheckConstraint:
		return "CHECK " + strings.TrimSpace(constraint.Expression)
	case constraint.Type == ast.ForeignKeyConstraint && constraint.Reference != nil:
		return foreignKeyDefinition(constraint.Columns, constraint.Reference.Table, semantics)
	default:
		return ""
	}
}

// foreignKeyDefinition is a foreign key's definition as
// [generatedDefinition] keys it, with the referenced table's identity key.
func foreignKeyDefinition(columns []string, table string, semantics identifier.Semantics) string {
	return "FOREIGN KEY (" + strings.Join(columns, ",") + ") REFERENCES " + semantics.QualifiedTableIdentityKey(table)
}

// checksAddedFirst holds each descriptor's CheckAddedFirst.
var checksAddedFirst = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Grammar.Constraints.CheckAddedFirst
})

// addsCheckFirst reports whether the plan replaces the CHECK add is paired
// with by adding the new one first. modified reports whether the diff removes
// a constraint of add's identity.
func (p *Planner) addsCheckFirst(add difftypes.ConstraintAdditionInfo, modified bool) bool {
	return modified && add.Type == "CHECK" && add.Name != "" && add.CheckExpression != "" &&
		p.capabilities().Has(capability.CheckConstraintsEnforced) && checksAddedFirst.Get(p.targetDialect())
}

// leftoverOfReplacement answers the removal of the CHECK that holds the
// temporary name of add's replacement on add's table.
//
// A replacement that stops after its ADD leaves that CHECK beside the old one.
// The comparison removes it as a CHECK nobody declared, and the removals come
// after the additions, so the next plan adds the new CHECK under a name the
// table already holds and fails with ORA-02264 on every run. Its drop goes
// first instead. The old CHECK is still on the table then, so the table holds
// a CHECK at every step. The removal names no condition, and the plan drops
// the CHECK whatever its condition, so the name alone recognizes it: it is the
// table and the declared name hashed, which nobody writes by hand.
//
// [Planner.replacementLeftovers] lists these CHECKs once for the plan.
func leftoverOfReplacement(
	add difftypes.ConstraintAdditionInfo,
	removals map[constraintHostKey]difftypes.ConstraintRemovalInfo,
	semantics identifier.Semantics,
) (difftypes.ConstraintRemovalInfo, bool) {
	identity := add.Identity
	identity.Name = semantics.IndexIdentityKey(replacementName(add.TableName, add.Name))
	info, left := removals[identity]
	return info, left && strings.EqualFold(info.Type, "CHECK")
}

// replacementLeftovers answers, in the order of the additions, the CHECKs that
// stopped replacements left under a temporary name; see
// [leftoverOfReplacement].
//
// It is the one answer for the plan. The constraint step drops each of these
// before its additions, and the removal step counts them as dropped. With the
// add pass deciding the drop beside its own replacement, an addition that pass
// does not replace, such as a CHECK under the name of a foreign key the plan
// drops ahead of a column change, drops nothing, the removal step skips the
// CHECK, and the table keeps it.
func (p *Planner) replacementLeftovers(diff *difftypes.SchemaDiff, semantics identifier.Semantics) []difftypes.ConstraintRemovalInfo {
	removals := make(map[constraintHostKey]difftypes.ConstraintRemovalInfo, len(diff.ConstraintsRemoved))
	for _, info := range diff.ConstraintsRemoved {
		removals[info.Identity] = info
	}
	var leftovers []difftypes.ConstraintRemovalInfo
	for _, add := range diff.ConstraintsAdded {
		_, modified := removals[add.Identity]
		if !p.addsCheckFirst(add, modified) {
			continue
		}
		if info, left := leftoverOfReplacement(add, removals, semantics); left {
			leftovers = append(leftovers, info)
		}
	}
	return leftovers
}

// replacedCheck answers the statements that replace the named CHECK the
// removal info describes with the one add describes, keeping a CHECK on the
// table at every step: the new CHECK added under a temporary name, the old one
// dropped, and the new one renamed to its declared name. Each statement
// commits apart on a target that sets CheckAddedFirst, so an ADD the rows
// refuse stops the plan with the old CHECK still in place.
func (p *Planner) replacedCheck(
	add difftypes.ConstraintAdditionInfo,
	constraint *ast.ConstraintNode,
	drop ast.Node,
) []ast.Node {
	declared := constraint.Name
	temporary := replacementName(add.TableName, declared)
	constraint.Name = temporary
	return []ast.Node{
		&ast.AlterTableNode{Name: add.TableName, Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: constraint}}},
		drop,
		&ast.AlterTableNode{Name: add.TableName, Operations: []ast.AlterOperation{
			&ast.RenameConstraintOperation{From: temporary, To: declared},
		}},
	}
}

// replacementName answers the temporary name a replaced CHECK is added under:
// ptah_ and the first 16 hex digits of the SHA-256 of the table and the
// declared name. The same inputs give the same name, so two plans of one
// change render the same text, and no name an author writes by hand is
// likely to take it.
func replacementName(table, name string) string {
	sum := sha256.Sum256([]byte(table + "\x00" + name))
	return "ptah_" + hex.EncodeToString(sum[:8])
}
