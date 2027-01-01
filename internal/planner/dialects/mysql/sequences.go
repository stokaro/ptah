package mysql

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/modelast"
	"ptah.run/internal/planner/changenode"
)

// planSequences emits DDL when the target supports sequences. MariaDB and
// SQL Server plan the change. On MySQL, reportUnsupportedObjects names the
// skipped sequence instead.
//
// Creations run before tables because a column DEFAULT may draw from the
// sequence, and on SQL Server that dependency is enforced: the engine refuses
// `DROP SEQUENCE` while a default still references it.
func (p *Planner) planSequences(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if !p.capabilities().Has(capability.Sequences) {
		return result
	}
	// No lookup on either branch: the change carries the sequence
	// (stokaro/ptah#2315), so a name the desired schema cannot resolve still
	// plans its statement.
	for _, sequence := range diff.SequencesAdded {
		sequence.Name = modelast.SequenceLeaf(sequence.Name, p.targetDialect())
		result = append(result, modelast.FromSequence(sequence))
	}
	for _, sequenceDiff := range diff.SequencesModified {
		sequence := sequenceDiff.Desired
		if sequence.Name == "" {
			continue
		}
		sequence.Name = modelast.SequenceLeaf(sequence.Name, p.targetDialect())
		node := changenode.AlterSequence(sequence, sequenceDiff.Changes)
		if p.describes() {
			node.SetComment(fmt.Sprintf("Modify sequence %s: %s",
				sequenceDiff.SequenceName, changenode.SequenceSummary(sequenceDiff)))
		}
		result = append(result, node)
	}
	return result
}

// validateSequenceChanges rejects type changes that ALTER SEQUENCE cannot
// express and reversals that would count back through issued values.
func (p *Planner) validateSequenceChanges(diff *difftypes.SchemaDiff) error {
	if diff == nil || p.targetDialect() != platform.SQLServer {
		return nil
	}
	for _, sequence := range diff.SequencesModified {
		_, restart := sequence.Changes["start"]
		if changenode.ReversesSequence(sequence.Changes["increment"]) && (!restart || sequence.Desired.Start == nil) {
			return &ptaherr.CapabilityError{
				Dialect: p.targetDialect(),
				Feature: "sequence direction change",
				Err:     ptaherr.ErrUnsupportedFeature,
				Message: fmt.Sprintf("sequence %s cannot reverse direction without a new START WITH. Choose an unused range to avoid issuing duplicate values", sequence.SequenceName),
			}
		}
		change, retyped := sequence.Changes["as"]
		if !retyped {
			continue
		}
		return &ptaherr.CapabilityError{
			Dialect: p.targetDialect(),
			Feature: "sequence type change",
			Err:     ptaherr.ErrUnsupportedFeature,
			Message: fmt.Sprintf("sequence %s cannot change its type (%s): ALTER SEQUENCE takes no AS clause; "+
				"declare the type the database holds, or write a migration that drops the defaults that draw from the sequence, "+
				"creates it again after the last value it issued, and adds the defaults back", sequence.SequenceName, change),
		}
	}
	return nil
}

// removeSequences emits DROP SEQUENCE for sequences the desired schema no
// longer carries. It runs after table removal so a table whose column default
// draws from the sequence is gone first.
func (p *Planner) removeSequences(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if !p.capabilities().Has(capability.Sequences) {
		return result
	}
	for _, sequence := range diff.SequencesRemoved {
		node := ast.NewDropSequence(modelast.SequenceLeaf(sequence.Name, p.targetDialect())).
			SetIfExists()
		if p.describes() {
			node.SetComment("WARNING: Ensure no column default still draws from this sequence")
		}
		if sequence.Schema != "" {
			node.SetSchema(sequence.Schema)
		}
		result = append(result, node)
	}
	return result
}
