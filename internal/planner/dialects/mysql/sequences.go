package mysql

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/modelast"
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
		node := alterSequenceFromDiff(sequence, sequenceDiff.Changes)
		if p.describes() {
			node.SetComment(fmt.Sprintf("Modify sequence %s: %s",
				sequenceDiff.SequenceName, summarizeSequenceChanges(sequenceDiff)))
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
		if reversesSequence(sequence.Changes["increment"]) && (!restart || sequence.Desired.Start == nil) {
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

// reversesSequence reports whether change, the transition of an increment as the
// comparison writes it, turns the direction of the sequence around.
func reversesSequence(change string) bool {
	held, declared, changed := strings.Cut(change, " -> ")
	return changed && strings.HasPrefix(held, "-") != strings.HasPrefix(declared, "-")
}

// alterSequenceFromDiff builds an ALTER SEQUENCE node carrying only the options
// the diff reports as changed, sourced from the declaration.
func alterSequenceFromDiff(target schemamodel.Sequence, changes map[string]string) *ast.AlterSequenceNode {
	node := ast.NewAlterSequence(target.Name)
	if target.Schema != "" {
		node.SetSchema(target.Schema)
	}
	if _, ok := changes["as"]; ok && target.AsType != "" {
		node.SetAs(target.AsType)
	}
	if _, ok := changes["start"]; ok && target.Start != nil {
		// Turned around, a sequence has reached every start behind its counter in
		// the direction it counted, so its restart asks nothing of the counter.
		node.SetStart(*target.Start).SetKeepReachedStart(!reversesSequence(changes["increment"]))
	}
	if _, ok := changes["increment"]; ok && target.Increment != nil {
		node.SetIncrement(*target.Increment)
	}
	if _, ok := changes["minvalue"]; ok && target.MinValue != nil {
		node.SetMinValue(*target.MinValue)
	}
	if _, ok := changes["maxvalue"]; ok && target.MaxValue != nil {
		node.SetMaxValue(*target.MaxValue)
	}
	if _, ok := changes["cache"]; ok && target.Cache != nil {
		node.SetCache(*target.Cache)
	}
	if _, ok := changes["cycle"]; ok {
		node.SetCycle(target.Cycle)
	}
	if _, ok := changes["owned_by"]; ok && target.OwnedBy != "" {
		node.SetOwnedBy(target.OwnedBy)
	}
	return node
}

// summarizeSequenceChanges produces a deterministic one-line summary of the
// changed options, for the comment above the statement.
func summarizeSequenceChanges(sequenceDiff difftypes.SequenceDiff) string {
	return strings.Join(slices.Sorted(maps.Keys(sequenceDiff.Changes)), ", ")
}
