package generator

import (
	"context"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaprojection"
)

// projectConstraintEffects asks the target's constraint service what the
// constraints the diff adds to and removes from the table do to the rest of
// it, and what columns, the constraints the columns the table change adds
// carry, do. A CHECK does nothing to the rest of the table and is not asked
// about.
func projectConstraintEffects(
	ctx context.Context, diff *difftypes.SchemaDiff, before, after schemacapture.TableObservation, columns []catalog.Constraint,
	dialect string, caps capability.Capabilities, runtime Runtime,
) (schemacapture.TableObservation, string, error) {
	semantics := diff.EffectiveIdentifierSemantics(dialect)
	if addsUnnamedKey(diff, before, semantics) {
		return schemacapture.TableObservation{}, "the server chooses the name of an added constraint", nil
	}
	changes := constraintTransitions(diff, before, after, columns, semantics)
	if len(changes) == 0 {
		return after, "", nil
	}
	reply, err := runtime.ProjectConstraints(ctx, schemaprojection.ConstraintRequest{
		Target: dialect, Identifiers: semantics, Capabilities: caps,
		Before: schemaprojection.TableState{Table: before.Table, Indexes: before.Indexes, Constraints: before.Constraints},
		After:  schemaprojection.TableState{Table: after.Table, Indexes: after.Indexes, Constraints: after.Constraints}, Changes: changes,
	})
	if err != nil {
		return schemacapture.TableObservation{}, "", err
	}
	if err := reply.Validate(); err != nil {
		return schemacapture.TableObservation{}, "", err
	}
	if reply.State == nil {
		return schemacapture.TableObservation{}, reply.Unavailable, nil
	}
	after.Table, after.Indexes, after.Constraints = reply.State.Table, reply.State.Indexes, reply.State.Constraints
	return after, "", nil
}

// addsUnnamedKey reports whether the diff adds a key to the table without a
// name. The server names such a key and the index behind it, so no projection
// can say what the table holds afterward.
func addsUnnamedKey(diff *difftypes.SchemaDiff, table schemacapture.TableObservation, semantics identifier.Semantics) bool {
	parent := semantics.QualifiedTableIdentityKey(table.Table.QualifiedName())
	return slices.ContainsFunc(diff.ConstraintsAdded, func(added difftypes.ConstraintAdditionInfo) bool {
		return added.Name == "" && added.Type != "CHECK" && semantics.QualifiedTableIdentityKey(added.TableName) == parent
	})
}

func constraintTransitions(diff *difftypes.SchemaDiff, before, after schemacapture.TableObservation, columns []catalog.Constraint, semantics identifier.Semantics) []schemaprojection.ConstraintChange {
	parent := semantics.QualifiedTableIdentityKey(before.Table.QualifiedName())
	type constraintName struct{ name, kind string }
	var names []constraintName
	seen := make(map[constraintName]bool)
	selectName := func(table, name, kind string) {
		if kind == "CHECK" || semantics.QualifiedTableIdentityKey(table) != parent {
			return
		}
		// One name is one constraint, unless the engine keeps the names of
		// each kind apart.
		if !semantics.ConstraintNamesPerType {
			kind = anyKind
		}
		key := constraintName{name: semantics.IndexIdentityKey(name), kind: kind}
		if !seen[key] {
			names = append(names, constraintName{name: name, kind: kind})
			seen[key] = true
		}
	}
	for _, removed := range diff.ConstraintsRemoved {
		selectName(removed.TableName, removed.Name, removed.Type)
	}
	for _, added := range diff.ConstraintsAdded {
		selectName(added.TableName, added.Name, added.Type)
	}
	for _, added := range columns {
		selectName(added.QualifiedTableName(), added.Name, added.Type)
	}
	var changes []schemaprojection.ConstraintChange
	for _, selected := range names {
		changes = append(changes, schemaprojection.ConstraintChange{
			Before: capturedConstraint(before.Constraints, selected.name, selected.kind, semantics),
			After:  capturedConstraint(after.Constraints, selected.name, selected.kind, semantics),
		})
	}
	return changes
}

// capturedConstraint is the constraint called name, of kind unless kind is
// [anyKind].
func capturedConstraint(constraints []catalog.Constraint, name, kind string, semantics identifier.Semantics) *catalog.Constraint {
	for _, constraint := range constraints {
		if semantics.IndexIdentityKey(constraint.Name) == semantics.IndexIdentityKey(name) && (kind == anyKind || constraint.Type == kind) {
			return new(constraint.Clone())
		}
	}
	return nil
}
