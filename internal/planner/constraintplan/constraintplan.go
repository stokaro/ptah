// Package constraintplan holds what the planners decide alike about the
// constraints of a plan: which removal an addition replaces, that a constraint
// is dropped once, that an addition no step planned is refused, and the
// statements that add foreign keys.
//
// A comparison reports a changed constraint as a removal and an addition of one
// identity. A planner drops the old constraint right before it adds the new
// one, or the addition collides with the constraint that is still there, and
// the later step that drops what the schema no longer has leaves the pair
// alone. [State] is what the two steps share.
//
// Steps an engine needs for itself stay in its planner, such as PostgreSQL's
// primary key that replaces one of another name, and the MySQL family's indexes
// that take over from a key.
package constraintplan

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemavalidation"
	"ptah.run/internal/constraintscope"
)

// Drops is the constraints a plan has dropped.
type Drops map[heldConstraint]struct{}

// heldConstraint is a constraint a database holds. A name of a table does not
// say which one alone: a table of MySQL holds a foreign key, a CHECK and a key
// under one name, and each has to be dropped.
type heldConstraint struct {
	identity difftypes.ConstraintIdentity
	kind     string
}

func heldConstraintOf(identity difftypes.ConstraintIdentity, constraintType string) heldConstraint {
	kind := strings.ToUpper(strings.TrimSpace(constraintType))
	if kind == "PRIMARY KEY" || kind == "UNIQUE" {
		// Both are an index under the name of the constraint.
		kind = "KEY"
	}
	return heldConstraint{identity: identity, kind: kind}
}

// Claim records that the plan drops the constraint of that type, as a diff
// writes it, and reports whether it had not dropped it before. Several steps can
// have a reason to drop one constraint. The server refuses a second drop, or
// takes it for the constraint the plan has added since.
func (d Drops) Claim(identity difftypes.ConstraintIdentity, constraintType string) bool {
	if d.Has(identity, constraintType) {
		return false
	}
	d[heldConstraintOf(identity, constraintType)] = struct{}{}
	return true
}

// Has reports whether the plan has dropped the constraint of that type.
func (d Drops) Has(identity difftypes.ConstraintIdentity, constraintType string) bool {
	_, dropped := d[heldConstraintOf(identity, constraintType)]
	return dropped
}

// State is what the steps that add a plan's constraints tell one another.
//
// Which constraint replaces which is a question about the table and the name
// together, folded by the rule the comparison resolved the diff's names under.
// A name alone does not answer it: the foreign key of an embedded mixin has one
// name on every table that embeds it, and can be changed on one of them and new
// on the next.
type State struct {
	// Semantics is the rule the diff's names were resolved under. A step that
	// folds a name itself takes it from here.
	Semantics identifier.Semantics
	// Dropped is the constraints the plan has dropped so far.
	Dropped Drops

	removed map[difftypes.ConstraintIdentity][]difftypes.ConstraintRemovalInfo
	planned map[plannedName]struct{}
}

// plannedName is a constraint name folded for the target, apart for foreign
// keys, whose names MySQL keeps apart from the others. An addition is looked up
// by it, not by its identity: a diff can carry a record of the name alone beside
// the one that describes the constraint.
type plannedName struct {
	name       string
	foreignKey bool
}

// New returns the state of a plan for diff on dialect that has added no
// constraint yet. The constraint records of diff carry their identities; see
// [ptah.run/internal/constraintscope.Normalize].
func New(diff *difftypes.SchemaDiff, dialect string) State {
	state := State{
		Semantics: diff.EffectiveIdentifierSemantics(dialect),
		Dropped:   make(Drops),
		removed:   make(map[difftypes.ConstraintIdentity][]difftypes.ConstraintRemovalInfo, len(diff.ConstraintsRemoved)),
		planned:   make(map[plannedName]struct{}, len(diff.ConstraintsAdded)),
	}
	renamed := renamedInPlace(diff, state.Semantics)
	for _, removal := range diff.ConstraintsRemoved {
		if renamed[heldConstraintOf(removal.Identity, removal.Type)] {
			continue
		}
		state.removed[removal.Identity] = append(state.removed[removal.Identity], removal)
	}
	return state
}

// renamedInPlace answers the removed constraints an addition renames
// ([difftypes.ConstraintAdditionInfo.RenamedFrom]). The rename gives their name up,
// so an addition that takes it replaces nothing: a drop under that name finds no
// constraint, and the rename has to run before the addition. Measured on PostgreSQL
// 18.7, Oracle Free 23.26 and SQL Server 2025, such a drop answers SQLSTATE 42704,
// ORA-02443 and Msg 3728.
func renamedInPlace(diff *difftypes.SchemaDiff, semantics identifier.Semantics) map[heldConstraint]bool {
	renamed := make(map[heldConstraint]bool)
	for _, addition := range diff.ConstraintsAdded {
		if addition.RenamedFrom != "" {
			renamed[heldConstraintOf(constraintscope.Identity(semantics, addition.TableName, addition.RenamedFrom), addition.Type)] = true
		}
	}
	return renamed
}

// Replaced returns the removed constraints that hold the name of addition on its
// table, the one of its own type first. The step that plans the addition drops
// them, and the step that drops what the schema no longer has leaves them alone.
// An addition that replaces nothing has nothing to drop.
func (s State) Replaced(addition difftypes.ConstraintAdditionInfo) []difftypes.ConstraintRemovalInfo {
	own := heldConstraintOf(addition.Identity, addition.Type)
	replaced := slices.Clone(s.removed[addition.Identity])
	slices.SortStableFunc(replaced, func(a, b difftypes.ConstraintRemovalInfo) int {
		return cmp.Compare(otherKind(a, own), otherKind(b, own))
	})
	return replaced
}

// otherKind ranks a removal of another type than own behind one of its type.
func otherKind(removal difftypes.ConstraintRemovalInfo, own heldConstraint) int {
	if heldConstraintOf(removal.Identity, removal.Type) == own {
		return 0
	}
	return 1
}

// MarkPlanned records that a step has planned addition, or has said in the plan
// why the target cannot hold it.
func (s State) MarkPlanned(addition difftypes.ConstraintAdditionInfo) {
	s.planned[s.plannedName(addition)] = struct{}{}
}

// isPlanned reports whether a step planned a constraint under the name of
// addition: one of its type, or any where addition does not state its type.
func (s State) isPlanned(addition difftypes.ConstraintAdditionInfo) bool {
	name := s.plannedName(addition)
	_, planned := s.planned[name]
	if !planned && strings.TrimSpace(addition.Type) == "" {
		name.foreignKey = true
		_, planned = s.planned[name]
	}
	return planned
}

func (s State) plannedName(addition difftypes.ConstraintAdditionInfo) plannedName {
	return plannedName{
		name:       s.Semantics.IndexIdentityKey(addition.Name),
		foreignKey: strings.EqualFold(addition.Type, "FOREIGN KEY"),
	}
}

// RefuseUnplanned refuses the first of additions whose name no step has planned
// a constraint under.
//
// A comparison describes every constraint it adds, one a field's check= or
// foreign= declares included, so an addition is left over only where its record
// does not say what the constraint is. The caller that built the diff has to
// say it: a planner holds no declaration to look the name up in
// (stokaro/ptah#2315).
func (s State) RefuseUnplanned(additions difftypes.ConstraintAdditions, dialect string) error {
	for _, addition := range additions {
		if s.isPlanned(addition) {
			continue
		}
		message := fmt.Sprintf(
			"%s: constraint %q is added without a definition the planner can render; "+
				"a diff has to describe the constraints it names",
			ptaherr.ErrInvalidSchemaDiff, addition.Name,
		)
		return (schemavalidation.Result{Complete: true, Diagnostics: []schemavalidation.Diagnostic{{
			Code: schemavalidation.InvalidSchema, Kind: "constraint", Object: addition.Name, Message: message,
		}}}).Err(dialect)
	}
	return nil
}

// RebuiltIndexDrop returns the statement that drops the index a UNIQUE addition
// is about to build again, and nil where rebuilt does not hold one of its name.
//
// A UNIQUE constraint builds an index named after itself, so an index of that
// name on the table has to be gone first: PostgreSQL 17.10 answers `relation
// "uq_users_email" already exists (SQLSTATE 42P07)` otherwise, and MySQL 9.7.1
// `Error 1061 (42000): Duplicate key name 'uq_users_email'`. A plan drops its
// indexes after it adds its constraints, so this drop goes with the addition
// and the step that drops indexes leaves it alone. rebuilt is what
// [difftypes.SchemaDiff.IndexRemovalsRebuiltAsUniqueConstraints] answers, less
// what the planner dropped before. caps is what the target takes, which says
// whether the statement has an IF EXISTS.
func RebuiltIndexDrop(
	addition difftypes.ConstraintAdditionInfo,
	rebuilt map[difftypes.IndexRef]struct{},
	caps capability.Capabilities,
) ast.Node {
	index := difftypes.IndexRef{Name: addition.Name, TableName: addition.TableName}
	if _, found := rebuilt[index]; !found {
		return nil
	}
	drop := ast.NewDropIndex(index.Name).SetTable(index.TableName)
	if caps.Has(capability.DropIndexIfExists) {
		drop.SetIfExists()
	}
	return drop
}

// WrittenName is the name an added constraint is written with: none for one
// whose name the server chose, which a down migration restores. That name
// belongs to the database it was read from. Written out, it fails where
// another constraint already holds it, with ORA-02264 on Oracle, and keeps a
// server-chosen name on a constraint a later migration then finds by it.
func WrittenName(addition difftypes.ConstraintAdditionInfo) string {
	if addition.GeneratedName {
		return ""
	}
	return addition.Name
}
