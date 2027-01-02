package generator

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/tableref"
)

// projectConstraints applies intrinsic constraint transitions: the diff's own,
// and the constraints the columns the table change adds carry, which
// addedColumnConstraints describes. Key creation and removal need the
// target's backing-index and column-state effects as well; the selected
// constraint service completes those effects before publication.
func projectConstraints(diff *difftypes.SchemaDiff, table schemacapture.TableObservation, columns []catalog.Constraint, semantics identifier.Semantics, dialect string) ([]catalog.Constraint, error) {
	p := constraintProjection{
		table: table.Table, semantics: semantics, constraintsChangeByRebuild: constraintsChangeByRebuild(dialect),
		names: constraintNamesOf(semantics, dialect),
	}
	for _, constraint := range table.Constraints {
		if !p.owns(constraint.QualifiedTableName()) {
			return nil, fmt.Errorf("cannot project constraint %q captured under another table", constraint.Name)
		}
		if constraint.Name != "" && p.position(constraint.Name, constraint.Type) >= 0 {
			return nil, fmt.Errorf("cannot project duplicate captured constraint %q", constraint.Name)
		}
		p.constraints = append(p.constraints, constraint.Clone())
	}
	if err := p.remove(diff.ConstraintsRemoved); err != nil {
		return nil, err
	}
	if err := p.add(diff.ConstraintsAdded); err != nil {
		return nil, err
	}
	if err := p.addColumnConstraints(columns); err != nil {
		return nil, err
	}
	if err := p.validate(diff.ConstraintsValidated); err != nil {
		return nil, err
	}
	if err := p.disable(diff.ConstraintsDisabled); err != nil {
		return nil, err
	}
	if err := p.comments(diff.ConstraintCommentsChanged); err != nil {
		return nil, err
	}
	return p.constraints, nil
}

// addedColumnConstraints is the CHECK and the foreign key that each column the
// table change adds states on itself, placed on the captured table. The
// comparison lists none of them among the diff's constraint additions, since
// adding the column adds them, yet the table the forward plan leaves holds
// them. A reverse plan that drops the column starts from that table: an engine
// that refuses to drop a column a constraint still names needs the constraint
// dropped first, and a provider decides that from the captured table alone.
func addedColumnConstraints(table difftypes.TableDiff, dialect string) []catalog.Constraint {
	if len(table.ColumnsAdded) == 0 {
		return nil
	}
	constraints := goschematodb.ColumnConstraints(table.Desired, table.ColumnsAdded.Names(), dialect)
	for i := range constraints {
		constraints[i].TableName, constraints[i].Schema = table.Current.Table.Name, table.Current.Table.Schema
	}
	return constraints
}

func constraintsChangeByRebuild(dialect string) bool {
	described, ok := platform.Lookup(dialect)
	return ok && described.Comparison.ConstraintChangesRebuild
}

type constraintProjection struct {
	table                      catalog.Table
	semantics                  identifier.Semantics
	constraintsChangeByRebuild bool
	names                      constraintNames
	constraints                []catalog.Constraint
}

func (p *constraintProjection) owns(table string) bool {
	return p.semantics.QualifiedTableIdentityKey(table) == p.semantics.QualifiedTableIdentityKey(p.table.QualifiedName())
}

// anyKind asks for a constraint by its name alone, for a change that states no
// kind. Only engines with one constraint of a name to a table plan one.
const anyKind = ""

// position returns the index of the constraint of kind called name, or -1.
func (p *constraintProjection) position(name, kind string) int {
	key := p.semantics.IndexIdentityKey(name)
	return slices.IndexFunc(p.constraints, func(constraint catalog.Constraint) bool {
		return p.names.same(constraint.Type, kind) && p.semantics.IndexIdentityKey(constraint.Name) == key
	})
}

// constraintNames is which kinds of constraint of one table take their names
// from one namespace.
type constraintNames struct {
	perType     bool
	checkShares bool
}

func constraintNamesOf(semantics identifier.Semantics, dialect string) constraintNames {
	described, _ := platform.Lookup(dialect)
	return constraintNames{perType: semantics.ConstraintNamesPerType, checkShares: described.Identifiers.CheckNamesShared}
}

// same reports whether a constraint of held and one of kind, both of one name,
// are one constraint. MySQL and MariaDB keep the names of each kind apart.
func (n constraintNames) same(held, kind string) bool {
	return kind == anyKind || !n.perType || strings.EqualFold(held, kind)
}

// collide reports whether the server refuses a constraint of kind beside one of
// held that has its name. MariaDB refuses a CHECK beside any other kind.
func (n constraintNames) collide(held, kind string) bool {
	return n.same(held, kind) || n.checkShares && (strings.EqualFold(held, "CHECK") || strings.EqualFold(kind, "CHECK"))
}

func (p *constraintProjection) conflicts(name, kind string) bool {
	key := p.semantics.IndexConflictKey(name)
	return slices.ContainsFunc(p.constraints, func(constraint catalog.Constraint) bool {
		if !p.names.collide(constraint.Type, kind) {
			return false
		}
		return p.semantics.IndexConflictUnresolved(name) || p.semantics.IndexConflictUnresolved(constraint.Name) ||
			p.semantics.IndexConflictKey(constraint.Name) == key
	})
}

func (p *constraintProjection) checkIdentity(table, name string, identity difftypes.ConstraintIdentity) error {
	if identity != (difftypes.ConstraintIdentity{}) && identity != constraintscope.Identity(p.semantics, table, name) {
		return fmt.Errorf("cannot project conflicting identity of constraint %q on %q", name, table)
	}
	return nil
}

func (p *constraintProjection) remove(changes difftypes.ConstraintRemovals) error {
	for _, change := range changes {
		if !p.owns(change.TableName) {
			continue
		}
		if err := p.checkIdentity(change.TableName, change.Name, change.Identity); err != nil {
			return err
		}
		position := p.position(change.Name, change.Type)
		if position < 0 || p.constraints[position].Type != change.Type {
			return fmt.Errorf("cannot project removal of missing or conflicting constraint %q", change.Name)
		}
		p.constraints = slices.Delete(p.constraints, position, position+1)
	}
	return nil
}

func (p *constraintProjection) add(changes difftypes.ConstraintAdditions) error {
	for _, change := range changes {
		if !p.owns(change.TableName) {
			continue
		}
		if err := p.checkIdentity(change.TableName, change.Name, change.Identity); err != nil {
			return err
		}
		if change.Name == "" && !p.constraintsChangeByRebuild {
			return fmt.Errorf("the migration adds a %s constraint without a name to table %q, and its rollback cannot name the constraint it drops: give the constraint a name",
				change.Type, change.TableName)
		}
		if change.Type == "CHECK" && change.CheckExpression == "" {
			return fmt.Errorf("cannot project incomplete constraint %q", change.Name)
		}
		if change.Name != "" && p.conflicts(change.Name, change.Type) {
			return fmt.Errorf("cannot project conflicting addition of constraint %q", change.Name)
		}
		constraint, err := projectedConstraintDefinition(change, p.table)
		if err != nil {
			return err
		}
		p.constraints = append(p.constraints, constraint)
	}
	return nil
}

// addColumnConstraints adds the constraints of added columns, each already in
// the form a conversion of the declaration gives it and placed on the
// captured table.
func (p *constraintProjection) addColumnConstraints(constraints []catalog.Constraint) error {
	for _, constraint := range constraints {
		if p.conflicts(constraint.Name, constraint.Type) {
			return fmt.Errorf("cannot project conflicting addition of constraint %q", constraint.Name)
		}
		p.constraints = append(p.constraints, constraint.Clone())
	}
	return nil
}

func projectedConstraintDefinition(change difftypes.ConstraintAdditionInfo, table catalog.Table) (catalog.Constraint, error) {
	constraint := catalog.Constraint{
		Name: change.Name, TableName: table.Name, Schema: table.Schema, Type: change.Type,
		ColumnNames: slices.Clone(change.Columns), IncludeColumns: slices.Clone(change.IncludeColumns),
		NullsDistinct: cloneBoolPtr(change.NullsDistinct),
		// The settings owners keep on the constraint go with it, so the
		// target's projector sees them and refuses what it cannot project.
		Facets:   change.Facets,
		NotValid: change.NotValid, NotEnforced: change.NotEnforced, Comment: change.Comment,
		Deferrable: change.Deferrable, Initially: change.Initially, Match: change.Match,
		WithoutOverlaps: change.WithoutOverlaps, Period: change.Period,
		CheckClause: optionalConstraintText(change.CheckExpression), UsingMethod: optionalConstraintText(change.UsingMethod),
	}
	if len(change.Columns) > 0 {
		constraint.ColumnName = change.Columns[0]
	}
	if change.ForeignTable != "" {
		ref, valid := tableref.Parse(change.ForeignTable)
		if !valid {
			return catalog.Constraint{}, fmt.Errorf("cannot project invalid foreign table of constraint %q", change.Name)
		}
		constraint.ForeignTable, constraint.ForeignSchema = new(ref.Name), ref.Schema
		constraint.ForeignColumns = slices.Clone(change.ForeignColumns)
		constraint.ForeignColumn = optionalConstraintText(change.ForeignColumn)
		constraint.DeleteRule, constraint.UpdateRule = optionalConstraintText(change.OnDelete), optionalConstraintText(change.OnUpdate)
	}
	return constraint, nil
}

func optionalConstraintText(value string) *string {
	if value == "" {
		return nil
	}
	return new(value)
}

func (p *constraintProjection) validate(changes []difftypes.ConstraintValidation) error {
	for _, change := range changes {
		if !p.owns(change.TableName) {
			continue
		}
		position := p.position(change.Name, anyKind)
		if position < 0 {
			return fmt.Errorf("cannot project validation of missing constraint %q", change.Name)
		}
		constraint := &p.constraints[position]
		if constraint.NotEnforced || (constraint.Type != "CHECK" && constraint.Type != "FOREIGN KEY") {
			return fmt.Errorf("cannot project validation of ineligible constraint %q", change.Name)
		}
		constraint.NotValid, constraint.Disabled = false, false
	}
	return nil
}

// disable marks each disabled constraint the table holds as SQL Server
// reports it after NOCHECK CONSTRAINT: disabled, and untrusted, which the
// reader records as NOT VALID.
func (p *constraintProjection) disable(changes []difftypes.ConstraintValidation) error {
	for _, change := range changes {
		if !p.owns(change.TableName) {
			continue
		}
		position := p.position(change.Name, anyKind)
		if position < 0 {
			return fmt.Errorf("cannot project disable of missing constraint %q", change.Name)
		}
		constraint := &p.constraints[position]
		if constraint.Type != "CHECK" && constraint.Type != "FOREIGN KEY" {
			return fmt.Errorf("cannot project disable of ineligible constraint %q", change.Name)
		}
		constraint.NotValid, constraint.Disabled = true, true
	}
	return nil
}

func (p *constraintProjection) comments(changes []difftypes.ConstraintCommentChange) error {
	for _, change := range changes {
		if !p.owns(change.TableName) {
			continue
		}
		position := p.position(change.Name, anyKind)
		if position < 0 {
			return fmt.Errorf("cannot project comment of missing constraint %q", change.Name)
		}
		p.constraints[position].Comment = change.Desired
	}
	return nil
}
