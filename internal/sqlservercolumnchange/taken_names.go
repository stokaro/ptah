package sqlservercolumnchange

import (
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/tableref"
)

// TakenName is a name a CHECK the server named comes back under after a SQL
// Server column change takes it out of the way, where the name differs from
// the one the server gave it ([ReleasedCheckName]).
//
// The CHECK takes the name after the column changes, and SQL Server keeps it
// in one namespace of the schema with tables, views, routines, sequences and
// DML triggers, so an object of another kind the plan drops still holds it
// then: the plan drops those after the column changes. Measured on SQL
// Server 2025, ALTER TABLE [t] ADD CONSTRAINT [t_n_check] fails with error
// 2714 beside a view, a table or a function t_n_check that the plan drops
// later (stokaro/ptah#7415). The SQL Server planner drops such a view ahead
// of the column changes and refuses the plan for any other kind; both ask
// [TakenName.HeldBy], so the two agree on which object holds the name.
type TakenName struct {
	// Table is the table the CHECK comes back on, as the diff spells it.
	Table string
	// Name is the name the CHECK comes back under.
	Name string
	// Derived reports that Ptah chose Name, because the declaration names no
	// CHECK there ([schemamodel.Field.CheckNameDerived],
	// [schemamodel.Constraint.NameDerived]).
	Derived bool

	identity difftypes.ConstraintIdentity
}

// TakenNames answers the [TakenName] of each CHECK the server named that a
// SQL Server column change of diff takes out of the way, in the order diff
// lists its tables, and by name within one table. It answers nil on any other
// dialect.
func TakenNames(dialect string, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []TakenName {
	if diff == nil || dialect != platform.SQLServer {
		return nil
	}
	var taken []TakenName
	for _, table := range diff.TablesModified {
		renamed := releasedCheckNames(dialect, diff, table, semantics)
		start := len(taken)
		for held, name := range renamed {
			if name == held {
				continue
			}
			taken = append(taken, TakenName{
				Table: table.TableName, Name: name, Derived: derivedCheckName(table.Desired, name),
				identity: constraintscope.Identity(semantics, table.TableName, name),
			})
		}
		slices.SortFunc(taken[start:], func(a, b TakenName) int { return strings.Compare(a.Name, b.Name) })
	}
	return taken
}

// HeldBy reports whether the object named name in schema holds the name n
// takes, as SQL Server compares two names of one namespace of a schema. An
// empty schema is the default schema of semantics, as a declaration leaves
// it unwritten. A name that carries its schema, as dbo.t_n_check does, is
// read in that schema.
func (n TakenName) HeldBy(schema, name string, semantics identifier.Semantics) bool {
	if ref, ok := tableref.Parse(name); ok && ref.Qualified {
		schema, name = ref.Schema, ref.Name
	}
	id := objectidentity.NewBuilder(semantics).ConstraintParts(schema, "", name)
	return sameName(n.identity, difftypes.ConstraintIdentity{Schema: id.Schema.Normalized, Name: id.Name.Normalized})
}

// derivedCheckName reports whether the CHECK desired declares under name is
// one whose name Ptah chose.
func derivedCheckName(desired schemacapture.TableDeclaration, name string) bool {
	return slices.ContainsFunc(desired.Fields, func(field schemamodel.Field) bool {
		return field.Check != "" && field.CheckNameDerived && strings.EqualFold(field.CheckName, name)
	}) || slices.ContainsFunc(desired.Constraints, func(declared schemamodel.Constraint) bool {
		return strings.EqualFold(declared.Type, "CHECK") && declared.NameDerived && strings.EqualFold(declared.Name, name)
	})
}
