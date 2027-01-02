package mysql

import (
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/constraintscope"
)

// checksWithNamesakes answers the CHECKs whose table has a constraint of
// another kind under the same name, among the tables and the constraints diff
// carries as the database holds them. MySQL keeps the names of foreign keys,
// of CHECKs and of keys apart. Measured on 26.10, `DROP CONSTRAINT c1` beside a
// CHECK c1 and a foreign key c1, or a UNIQUE c1, answers Error 3939, `Table has
// multiple constraints with the name 'c1'`.
func checksWithNamesakes(diff *difftypes.SchemaDiff, semantics identifier.Semantics) map[difftypes.ConstraintIdentity]bool {
	checks, others := make(map[difftypes.ConstraintIdentity]bool), make(map[difftypes.ConstraintIdentity]bool)
	record := func(table, name, constraintType string) {
		if name == "" {
			return
		}
		held := others
		if strings.EqualFold(constraintType, "CHECK") {
			held = checks
		}
		held[constraintscope.Identity(semantics, table, name)] = true
	}
	for _, info := range diff.ConstraintsRemoved {
		record(info.TableName, info.Name, info.Type)
	}
	for _, table := range diff.TablesModified {
		for _, constraint := range table.Current.Constraints {
			record(table.TableName, constraint.Name, constraint.Type)
		}
	}
	for _, table := range diff.ObservedConstraintHosts {
		for _, constraint := range table.Constraints {
			record(table.Table.QualifiedName(), constraint.Name, constraint.Type)
		}
	}
	for check := range checks {
		if !others[check] {
			delete(checks, check)
		}
	}
	return checks
}
