package postgres

import (
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/internal/planner/constraintplan"
)

// releaseRemovedForeignKeys separates dependency release from recreation.
// Adding a key before recreating its foreign keys is insufficient: an existing
// foreign key must also be gone before that key can be removed or replaced.
func releaseRemovedForeignKeys(nodes []ast.Node, diff *difftypes.SchemaDiff) ([]ast.Node, constraintplan.Drops) {
	dropped := make(constraintplan.Drops)
	for _, removal := range diff.ConstraintsRemoved {
		if removal.Type == "FOREIGN KEY" && removal.TableName != "" && removal.Name != "" {
			nodes = appendConstraintDrop(nodes, removal.TableName, removal.Name, removal.Identity, dropped)
		}
	}
	return nodes, dropped
}
