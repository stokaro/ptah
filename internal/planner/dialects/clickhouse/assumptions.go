package clickhouse

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/internal/modelast"
)

// planAssumptions are the statements that change the ASSUME constraints of the
// tables a plan keeps. The server refuses to drop a column one of them reads and
// to add one over a column the table does not have, as it does for a CHECK
// ([checkChanges]), so the drops go before the column changes and the additions
// after them. No row is checked against one, so an addition needs no scan; the
// note above it says what the server then takes as true.
func planAssumptions(diff *difftypes.SchemaDiff, rebuilds tableRebuilds) (drops, additions []columnStep) {
	builder := objectidentity.NewBuilder(diff.EffectiveIdentifierSemantics(platform.ClickHouse))
	for _, table := range diff.TablesModified {
		if rebuilds.has(builder, table.TableName) {
			continue
		}
		for _, assumption := range table.AssumptionsRemoved {
			drops = append(drops, columnStep{table: table.TableName,
				alter: alterTable(table.TableName, &ast.DropConstraintOperation{ConstraintName: assumption.Name})})
		}
		for _, assumption := range table.AssumptionsAdded {
			additions = append(additions, columnStep{table: table.TableName,
				before: []ast.Node{&ast.CommentNode{ExplainsNext: true, Text: fmt.Sprintf(
					"CLICKHOUSE: no row of %s is checked against the ASSUME constraint %s; the query optimizer takes it as true",
					table.TableName, assumption.Name)}},
				alter: alterTable(table.TableName, &ast.AddConstraintOperation{Constraint: modelast.FromAssumption(assumption)}),
			})
		}
	}
	return drops, additions
}
