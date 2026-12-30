package clickhouse

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/internal/chcolumn"
)

// Drop queries before their columns. Build replacements after the final column
// changes, with a separate mutation for parts that already contain data.
func planProjections(diff *difftypes.SchemaDiff, rebuilds tableRebuilds) (drops, adds []ast.Node, err error) {
	builder := objectidentity.NewBuilder(diff.EffectiveIdentifierSemantics(platform.ClickHouse))
	for _, table := range diff.TablesModified {
		if rebuilds.has(builder, table.TableName) {
			continue
		}
		prefix := "ALTER TABLE " + quoteTable(table.TableName)
		for _, p := range table.ProjectionsRemoved {
			drops = append(drops, ast.NewRawSQL(prefix+" DROP PROJECTION "+quoteIdentifier(p.Name)+";"))
		}
		for _, p := range table.ProjectionsAdded {
			if err := chcolumn.ProjectionQuery(p.Definition); err != nil {
				return nil, nil, fmt.Errorf("table %s projection %s: %w", table.TableName, p.Name, err)
			}
			name := quoteIdentifier(p.Name)
			adds = append(adds, ast.NewRawSQL(prefix+" ADD PROJECTION "+name+" "+p.Definition+";"), ast.NewRawSQL(prefix+" MATERIALIZE PROJECTION "+name+";"))
		}
	}
	return drops, adds, nil
}
