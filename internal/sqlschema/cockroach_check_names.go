package sqlschema

import (
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgname"
)

// namesChecksByReferencedColumns reports whether the source dialect names an
// unnamed CHECK after the columns its condition references, as CockroachDB
// does; see [pgname.CockroachCheck].
func namesChecksByReferencedColumns(sourcePlatform string) bool {
	return factsOf(sourcePlatform).checkNaming == descriptor.CheckNamingReferencedColumns
}

// nameCreatedReferencedColumnChecks gives every unnamed CHECK one CREATE TABLE
// declared the name CockroachDB gives it. The server names the CHECKs written
// on the table first, in the order written, and then those written on its
// columns, a column's second CHECK among them: measured on v26.4.1 and
// v25.4.21, `a int8 CHECK (a > 0) CHECK (a > 2), CHECK (a > 1)` names `a > 1`
// check_a, `a > 0` check_a1 and `a > 2` check_a2. Each name is numbered past
// the names the statement's other CHECKs hold.
//
// Left unnamed, a CHECK on the table is keyed by its condition in a comparison
// and the one the server holds by its name, so the two never pair, and every
// plan drops the CHECK and adds it back.
func nameCreatedReferencedColumnChecks(database *schemamodel.Database, table schemamodel.Table, checks []elementSite, sourcePlatform string) {
	if !namesChecksByReferencedColumns(sourcePlatform) {
		return
	}
	_, columns := tableColumns([]*schemamodel.Database{database}, table.StructName)
	taken := make(map[string]bool)
	var onTable, onColumns []elementSite
	for _, site := range checks {
		if name := *checkSites().name(database, site); name != "" {
			taken[name] = true
		}
		if site.field == noPosition && !site.ofColumn {
			onTable = append(onTable, site)
		} else {
			onColumns = append(onColumns, site)
		}
	}
	for _, site := range append(onTable, onColumns...) {
		name := checkSites().name(database, site)
		if *name != "" {
			continue
		}
		var expression string
		if site.field != noPosition {
			expression = database.Fields[site.field].Check
		} else {
			expression = database.Constraints[site.constraint].CheckExpression
		}
		*name = pgname.CockroachCheck(table.Name, expression, columns, func(candidate string) bool { return taken[candidate] })
		taken[*name] = true
	}
}

// nameAddedReferencedColumnCheck names an unnamed CHECK an ALTER TABLE adds,
// on the table or on a column it adds, as CockroachDB names it, numbered past
// the names the table's CHECKs already hold: measured on v26.4.1, `ALTER TABLE
// t3 ADD CHECK (a > 0)` on a table holding check_a names the new one check_a1.
// columns are the table's columns, with an added one among them.
func nameAddedReferencedColumnCheck(name *string, expression string, target alterTarget, columns []string) {
	if *name != "" || !namesChecksByReferencedColumns(target.sourcePlatform) {
		return
	}
	_, table := splitQualifiedTable(target.qualified)
	taken := heldCheckNames(target)
	*name = pgname.CockroachCheck(table, expression, columns, func(candidate string) bool { return taken[candidate] })
}

// heldCheckNames are the names the CHECKs of target's table hold in the model,
// on the table and on its columns.
func heldCheckNames(target alterTarget) map[string]bool {
	taken := make(map[string]bool)
	for _, database := range target.databases {
		if database == nil {
			continue
		}
		for _, constraint := range database.Constraints {
			if isCheck(constraint) && constraint.StructName == target.structName && strings.TrimSpace(constraint.Name) != "" {
				taken[constraint.Name] = true
			}
		}
		for _, field := range database.Fields {
			if field.StructName == target.structName && field.CheckName != "" {
				taken[field.CheckName] = true
			}
		}
	}
	return taken
}
