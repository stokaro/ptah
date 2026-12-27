package compare

import (
	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

// WithoutKeptTables returns database without each table the read says to keep
// undeclared ([catalog.Table.KeptUndeclared]) and desired does not declare, and
// a record of each for a report. The parts a comparison pairs on
// their own leave with the table, except its grants: a role holds those, and a
// declaration can state one on a table it does not declare.
//
// database is not modified. The result is database itself when there is no such
// table.
func WithoutKeptTables(desired *schemamodel.Database, database *catalog.Database, dialect string, semantics identifier.Semantics) (*catalog.Database, []schemaext.UnmanagedObject) {
	if database == nil {
		return database, nil
	}
	declared := make(map[tableIdentity]struct{})
	if desired != nil {
		for _, table := range desired.Tables {
			declared[tableMapIdentity(table.Schema, table.Name, dialect, semantics)] = struct{}{}
		}
	}
	builder := objectidentity.NewBuilder(semantics)
	kept := make(map[tableIdentity]struct{})
	var unmanaged []schemaext.UnmanagedObject
	for _, table := range database.Tables {
		identity := tableMapIdentity(table.Schema, table.Name, dialect, semantics)
		if _, exists := declared[identity]; exists || table.KeptUndeclared == "" {
			continue
		}
		kept[identity] = struct{}{}
		unmanaged = append(unmanaged, schemaext.UnmanagedObject{
			Subject: builder.TablePartsVerbatim(table.Schema, table.Name), Label: "table", Reason: table.KeptUndeclared,
		})
	}
	if len(kept) == 0 {
		return database, nil
	}
	remaining := withoutTables(database, kept, dialect, semantics)
	remaining.Grants = database.Grants
	return remaining, unmanaged
}
