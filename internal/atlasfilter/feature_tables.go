package atlasfilter

import (
	"ptah.run/core/objectidentity"
	"ptah.run/internal/featureselect"
)

// featureTables are the tables of one side of a comparison, for the
// question a scope asks about a standalone feature object: is the table it
// hangs off or binds kept. An extended property names the table it hangs off,
// a security policy the tables it binds, and the object spells that name as
// its own source does, which need not be the spelling of the table on the
// same side.
//
// So a name is matched to a table of the side under the identifier rules the
// bindings were captured under, the rules of the connection, and the kept
// check then meets the side's own spelling. Under a case-insensitive SQL
// Server collation a property declared on [T] hangs off the table [t]: matched
// as written, the declared property is left out of a selection that keeps
// [t], and the plan drops the property the database holds
// (stokaro/ptah#7071). The selectors still meet every name as written; only
// the object's name for a table is read as the server reads it.
//
// A name that matches no table of the side is the selection's to decide by
// the name: [scopeSelection.featureTableKept] keeps it where a table of that
// name would be kept. Under a case-sensitive collation [T] is not [t], and a
// declared property on [T] stays in the comparison, which plans it beside the
// removal of the property on [t], as a run without a selection does.
type featureTables struct {
	builder objectidentity.Builder
	held    map[objectidentity.Key]heldTable
}

// heldTable is a table as one side spells it.
type heldTable struct {
	schema, name string
}

// newFeatureTables indexes tables, each spelled as the side holds it with
// its schema already defaulted, under the identifier rules of bindings.
func newFeatureTables(bindings featureselect.Bindings, tables []heldTable) featureTables {
	builder := objectidentity.NewBuilder(bindings.Identifiers())
	held := make(map[objectidentity.Key]heldTable, len(tables))
	for _, table := range tables {
		key := builder.TableParts(table.schema, table.name).Key()
		if _, seen := held[key]; !seen {
			held[key] = table
		}
	}
	return featureTables{builder: builder, held: held}
}

// spelled returns the table of the side that schema and table name, and
// false when they name none of its tables.
func (f featureTables) spelled(schema, table string) (heldTable, bool) {
	found, ok := f.held[f.builder.TableParts(schema, table).Key()]
	return found, ok
}

// featureTableKept is the kept check [featureselect.Bindings.Select] asks
// about a table a feature object names on one side of a positive selection:
// the side's table that name matches is kept when kept holds it, and a name
// that matches no table of the side is kept where the selection would keep a
// table of that name.
func (s *scopeSelection) featureTableKept(kept map[tableIdentity]struct{}, tables featureTables) func(schema, table string) bool {
	return func(schema, table string) bool {
		if held, found := tables.spelled(s.effectiveSchema(schema), table); found {
			return s.tableKept(kept, held.schema, held.name)
		}
		return s.selected(typeList("table"), schema, table)
	}
}
