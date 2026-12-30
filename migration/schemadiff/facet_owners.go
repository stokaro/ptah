package schemadiff

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintowner"
	"ptah.run/internal/routineidentity"
	"ptah.run/internal/tableidentity"
	"ptah.run/internal/tablemembers"
	"ptah.run/internal/tableref"
)

type facetOwnerSlot struct {
	subject objectidentity.ID
	values  *schemaext.Facets
}

// Inventory, capture, and restoration use the same identity for every slot.
// A table's primary key owns the settings [schemacapture.PrimaryKeyFacets]
// reads; a value in the other place, or on a second PRIMARY KEY constraint, has
// no owner identity, and the capture refuses it rather than let it disappear.
// Index owners are resolved through the common table/materialized-view rules;
// the identifier snapshot decides whether their namespace includes the table.
// A view, plain or materialized, is named the way the view comparison pairs it: a
// schema-scoped identity, read from the declaration's possibly qualified name.
func declaredFacetSlots(db *schemamodel.Database, target string, semantics identifier.Semantics) ([]facetOwnerSlot, error) {
	slots := make([]facetOwnerSlot, 0, 2*len(db.Tables)+len(db.Fields)+len(db.Indexes)+len(db.Views)+len(db.MaterializedViews))
	tables := make(map[string]objectidentity.ID, len(db.Tables))
	members := tablemembers.New(db, semantics)
	tableName := constraintowner.TableNames(db.Tables)
	for i := range db.Tables {
		table := &db.Tables[i]
		subject := tableidentity.Subject(table.Schema, table.Name, target, semantics)
		slots = append(slots, facetOwnerSlot{subject, &table.Facets}, facetOwnerSlot{objectidentity.PrimaryKeyOf(subject), members.PrimaryKeyFacets(table)})
		tables[table.StructName] = subject
	}
	slots = append(slots, unownedPrimaryKeySlots(db, slots, target, semantics)...)
	for i := range db.Constraints {
		constraint := &db.Constraints[i]
		if strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") {
			continue
		}
		owner, valid := tableref.Parse(tableName(*constraint))
		if !valid {
			continue
		}
		parent := tableidentity.Subject(owner.Schema, owner.Name, target, semantics)
		if subject, named := schemacapture.ConstraintSubject(parent, constraint.Type, constraint.Name, semantics); named {
			slots = append(slots, facetOwnerSlot{subject, &constraint.Facets})
		}
	}
	// A field is a column of the table its struct declares. A field of a
	// struct that declares no table has no column identity, and a facet on it
	// is refused by the caller's capture check.
	for i := range db.Fields {
		field := &db.Fields[i]
		if table, found := tables[field.StructName]; found {
			slots = append(slots, facetOwnerSlot{columnSubject(table, field.Name, semantics), &field.Facets})
		}
	}
	owners := db.IndexOwners()
	for i := range db.Indexes {
		index := &db.Indexes[i]
		owner, valid := tableref.Parse(owners[i])
		if !valid {
			return nil, fmt.Errorf("%w: index %q has no resolved owner", ptaherr.ErrInvalidSchemaDiff, index.Name)
		}
		subject := objectidentity.NewBuilder(semantics).IndexParts(owner.Schema, owner.Name, index.Name)
		slots = append(slots, facetOwnerSlot{subject, &index.Facets})
	}
	for _, i := range standingPlainViews(db.Views, semantics) {
		view := &db.Views[i]
		slots = append(slots, facetOwnerSlot{declaredViewSubject(objectidentity.KindView, view.Name, semantics), &view.Facets})
	}
	for _, i := range standingMaterializedViews(db.MaterializedViews, semantics) {
		view := &db.MaterializedViews[i]
		slots = append(slots, facetOwnerSlot{declaredViewSubject(objectidentity.KindMatView, view.Name, semantics), &view.Facets})
	}
	builder := objectidentity.NewBuilder(semantics)
	for i := range db.Functions {
		function := &db.Functions[i]
		slots = append(slots, facetOwnerSlot{routineidentity.Subject(builder, function.Kind, function.Name, function.Parameters), &function.Facets})
	}
	for i := range db.Roles {
		slots = append(slots, facetOwnerSlot{builder.Role(db.Roles[i].Name), &db.Roles[i].Facets})
	}
	return slots, nil
}

// unownedPrimaryKeySlots keys a PRIMARY KEY constraint that names a table
// the declaration does not hold by the table it names, as an index is keyed:
// the first one for a table, since a table has one key, and none for a table
// whose key the declared slots already hold. One left without an owner
// identity is refused by the capture where it carries a value.
func unownedPrimaryKeySlots(db *schemamodel.Database, declared []facetOwnerSlot, target string, semantics identifier.Semantics) []facetOwnerSlot {
	var slots []facetOwnerSlot
	seen := make(map[objectidentity.Key]bool, len(declared))
	for _, slot := range declared {
		seen[slot.subject.Key()] = true
	}
	for i := range db.Constraints {
		constraint := &db.Constraints[i]
		ref, named := tableref.Parse(strings.TrimSpace(constraint.Table))
		if !named || !strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") ||
			slices.ContainsFunc(db.Tables, func(table schemamodel.Table) bool { return schemacapture.Owns(table, *constraint) }) {
			continue
		}
		subject := objectidentity.PrimaryKeyOf(tableidentity.Subject(ref.Schema, ref.Name, target, semantics))
		if !seen[subject.Key()] {
			seen[subject.Key()] = true
			slots = append(slots, facetOwnerSlot{subject, &constraint.Facets})
		}
	}
	return slots
}

// tablelessFieldFacets addresses the facets of every field whose struct
// declares no table.
func tablelessFieldFacets(db *schemamodel.Database) []*schemaext.Facets {
	tables := make(map[string]bool, len(db.Tables))
	for _, table := range db.Tables {
		tables[table.StructName] = true
	}
	var result []*schemaext.Facets
	for i := range db.Fields {
		if !tables[db.Fields[i].StructName] {
			result = append(result, &db.Fields[i].Facets)
		}
	}
	return result
}

// columnSubject is the identity of a column of table, under the schema and
// name the table's own identity holds, so a column pairs with its table on
// every target, SQLite's verbatim schema included.
func columnSubject(table objectidentity.ID, column string, semantics identifier.Semantics) objectidentity.ID {
	subject := objectidentity.NewBuilder(semantics).ColumnParts(table.Schema.Source, table.Name.Source, column)
	subject.Schema, subject.Parent = table.Schema, table.Name
	return subject
}

// standingViews returns the positions of the declarations of views of kind
// that stand, in declaration order: of two declarations of one view, such as
// `daily` and `analytics.daily` where analytics is the default schema, the
// last one stands, as it does for the view's body in the common comparison.
func standingViews[V any](views []V, kind objectidentity.Kind, name func(V) string, semantics identifier.Semantics) []int {
	last := make(map[objectidentity.Key]int, len(views))
	for i, view := range views {
		last[declaredViewSubject(kind, name(view), semantics).Key()] = i
	}
	standing := make([]int, 0, len(last))
	for i, view := range views {
		if last[declaredViewSubject(kind, name(view), semantics).Key()] == i {
			standing = append(standing, i)
		}
	}
	return standing
}

func standingPlainViews(views []schemamodel.View, semantics identifier.Semantics) []int {
	return standingViews(views, objectidentity.KindView, func(view schemamodel.View) string { return view.Name }, semantics)
}

func standingMaterializedViews(views []schemamodel.MaterializedView, semantics identifier.Semantics) []int {
	return standingViews(views, objectidentity.KindMatView, func(view schemamodel.MaterializedView) string { return view.Name }, semantics)
}

// declaredViewSubject is the identity of a declared view of kind, plain or
// materialized, whose name may carry its schema. A name whose own text
// contains a dot is not mistaken for a qualified one.
func declaredViewSubject(kind objectidentity.Kind, name string, semantics identifier.Semantics) objectidentity.ID {
	return objectidentity.NewBuilder(semantics).SchemaScoped(kind, name)
}

func observedFacetSlots(db *catalog.Database, target string, semantics identifier.Semantics) []facetOwnerSlot {
	slots := make([]facetOwnerSlot, 0, len(db.Tables)+len(db.Indexes)+len(db.Views)+len(db.MatViews))
	keys := make(map[objectidentity.Key]bool)
	for i := range db.Tables {
		table := &db.Tables[i]
		subject := tableidentity.Subject(table.Schema, table.Name, target, semantics)
		slots = append(slots, facetOwnerSlot{subject, &table.Facets})
		for j := range table.Columns {
			column := &table.Columns[j]
			slots = append(slots, facetOwnerSlot{columnSubject(subject, column.Name, semantics), &column.Facets})
		}
	}
	// A table's primary key is the PRIMARY KEY constraint the read reports
	// for it, whatever the server named it. A second one for one table has
	// no owner identity, so the capture refuses a value on it.
	for i := range db.Constraints {
		constraint := &db.Constraints[i]
		parent := tableidentity.Subject(constraint.Schema, constraint.TableName, target, semantics)
		subject, named := schemacapture.ConstraintSubject(parent, constraint.Type, constraint.Name, semantics)
		if !named {
			continue
		}
		if subject.Kind != objectidentity.KindPrimaryKey || !keys[subject.Key()] {
			keys[subject.Key()] = true
			slots = append(slots, facetOwnerSlot{subject, &constraint.Facets})
		}
	}
	builder := objectidentity.NewBuilder(semantics)
	for i := range db.Indexes {
		index := &db.Indexes[i]
		subject := builder.IndexParts(index.Schema, index.TableName, index.Name)
		if index.IsPrimary {
			// A primary key's index is its table's key, so it is named within
			// its table even where index names are the schema's: Spanner names
			// every one PRIMARY_KEY (stokaro/ptah#4287). A declaration names no
			// primary key index, so no declared slot is keyed this way.
			subject.Parent = builder.TableParts(index.Schema, index.TableName).Name
		}
		slots = append(slots, facetOwnerSlot{subject, &index.Facets})
	}
	for i := range db.Views {
		view := &db.Views[i]
		slots = append(slots, facetOwnerSlot{builder.SchemaScopedParts(objectidentity.KindView, view.Schema, view.Name), &view.Facets})
	}
	for i := range db.MatViews {
		view := &db.MatViews[i]
		subject := builder.SchemaScopedParts(objectidentity.KindMatView, view.Schema, view.Name)
		slots = append(slots, facetOwnerSlot{subject, &view.Facets})
	}
	for i := range db.Functions {
		function := &db.Functions[i]
		slots = append(slots, facetOwnerSlot{routineidentity.Subject(builder, function.Kind, function.QualifiedName(), function.Parameters), &function.Facets})
	}
	// A role the read leaves out of its description still exists, and the
	// role comparison treats a declaration of it as present. Its settings are
	// owned the same way, or a declared role no inspected object uses would
	// have its settings neither compared nor reported.
	for _, roles := range [][]catalog.Role{db.Roles, db.RolesOutOfScope} {
		for i := range roles {
			slots = append(slots, facetOwnerSlot{builder.Role(roles[i].Name), &roles[i].Facets})
		}
	}
	return slots
}
