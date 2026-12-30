package schemacapture

import (
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/objectlookup"
)

// ConstraintsFor returns independent constraints owned by a table, preserving
// input order. Struct, bare table, and qualified table references are accepted
// as [Owns] decides. An explicit table reference takes precedence over a struct
// name. Empty input returns nil. No identity normalization or target policy is
// applied.
func ConstraintsFor(constraints []schemamodel.Constraint, table schemamodel.Table) []schemamodel.Constraint {
	owned := make([]schemamodel.Constraint, 0, len(constraints))
	for _, constraint := range constraints {
		if Owns(table, constraint) {
			owned = append(owned, constraint.Clone())
		}
	}
	return nilWhenEmpty(owned)
}

// Owns reports whether table owns constraint, by the rule [ConstraintsFor]
// captures a table's constraints with: an explicit table reference, or else
// the owning struct. A qualified reference names one table. A bare reference
// names the table of that name outside any schema, and reaches a table in a
// schema only when the constraint names no struct or the table's own: the
// same name in another schema is another table, so the constraints of
// app.children and of a bare children stay apart.
func Owns(table schemamodel.Table, constraint schemamodel.Constraint) bool {
	return references(table, constraint.Table, constraint.StructName)
}

// references reports whether a child naming tableRef and declared on the
// struct structName belongs to table, by the rule [Owns] states. Constraints
// and indexes share it, because both name their table the same two ways.
func references(table schemamodel.Table, tableRef, structName string) bool {
	switch named := strings.TrimSpace(tableRef); named {
	case "":
		return structName != "" && structName == table.StructName
	case table.QualifiedName():
		return true
	case table.Name:
		return structName == "" || structName == table.StructName
	default:
		return false
	}
}

// DatabasePrimaryKeyFacets is [PrimaryKeyFacets] for a table of db, with the
// constraints [Owns] gives it there. Both pointers address db.
func DatabasePrimaryKeyFacets(db *schemamodel.Database, table *schemamodel.Table) *schemaext.Facets {
	var owned []*schemamodel.Constraint
	for i := range db.Constraints {
		if Owns(*table, db.Constraints[i]) {
			owned = append(owned, &db.Constraints[i])
		}
	}
	return PrimaryKeyFacets(table, owned)
}

// PrimaryKeyFacets addresses the settings of the primary key of table, given
// the constraints it owns: those of the first PRIMARY KEY constraint, where the
// declaration declares its key as one, and [schemamodel.Table.PrimaryKeyFacets]
// otherwise. A key has one place its settings are read from, so the
// comparison and an owner planning the key read the same one.
func PrimaryKeyFacets(table *schemamodel.Table, owned []*schemamodel.Constraint) *schemaext.Facets {
	for _, constraint := range owned {
		if strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") {
			return &constraint.Facets
		}
	}
	return &table.PrimaryKeyFacets
}

// DeclareTable captures one table and its declared children without mutating
// the source. Fields include embedded declarations. Indexes and constraints
// match their explicit table or owning struct as [Owns] decides; triggers
// match the table identity under semantics.
// Feature scopes and knowledge limits are retained. Nil source captures only
// the supplied table; empty child lists are nil.
func DeclareTable(desired *schemamodel.Database, table schemamodel.Table, semantics identifier.Semantics) TableDeclaration {
	declaration := TableDeclaration{Table: table.Clone()}
	if desired == nil {
		return declaration
	}
	parent := objectidentity.NewBuilder(semantics).TableParts(table.Schema, table.Name)
	declaration.OwnedObjects = desired.FeatureObjects.ForParent(parent)
	declaration.FeatureCoverage = desired.FeatureCoverage.ForParent(parent)

	owned := FieldsFor(desired, table)
	for i := range owned {
		owned[i] = owned[i].Clone()
	}
	declaration.Fields = nilWhenEmpty(owned)
	declaration.Enums = EnumsFor(owned, desired.Enums)

	declaration.Constraints = nilWhenEmpty(ConstraintsFor(desired.Constraints, table))

	indexes := make([]schemamodel.Index, 0, len(desired.Indexes))
	for _, index := range desired.Indexes {
		if references(table, index.TableName, index.StructName) {
			indexes = append(indexes, index.Clone())
		}
	}
	declaration.Indexes = nilWhenEmpty(indexes)

	triggers := make([]schemamodel.Trigger, 0, len(desired.Triggers))
	for _, trigger := range desired.Triggers {
		if OwnsTrigger(desired, table, trigger, semantics) {
			triggers = append(triggers, trigger.Clone())
		}
	}
	declaration.Triggers = nilWhenEmpty(triggers)

	return declaration
}

// FieldsFor returns the table's materialized columns and fills any missing
// ones from a raw embedding. A finalized composite can retain the generated
// columns while storing their helper declarations separately.
func FieldsFor(database *schemamodel.Database, table schemamodel.Table) []schemamodel.Field {
	if database == nil {
		return nil
	}
	fields := make([]schemamodel.Field, 0)
	seen := make(map[string]bool)
	for _, field := range database.Fields {
		if field.StructName == table.StructName {
			fields = append(fields, field)
			seen[field.Name] = true
		}
	}
	for _, field := range schemamodel.StructFields(database.EmbeddedFields, database.Fields, table.StructName) {
		if !seen[field.Name] {
			fields = append(fields, field)
			seen[field.Name] = true
		}
	}
	return fields
}

// bareTriggerOwner keeps the bare reference accepted on a uniquely declared
// table outside the default schema. A same-named table in the default schema
// or a declared view can own the trigger instead.
func bareTriggerOwner(desired *schemamodel.Database, qualified, bare string, semantics identifier.Semantics) bool {
	if objectlookup.View(desired.Views, bare, semantics) != nil || objectlookup.MaterializedView(desired.MaterializedViews, bare, semantics) != nil {
		return false
	}
	owner := objectlookup.Qualified(desired.Tables, bare, semantics)
	return len(desired.Tables) == 0 || owner != nil && owner.QualifiedName() == qualified
}

func nilWhenEmpty[T any](values []T) []T {
	if len(values) == 0 {
		return nil
	}
	return values
}

// ConstraintSubject identifies the owner of a common constraint's facets.
// A primary key uses its table's key identity regardless of its name. Every
// other constraint needs a name, scoped to the supplied table. An unnamed
// constraint or table returns false; it cannot own separately addressed state.
// The table's resolved catalog and schema are preserved verbatim.
func ConstraintSubject(table objectidentity.ID, kind, name string, semantics identifier.Semantics) (objectidentity.ID, bool) {
	if table.Name.Empty() {
		return objectidentity.ID{}, false
	}
	if strings.EqualFold(strings.TrimSpace(kind), "PRIMARY KEY") {
		return objectidentity.PrimaryKeyOf(table), true
	}
	if name == "" {
		return objectidentity.ID{}, false
	}
	subject := objectidentity.NewBuilder(semantics).ConstraintParts(table.Schema.Source, table.Name.Source, name)
	// MySQL permits a UNIQUE and a FOREIGN KEY of the same name on
	// one table. A typed setting must follow the constraint it describes.
	if category := strings.ToUpper(strings.TrimSpace(kind)); semantics.ConstraintNamesPerType && category != "" {
		subject.Signature = objectidentity.NewParts(objectidentity.Part{Source: category, Normalized: category})
	}
	subject.Database, subject.Namespace = table.Database, table.Namespace
	subject.Catalog, subject.Schema, subject.Parent = table.Catalog, table.Schema, table.Name
	return subject, !subject.Name.Empty()
}

// OwnsTrigger reports whether DeclareTable includes trigger. A bare target
// must resolve to one table under the same rules as schema validation.
// A nil database has no trigger owners.
func OwnsTrigger(desired *schemamodel.Database, table schemamodel.Table, trigger schemamodel.Trigger, semantics identifier.Semantics) bool {
	if desired == nil {
		return false
	}
	qualified := table.QualifiedName()
	return semantics.QualifiedTableIdentityKey(trigger.Table) == semantics.QualifiedTableIdentityKey(qualified) ||
		trigger.Table == table.Name && bareTriggerOwner(desired, qualified, trigger.Table, semantics)
}
