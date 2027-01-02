package schemaprep

import (
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
)

// AssignDefaultForeignKeyNames returns a clone whose unnamed foreign keys have
// stable, dialect-valid names. The input database is never mutated.
func AssignDefaultForeignKeyNames(database *schemamodel.Database, targetPlatform string) *schemamodel.Database {
	return assignForeignKeyNamesPast(database, targetPlatform, nil)
}

// assignForeignKeyNamesPast is [AssignDefaultForeignKeyNames] past the names
// held answers as well ([namesBesideForeignKeys]). A nil held names past the
// declaration's own names alone.
func assignForeignKeyNamesPast(database *schemamodel.Database, targetPlatform string, held HeldNamesBesideChecks) *schemamodel.Database {
	if database == nil {
		return nil
	}
	assigned := *database
	assigned.Tables = slices.Clone(database.Tables)
	assigned.EmbeddedFields = slices.Clone(database.EmbeddedFields)
	assigned.Fields = FieldsWithEmbeddedMaterializations(database)
	assigned.Fields, assigned.Constraints = assignDefaultForeignKeyNames(
		assigned.Tables,
		assigned.Fields,
		database.Constraints,
		targetPlatform,
		func(schema string) []string { return namesBesideForeignKeys(database, schema, targetPlatform, held) },
	)
	assigned.SelfReferencingForeignKeys = assignedSelfReferencingForeignKeys(
		database.SelfReferencingForeignKeys,
		assigned.Tables,
		assigned.Fields,
	)
	return &assigned
}

// FieldsWithEmbeddedMaterializations accepts both raw parser output and a
// finalized schema. ProcessEmbeddedFields intentionally rebuilds generated
// columns from source declarations, but a merged schema keeps source-only
// helper declarations in Database.EmbeddedSources. Preserve the already
// materialized columns in that case, then add only expansions that are absent.
func FieldsWithEmbeddedMaterializations(database *schemamodel.Database) []schemamodel.Field {
	if database == nil {
		return nil
	}
	fields := slices.Clone(database.Fields)
	if len(database.EmbeddedFields) == 0 {
		return fields
	}
	seen := make(map[fieldIdentity]struct{}, len(fields))
	for _, field := range fields {
		seen[fieldIdentity{structName: field.StructName, name: field.Name}] = struct{}{}
	}
	for _, field := range schemamodel.ProcessEmbeddedFields(database.EmbeddedFields, database.Fields) {
		identity := fieldIdentity{structName: field.StructName, name: field.Name}
		if _, exists := seen[identity]; exists {
			continue
		}
		seen[identity] = struct{}{}
		fields = append(fields, field)
	}
	return fields
}

type fieldIdentity struct {
	structName string
	name       string
}

// WithDefaultFieldForeignKeyName returns field with a stable, dialect-valid
// name when it declares an unnamed foreign key. It leaves the input unchanged.
// Whole-schema callers should prefer [AssignDefaultForeignKeyNames], which also
// resolves collisions across the target's constraint-name scope.
func WithDefaultFieldForeignKeyName(
	tableName string,
	field schemamodel.Field,
	targetPlatform string,
) schemamodel.Field {
	if field.Foreign == "" || field.ForeignKeyName != "" {
		return field
	}
	base := defaultFieldForeignKeyName(tableName, field)
	field.ForeignKeyName = generatedForeignKeyName(base, fieldForeignKeyIdentity(field), targetPlatform)
	field.ForeignKeyNameDerived = true
	return field
}

// WithDefaultConstraintForeignKeyName returns constraint with a stable,
// dialect-valid name when it is an unnamed foreign-key constraint. It leaves
// the input unchanged. Whole-schema callers should prefer
// [AssignDefaultForeignKeyNames] so collisions are allocated together.
func WithDefaultConstraintForeignKeyName(
	tableName string,
	constraint schemamodel.Constraint,
	targetPlatform string,
) schemamodel.Constraint {
	if !IsForeignKeyConstraint(constraint) || constraint.Name != "" {
		return constraint
	}
	base := defaultConstraintForeignKeyName(tableName, constraint)
	constraint.Name = generatedForeignKeyName(base, constraintForeignKeyIdentity(constraint), targetPlatform)
	constraint.NameDerived = true
	return constraint
}

func assignedSelfReferencingForeignKeys(
	foreignKeys map[string][]schemamodel.SelfReferencingFK,
	tables []schemamodel.Table,
	fields []schemamodel.Field,
) map[string][]schemamodel.SelfReferencingFK {
	if foreignKeys == nil {
		return nil
	}
	assigned := make(map[string][]schemamodel.SelfReferencingFK, len(foreignKeys))
	for tableName, tableForeignKeys := range foreignKeys {
		cloned := slices.Clone(tableForeignKeys)
		table := foreignKeyOwnerTable(tables, tableName)
		for i := range cloned {
			cloned[i].ForeignKeyName = assignedSelfReferencingForeignKeyName(table, cloned[i], fields)
		}
		assigned[tableName] = cloned
	}
	return assigned
}

// foreignKeyOwnerTable is the table of a qualified name, which is how
// [schemamodel.Database.SelfReferencingForeignKeys] is keyed. A bare name is a
// table without a schema: read as the name alone, `users` would also be
// app.users, whose key of the same column has another name.
func foreignKeyOwnerTable(tables []schemamodel.Table, tableName string) *schemamodel.Table {
	for i := range tables {
		if tables[i].QualifiedName() == tableName {
			return &tables[i]
		}
	}
	return nil
}

func assignedSelfReferencingForeignKeyName(
	table *schemamodel.Table,
	foreignKey schemamodel.SelfReferencingFK,
	fields []schemamodel.Field,
) string {
	if table == nil {
		return foreignKey.ForeignKeyName
	}
	for _, field := range fields {
		if field.StructName == table.StructName && field.Name == foreignKey.FieldName && field.Foreign == foreignKey.Foreign {
			return field.ForeignKeyName
		}
	}
	return foreignKey.ForeignKeyName
}

func assignDefaultForeignKeyNames(
	tables []schemamodel.Table,
	fields []schemamodel.Field,
	constraints []schemamodel.Constraint,
	targetPlatform string,
	beside func(schema string) []string,
) ([]schemamodel.Field, []schemamodel.Constraint) {
	assignedFields := slices.Clone(fields)
	assignedConstraints := slices.Clone(constraints)
	members := IndexTableMembers(assignedFields, assignedConstraints)
	allocations := make(map[string]*foreignKeyNameAllocation)
	for _, table := range tables {
		reserved, counts := foreignKeyNameReservations(members, table, assignedFields, assignedConstraints, targetPlatform)
		scope := ForeignKeyNameScope(table, targetPlatform, capability.Capabilities{})
		allocation := allocations[scope]
		if allocation == nil {
			allocation = &foreignKeyNameAllocation{allocated: make(map[string]struct{}), counts: make(map[string]int)}
			allocations[scope] = allocation
			for _, name := range schemaForeignKeyNames(beside, table, targetPlatform) {
				allocation.allocated[ForeignKeyNameKey(name, targetPlatform)] = struct{}{}
			}
		}
		maps.Copy(allocation.allocated, reserved)
		for name, count := range counts {
			allocation.counts[name] += count
		}
	}
	for _, table := range tables {
		allocation := allocations[ForeignKeyNameScope(table, targetPlatform, capability.Capabilities{})]
		assignFieldForeignKeyNames(members, table, assignedFields, allocation.counts, allocation.allocated, targetPlatform)
		assignConstraintForeignKeyNames(members, table, assignedConstraints, allocation.counts, allocation.allocated, targetPlatform)
	}
	return assignedFields, assignedConstraints
}

// schemaForeignKeyNames answers what beside answers for the schema of table,
// where a foreign key name of table has to be unique in its schema; a
// foreign key name Ptah derives passes over them as over a name the
// declaration gives. It answers nil where a foreign key name is unique in
// another scope.
func schemaForeignKeyNames(beside func(schema string) []string, table schemamodel.Table, targetPlatform string) []string {
	if describe(targetPlatform).preparation.ForeignKeyNamespace != descriptor.NamespaceSchema {
		return nil
	}
	return beside(table.Schema)
}

// namesBesideForeignKeys answers the names a foreign key name Ptah derives
// for a table of schema passes over on dialect: the names the feature objects
// of database hold in the object namespace of schema
// ([FeatureNamesBesideChecks]), and the names held answers for the schema
// ([HeldNamesBesideChecks]), as a CHECK name passes over both. Measured on
// SQL Server 2025, ADD CONSTRAINT fk_t_n_check FOREIGN KEY fails with error
// 2714 beside a synonym fk_t_n_check. A table, a view or a routine of the
// name is left to the validation of the declaration, which refuses it. A nil
// held adds nothing.
func namesBesideForeignKeys(database *schemamodel.Database, schema, dialect string, held HeldNamesBesideChecks) []string {
	names := FeatureNamesBesideChecks(database.FeatureObjects, schema, dialect)
	if held != nil {
		names = append(names, held.HeldNamesBesideChecks(schema)...)
	}
	return names
}

type foreignKeyNameAllocation struct {
	allocated map[string]struct{}
	counts    map[string]int
}

// ForeignKeyNameScope shares the namespace between explicit names and
// generated names. Without a server version, allocation uses the larger
// database namespace so generated names also work on earlier releases.
func ForeignKeyNameScope(table schemamodel.Table, dialect string, caps capability.Capabilities) string {
	switch describe(dialect).preparation.ForeignKeyNamespace {
	case descriptor.NamespaceDatabase:
		if !caps.Has(capability.ForeignKeyNamesPerTable) {
			if table.Schema == "" {
				return "database constraint namespace"
			}
			return fmt.Sprintf("database %q constraint namespace", table.Schema)
		}
	case descriptor.NamespaceSchema:
		schema := table.Schema
		if schema == "" {
			schema = identifier.ForDialect(dialect).DefaultSchema
		}
		return fmt.Sprintf("schema %q constraint namespace", ForeignKeyNameKey(schema, dialect))
	}
	return fmt.Sprintf("table %q constraint namespace", table.QualifiedName())
}

func foreignKeyNameReservations(
	members TableMembers,
	table schemamodel.Table,
	fields []schemamodel.Field,
	constraints []schemamodel.Constraint,
	targetPlatform string,
) (map[string]struct{}, map[string]int) {
	reserved := make(map[string]struct{})
	counts := make(map[string]int)
	for _, i := range members.Fields(table) {
		field := fields[i]
		if field.Foreign == "" {
			continue
		}
		if field.ForeignKeyName != "" && !field.GeneratedFromEmbedded {
			reserved[ForeignKeyNameKey(field.ForeignKeyName, targetPlatform)] = struct{}{}
			continue
		}
		base := defaultFieldForeignKeyName(table.Name, field)
		candidate := generatedForeignKeyName(base, fieldForeignKeyIdentity(field), targetPlatform)
		counts[ForeignKeyNameKey(candidate, targetPlatform)]++
	}
	for _, i := range members.Constraints(table) {
		constraint := constraints[i]
		if !IsForeignKeyConstraint(constraint) {
			continue
		}
		if constraint.Name != "" {
			reserved[ForeignKeyNameKey(constraint.Name, targetPlatform)] = struct{}{}
			continue
		}
		base := defaultConstraintForeignKeyName(table.Name, constraint)
		candidate := generatedForeignKeyName(base, constraintForeignKeyIdentity(constraint), targetPlatform)
		counts[ForeignKeyNameKey(candidate, targetPlatform)]++
	}
	return reserved, counts
}

func assignFieldForeignKeyNames(
	members TableMembers,
	table schemamodel.Table,
	fields []schemamodel.Field,
	counts map[string]int,
	allocated map[string]struct{},
	targetPlatform string,
) {
	for _, i := range members.Fields(table) {
		field := &fields[i]
		if field.Foreign == "" ||
			(field.ForeignKeyName != "" && !field.GeneratedFromEmbedded) {
			continue
		}
		base := defaultFieldForeignKeyName(table.Name, *field)
		candidate := generatedForeignKeyName(base, fieldForeignKeyIdentity(*field), targetPlatform)
		// A name an embedded struct carries was written by its author, or
		// derived where the struct was read; only a field with none is ours.
		// A field generated from an embedded struct comes back here on a
		// second pass with the name the first pass gave it, which is still
		// ours, so the mark is kept rather than recomputed.
		field.ForeignKeyNameDerived = field.ForeignKeyNameDerived || field.ForeignKeyName == ""
		field.ForeignKeyName = allocateForeignKeyName(
			base,
			counts[ForeignKeyNameKey(candidate, targetPlatform)],
			fieldForeignKeyIdentity(*field),
			allocated,
			targetPlatform,
		)
	}
}

func defaultFieldForeignKeyName(tableName string, field schemamodel.Field) string {
	if field.GeneratedFromEmbedded && field.ForeignKeyName != "" {
		return field.ForeignKeyName
	}
	return GenerateForeignKeyName(tableName, field.Name)
}

func assignConstraintForeignKeyNames(
	members TableMembers,
	table schemamodel.Table,
	constraints []schemamodel.Constraint,
	counts map[string]int,
	allocated map[string]struct{},
	targetPlatform string,
) {
	for _, i := range members.Constraints(table) {
		constraint := &constraints[i]
		if constraint.Name != "" || !IsForeignKeyConstraint(*constraint) {
			continue
		}
		base := defaultConstraintForeignKeyName(table.Name, *constraint)
		candidate := generatedForeignKeyName(base, constraintForeignKeyIdentity(*constraint), targetPlatform)
		constraint.NameDerived = true
		constraint.Name = allocateForeignKeyName(
			base,
			counts[ForeignKeyNameKey(candidate, targetPlatform)],
			constraintForeignKeyIdentity(*constraint),
			allocated,
			targetPlatform,
		)
	}
}

func defaultConstraintForeignKeyName(tableName string, constraint schemamodel.Constraint) string {
	columnName := strings.Join(constraint.Columns, "_")
	if columnName == "" {
		columnName = "foreign_key"
	}
	return GenerateForeignKeyName(tableName, columnName)
}

// The hash also includes the base name, which carries the database table.
// A Go type rename must leave the field and constraint names intact.
func fieldForeignKeyIdentity(field schemamodel.Field) string {
	return strings.Join([]string{"field", field.Name, field.Foreign, field.OnDelete, field.OnUpdate}, "\x00")
}

func constraintForeignKeyIdentity(constraint schemamodel.Constraint) string {
	return strings.Join([]string{
		"constraint",
		strings.Join(constraint.Columns, ","),
		constraint.ForeignTable,
		strings.Join(constraint.ForeignColumnsOrDefault(), ","),
		constraint.OnDelete,
		constraint.OnUpdate,
	}, "\x00")
}

func allocateForeignKeyName(
	base string,
	candidateCount int,
	identity string,
	allocated map[string]struct{},
	targetPlatform string,
) string {
	candidate := generatedForeignKeyName(base, identity, targetPlatform)
	reservationKey := ForeignKeyNameKey(candidate, targetPlatform)
	if _, conflict := allocated[reservationKey]; candidateCount == 1 && !conflict {
		allocated[reservationKey] = struct{}{}
		return candidate
	}
	suffix := foreignKeyNameHashSuffix(base, identity)
	candidate = identifierWithSuffix(base, suffix, targetPlatform)
	for ordinal := 2; ; ordinal++ {
		reservationKey = ForeignKeyNameKey(candidate, targetPlatform)
		if _, conflict := allocated[reservationKey]; !conflict {
			allocated[reservationKey] = struct{}{}
			return candidate
		}
		candidate = identifierWithSuffix(base, suffix+fmt.Sprintf("_%d", ordinal), targetPlatform)
	}
}

// ForeignKeyNameKey folds a name when the dialect compares foreign key
// names without regard to case.
func ForeignKeyNameKey(name, targetPlatform string) string {
	if describe(targetPlatform).preparation.ForeignKeyNamesFoldCase {
		return strings.ToLower(name)
	}
	return name
}

func generatedForeignKeyName(base, identity, targetPlatform string) string {
	if foreignKeyNameFits(base, targetPlatform) {
		return base
	}
	return identifierWithSuffix(base, foreignKeyNameHashSuffix(base, identity), targetPlatform)
}

func foreignKeyNameHashSuffix(base, identity string) string {
	digest := sha256.Sum256([]byte(base + "\x00" + identity))
	return fmt.Sprintf("_%x", digest[:4])
}

// foreignKeyNameFits reports whether name is within targetPlatform's
// identifier limit (descriptor.Dialect.IdentifierLimit), counted in the unit
// the limit states. A dialect with no stated limit takes every name.
func foreignKeyNameFits(name, targetPlatform string) bool {
	limit := describe(targetPlatform).identifiers
	switch limit.Unit {
	case "bytes":
		return len(name) <= limit.Max
	case "characters":
		return len([]rune(name)) <= limit.Max
	default:
		return true
	}
}

// identifierWithSuffix appends suffix to base, truncating base so the
// result is within targetPlatform's identifier limit.
func identifierWithSuffix(base, suffix, targetPlatform string) string {
	limit := describe(targetPlatform).identifiers
	switch limit.Unit {
	case "bytes":
		return truncateIdentifierBytes(base, limit.Max-len(suffix)) + suffix
	case "characters":
		return truncateIdentifierCharacters(base, limit.Max-len([]rune(suffix))) + suffix
	default:
		return base + suffix
	}
}

func truncateIdentifierBytes(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	end := 0
	for index := range value {
		if index > maxBytes {
			break
		}
		end = index
	}
	return value[:end]
}

func truncateIdentifierCharacters(value string, maxCharacters int) string {
	runes := []rune(value)
	if len(runes) <= maxCharacters {
		return value
	}
	return string(runes[:maxCharacters])
}
