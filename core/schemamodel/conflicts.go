package schemamodel

import (
	"fmt"
	"path"
	"reflect"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/dialectscope"
	"ptah.run/internal/tableref"
)

const ambiguousTableScope = "\x00"

// tableScopeResolver resolves source-specific Go struct associations to stable
// database table identities. Composite sources can describe the same table
// through different struct names, so conflict detection must compare the
// resolved table name rather than parser provenance.
type tableScopeResolver struct {
	byStruct    map[string]string
	byPlainName map[string]string
	byQualified map[string]string
}

func newTableScopeResolver(tables []Table) tableScopeResolver {
	resolver := tableScopeResolver{
		byStruct:    make(map[string]string, len(tables)),
		byPlainName: make(map[string]string, len(tables)),
		byQualified: make(map[string]string, len(tables)),
	}
	for _, table := range tables {
		qualifiedName := table.QualifiedName()
		addTableScope(resolver.byStruct, table.StructName, qualifiedName)
		addTableScope(resolver.byPlainName, table.Name, qualifiedName)
		resolver.byQualified[qualifiedName] = qualifiedName
	}
	return resolver
}

func addTableScope(scopes map[string]string, key, qualifiedName string) {
	key = strings.TrimSpace(key)
	if key == "" {
		return
	}
	if previous, exists := scopes[key]; exists && previous != qualifiedName {
		scopes[key] = ambiguousTableScope
		return
	}
	scopes[key] = qualifiedName
}

func (r tableScopeResolver) resolve(structName, explicitTable string) string {
	structName = strings.TrimSpace(structName)
	explicitTable = strings.TrimSpace(explicitTable)
	if explicitTable == "" {
		return resolvedTableScope(r.byStruct, structName, structName)
	}
	if qualifiedName, exists := r.byQualified[explicitTable]; exists {
		return qualifiedName
	}
	explicitRef, ok := tableref.Parse(explicitTable)
	if !ok || explicitRef.Qualified {
		return explicitTable
	}
	if qualifiedName := resolvedTableScope(r.byStruct, structName, ""); qualifiedName != "" {
		tableRef, valid := tableref.Parse(qualifiedName)
		if valid && explicitRef.Name == tableRef.Name {
			return qualifiedName
		}
	}
	return resolvedTableScope(r.byPlainName, explicitRef.Name, explicitTable)
}

func resolvedTableScope(scopes map[string]string, key, fallback string) string {
	scope, exists := scopes[key]
	if !exists || scope == ambiguousTableScope {
		return fallback
	}
	return scope
}

// reconcileTableOwners maps source-local Go struct names onto one stable owner
// per database table before sources are flattened. Two packages may both use a
// type named User for different schema-qualified tables, while different source
// formats may use different parser names for the same table. Retaining the raw
// names after flattening would either merge unrelated columns or detach columns
// from the deduplicated table.
func reconcileTableOwners(sources []*Database) error {
	owners := compositeTableOwners(sources)
	embeddings := make(map[embeddingGroup][]EmbeddedField)
	for sourceIndex, source := range sources {
		sourceTables, err := sourceTableIdentities(source)
		if err != nil {
			return err
		}
		if err := validateSourceEmbeddings(source, sourceTables, embeddings); err != nil {
			return err
		}
		sourceScope := ""
		if len(sources) > 1 {
			sourceScope = fmt.Sprintf("composite-source-%d", sourceIndex)
		}
		rebindTableOwners(
			source,
			sourceTables,
			owners,
			sourceScope,
		)
	}
	return nil
}

func compositeTableOwners(sources []*Database) map[string]string {
	owners := make(map[string]string)
	tablesByStruct := make(map[string]map[string]struct{})
	for _, source := range sources {
		for _, table := range source.Tables {
			qualifiedName := table.QualifiedName()
			if _, exists := owners[qualifiedName]; !exists {
				owner := strings.TrimSpace(table.StructName)
				if owner == "" {
					owner = qualifiedName
				}
				owners[qualifiedName] = owner
			}
			structName := strings.TrimSpace(table.StructName)
			if structName == "" {
				continue
			}
			if tablesByStruct[structName] == nil {
				tablesByStruct[structName] = make(map[string]struct{})
			}
			tablesByStruct[structName][qualifiedName] = struct{}{}
		}
	}

	for _, tableNames := range tablesByStruct {
		if len(tableNames) < 2 {
			continue
		}
		for tableName := range tableNames {
			owners[tableName] = tableName
		}
	}
	return owners
}

func sourceTableIdentities(source *Database) (map[string]string, error) {
	identities := make(map[string]string, len(source.Tables))
	unnamedOwner := slices.ContainsFunc(source.Fields, func(field Field) bool { return field.StructName == "" }) ||
		slices.ContainsFunc(source.EmbeddedFields, func(field EmbeddedField) bool { return field.StructName == "" })
	for _, table := range source.Tables {
		structName := strings.TrimSpace(table.StructName)
		if structName == "" && !unnamedOwner {
			continue
		}
		qualifiedName := table.QualifiedName()
		if previous, exists := identities[structName]; exists && previous != qualifiedName {
			return nil, fmt.Errorf(
				"ambiguous Go struct %q maps to both table %q and table %q within one schema source",
				structName,
				previous,
				qualifiedName,
			)
		}
		identities[structName] = qualifiedName
	}
	return identities, nil
}

func rebindTableOwners(
	source *Database,
	sourceTables,
	owners map[string]string,
	sourceScope string,
) {
	helperTypes := sourceHelperTypes(source, sourceTables)
	viewOwners := scopedViewOwners(source, sourceScope, helperTypes)
	ownerFor := func(structName string) (string, bool) {
		tableName, exists := sourceTables[structName]
		if !exists {
			return structName, false
		}
		return owners[tableName], true
	}

	for index := range source.Tables {
		source.Tables[index].StructName, _ = ownerFor(source.Tables[index].StructName)
	}
	for index := range source.Fields {
		field := &source.Fields[index]
		owner, tableOwned := ownerFor(field.StructName)
		if tableOwned {
			field.StructName = owner
			continue
		}
		field.StructName = scopeHelperType(sourceScope, field.StructName, helperTypes)
	}
	for i := range source.Indexes {
		index := &source.Indexes[i]
		owner, tableOwned := ownerFor(index.StructName)
		if viewOwner, exists := viewOwners[index.StructName]; !tableOwned && exists {
			owner = viewOwner
		}
		index.StructName = owner
	}
	for index := range source.Constraints {
		source.Constraints[index].StructName, _ = ownerFor(source.Constraints[index].StructName)
	}
	for index := range source.EmbeddedFields {
		field := &source.EmbeddedFields[index]
		embeddedOwner, embeddedTableOwned := ownerFor(field.EmbeddedTypeName)
		if embeddedTableOwned {
			field.EmbeddedTypeName = embeddedOwner
		} else {
			field.EmbeddedTypeName = scopeHelperType(
				sourceScope,
				field.EmbeddedTypeName,
				helperTypes,
			)
		}
		owner, tableOwned := ownerFor(field.StructName)
		if tableOwned {
			field.StructName = owner
			continue
		}
		field.StructName = scopeHelperType(sourceScope, field.StructName, helperTypes)
	}
	for index := range source.Triggers {
		source.Triggers[index].StructName, _ = ownerFor(source.Triggers[index].StructName)
	}
	for index := range source.RLSPolicies {
		source.RLSPolicies[index].StructName, _ = ownerFor(source.RLSPolicies[index].StructName)
	}
	for index := range source.RLSEnabledTables {
		source.RLSEnabledTables[index].StructName, _ = ownerFor(source.RLSEnabledTables[index].StructName)
	}
	for index := range source.Grants {
		source.Grants[index].StructName, _ = ownerFor(source.Grants[index].StructName)
	}
	for index := range source.ManagedData {
		data := &source.ManagedData[index]
		owner, tableOwned := ownerFor(data.StructName)
		if !tableOwned {
			owner = scopeHelperType(sourceScope, owner, helperTypes)
		}
		data.StructName = owner
	}
}

// scopedViewOwners keeps a view's annotation carrier beside its fields and
// implicit indexes when a composite source isolates source-local Go types.
func scopedViewOwners(source *Database, sourceScope string, helperTypes map[string]struct{}) map[string]string {
	owners := make(map[string]string)
	scope := func(structName *string) {
		owner := scopeHelperType(sourceScope, *structName, helperTypes)
		if owner != *structName {
			owners[*structName] = owner
			*structName = owner
		}
	}
	for i := range source.Views {
		scope(&source.Views[i].StructName)
	}
	for i := range source.MaterializedViews {
		scope(&source.MaterializedViews[i].StructName)
	}
	return owners
}

func sourceHelperTypes(source *Database, sourceTables map[string]string) map[string]struct{} {
	helpers := make(map[string]struct{})
	for _, field := range source.Fields {
		if _, tableOwned := sourceTables[field.StructName]; !tableOwned {
			helpers[field.StructName] = struct{}{}
		}
	}
	for _, field := range source.EmbeddedFields {
		if _, tableOwned := sourceTables[field.StructName]; !tableOwned {
			helpers[field.StructName] = struct{}{}
		}
	}
	return helpers
}

func scopeHelperType(
	sourceScope,
	structName string,
	helperTypes map[string]struct{},
) string {
	if _, exists := helperTypes[structName]; exists {
		return scopedGoTypeIdentity(sourceScope, unscopedGoTypeIdentity(structName))
	}
	return structName
}

func scopedGoTypeIdentity(scope, name string) string {
	if scope == "" {
		return name
	}
	return scope + "\x00" + name
}

func unscopedGoTypeIdentity(name string) string {
	_, unscoped, found := strings.Cut(name, "\x00")
	if found {
		return unscoped
	}
	return name
}

func isCompositeHelperType(name string) bool {
	return strings.Contains(name, "\x00")
}

func validateDuplicateSchemaObjectDefinitions(r *Database) error {
	validator := compositeDefinitionValidator{
		database: r,
		resolver: newTableScopeResolver(r.Tables),
	}
	validations := []func() error{
		validator.schemas,
		validator.tables,
		validator.fields,
		validator.indexes,
		validator.constraints,
		func() error { return ValidateEnumDefinitions(validator.database.Enums) },
		validator.embeddedFields,
		validator.functions,
		validator.sequences,
		validator.views,
		validator.materializedViews,
		validator.triggers,
		validator.rlsPolicies,
		validator.rlsEnabledTables,
		validator.roles,
		validator.managedData,
		func() error { return ValidateRevokedGrants(r) },
		func() error { return ValidateDeniedGrants(r) },
	}
	for _, validate := range validations {
		if err := validate(); err != nil {
			return err
		}
	}
	return nil
}

type compositeDefinitionValidator struct {
	database *Database
	resolver tableScopeResolver
}

func (v compositeDefinitionValidator) schemas() error {
	return validateNamedDefinitions(
		v.database.Schemas,
		func(schema Schema) string { return schema.Name },
		func(schema Schema) Schema { return schema },
		func(schema Schema, _ string) error {
			return fmt.Errorf("conflicting schema %q definitions", schema.Name)
		},
	)
}

func (v compositeDefinitionValidator) tables() error {
	return validateNamedDefinitions(
		v.database.Tables,
		func(table Table) string { return table.QualifiedName() },
		canonicalTableDefinition,
		func(_ Table, key string) error {
			return fmt.Errorf("conflicting table %q definitions", key)
		},
	)
}

func (v compositeDefinitionValidator) fields() error {
	return validateNamedDefinitions(
		v.database.Fields,
		func(field Field) string {
			return v.resolver.resolve(field.StructName, "") + "." + field.Name
		},
		canonicalFieldDefinition,
		func(field Field, _ string) error {
			scope := unscopedGoTypeIdentity(v.resolver.resolve(field.StructName, ""))
			return fmt.Errorf("conflicting field %q definitions on table %q", field.Name, scope)
		},
	)
}

func (v compositeDefinitionValidator) indexes() error {
	return validateNamedDefinitions(
		v.database.Indexes,
		func(index Index) string {
			return v.resolver.resolve(index.StructName, index.TableName) + "." + index.Name
		},
		canonicalIndexDefinition,
		func(index Index, _ string) error {
			scope := v.resolver.resolve(index.StructName, index.TableName)
			return fmt.Errorf("conflicting index %q definitions on table %q", index.Name, scope)
		},
	)
}

func (v compositeDefinitionValidator) constraints() error {
	return validateNamedDefinitions(
		v.database.Constraints,
		func(constraint Constraint) string {
			scope := v.resolver.resolve(constraint.StructName, constraint.Table)
			return constraintIdentity(scope, constraint)
		},
		canonicalConstraintDefinition,
		func(constraint Constraint, _ string) error {
			scope := v.resolver.resolve(constraint.StructName, constraint.Table)
			return fmt.Errorf("conflicting constraint %q definitions in scope %q", constraint.Name, scope)
		},
	)
}

// ValidateEnumDefinitions checks for different definitions of one
// schema-qualified enum before its duplicate declarations are collapsed.
func ValidateEnumDefinitions(enums []Enum) error {
	return validateNamedDefinitions(
		enums,
		Enum.QualifiedName,
		func(enum Enum) Enum {
			enum.Name, enum.Schema = enum.QualifiedName(), ""
			return enum
		},
		func(_ Enum, name string) error {
			return fmt.Errorf("conflicting enum %q definitions", name)
		},
	)
}

func (v compositeDefinitionValidator) embeddedFields() error {
	return validateNamedDefinitions(
		v.database.EmbeddedFields,
		func(field EmbeddedField) string {
			return embeddingIdentity(v.resolver.resolve(field.StructName, ""), field)
		},
		canonicalEmbeddedFieldDefinition,
		func(field EmbeddedField, _ string) error {
			scope := unscopedGoTypeIdentity(v.resolver.resolve(field.StructName, ""))
			return fmt.Errorf(
				"conflicting embedded field %q definitions on table %q",
				unscopedGoTypeIdentity(field.EmbeddedTypeName),
				scope,
			)
		},
	)
}

// functions refuses two declarations of one routine that differ.
//
// The sources are merged before a target is chosen, so what an omitted
// language or security mode means is not known here; see
// [withStatedAttributes] for how an omitted value meets a stated one. Two
// stated values that differ always conflict.
func (v compositeDefinitionValidator) functions() error {
	seen := make(map[routineIdentity]Function, len(v.database.Functions))
	for _, function := range v.database.Functions {
		identity := routineIdentityOf(function)
		canonical := canonicalFunctionDefinition(function)
		if previous, exists := seen[identity]; exists {
			previous, canonical = withStatedAttributes(previous, canonical)
			if !equivalentDefinitions(previous, canonical) {
				return fmt.Errorf("conflicting %s %q definitions", identity.kind(), identity.signature())
			}
		}
		seen[identity] = canonical
	}
	return nil
}

// withStatedAttributes gives each of two declarations of one routine what the
// other states where it states nothing, so they compare on what they both say.
//
// A routine that declares no language is in its target's, and the language
// decides only how the body is read: a stated one is taken, and on PostgreSQL
// an omitted language and an explicit plpgsql are one routine.
//
// A routine that states no security mode runs with its caller's rights on
// PostgreSQL and SQL Server and with its definer's on MySQL, MariaDB and
// Oracle. An omitted mode takes a stated INVOKER, the narrower of the two. It
// does not take a stated DEFINER: that would give the routine its definer's
// rights on a target where the declaration that says nothing means its
// caller's, and nothing would report it. So an omitted mode and a stated
// DEFINER conflict, and the author states the mode on both.
func withStatedAttributes(left, right Function) (filledLeft, filledRight Function) {
	left.Language, right.Language = withStated(left.Language, right.Language)
	if !strings.EqualFold(left.Security, "DEFINER") && !strings.EqualFold(right.Security, "DEFINER") {
		left.Security, right.Security = withStated(left.Security, right.Security)
	}
	return left, right
}

// withStated gives an empty value of the two the other's.
func withStated(left, right string) (filledLeft, filledRight string) {
	switch {
	case left == "":
		left = right
	case right == "":
		right = left
	}
	return left, right
}

func (v compositeDefinitionValidator) sequences() error {
	return validateNamedDefinitions(
		v.database.Sequences,
		func(sequence Sequence) string { return sequence.QualifiedName() },
		canonicalSequenceDefinition,
		func(_ Sequence, key string) error {
			return fmt.Errorf("conflicting sequence %q definitions", key)
		},
	)
}

func (v compositeDefinitionValidator) views() error {
	return validateNamedDefinitions(
		v.database.Views,
		func(view View) string { return view.Name },
		canonicalViewDefinition,
		func(view View, _ string) error {
			return fmt.Errorf("conflicting view %q definitions", view.Name)
		},
	)
}

func (v compositeDefinitionValidator) materializedViews() error {
	return validateNamedDefinitions(
		v.database.MaterializedViews,
		func(view MaterializedView) string { return view.Name },
		canonicalMaterializedViewDefinition,
		func(view MaterializedView, _ string) error {
			return fmt.Errorf("conflicting materialized view %q definitions", view.Name)
		},
	)
}

func (v compositeDefinitionValidator) triggers() error {
	return validateNamedDefinitions(
		v.database.Triggers,
		func(trigger Trigger) string {
			return v.resolver.resolve(trigger.StructName, trigger.Table) + "." + trigger.Name
		},
		canonicalTriggerDefinition,
		func(trigger Trigger, _ string) error {
			scope := v.resolver.resolve(trigger.StructName, trigger.Table)
			return fmt.Errorf("conflicting trigger %q definitions on table %q", trigger.Name, scope)
		},
	)
}

func (v compositeDefinitionValidator) rlsPolicies() error {
	return validateNamedDefinitions(
		v.database.RLSPolicies,
		func(policy RLSPolicy) string {
			return v.resolver.resolve(policy.StructName, policy.Table) + "." + policy.Name
		},
		canonicalRLSPolicyDefinition,
		func(policy RLSPolicy, _ string) error {
			scope := v.resolver.resolve(policy.StructName, policy.Table)
			return fmt.Errorf("conflicting RLS policy %q definitions on table %q", policy.Name, scope)
		},
	)
}

func (v compositeDefinitionValidator) rlsEnabledTables() error {
	return validateNamedDefinitions(
		v.database.RLSEnabledTables,
		func(enabled RLSEnabledTable) string {
			return v.resolver.resolve(enabled.StructName, enabled.Table)
		},
		canonicalRLSEnabledTableDefinition,
		func(enabled RLSEnabledTable, _ string) error {
			scope := v.resolver.resolve(enabled.StructName, enabled.Table)
			return fmt.Errorf("conflicting RLS enablement definitions on table %q", scope)
		},
	)
}

func (v compositeDefinitionValidator) roles() error {
	return ValidateRoles(v.database)
}

// ValidateRoles refuses two declarations of one role that disagree on any
// attribute or on any facet, such as the settings a PostgreSQL role logs in
// with. Declarations that agree are one role, and [Finalize] keeps one of
// them. The Go struct a declaration is attached to is not an attribute, so
// two structs may declare one role; Dialects, the targets a declaration is
// scoped to, is an attribute and is compared.
//
// Declarations are compared whole, never merged attribute by attribute: a
// flag a declaration leaves false cannot be told apart from one it declares
// false. So a declaration that omits settings the other names disagrees with
// it, and a role declared in two places names its settings in both.
//
// Each declaration is compared with the first of its name, in the order of
// db.Roles, and the error is for the first declaration that disagrees. It
// names the role, and the two structs that declare it where both
// declarations record one. [Merge] runs it; a loader that builds a Database
// from a source in which one role can be written twice runs it before
// [Finalize], which folds declarations of one name into the first without
// comparing them. A nil db is valid.
func ValidateRoles(db *Database) error {
	if db == nil {
		return nil
	}
	first := make(map[string]Role, len(db.Roles))
	for _, role := range db.Roles {
		previous, seen := first[role.Name]
		if !seen {
			first[role.Name] = role
			continue
		}
		if !equivalentDefinitions(canonicalRoleDefinition(previous), canonicalRoleDefinition(role)) {
			return fmt.Errorf("conflicting role %q definitions%s", role.Name, declaringStructs(previous, role))
		}
	}
	return nil
}

// declaringStructs names the two structs that declare a role, or nothing where
// a declaration records none or both name one struct.
func declaringStructs(first, second Role) string {
	left, right := unscopedGoTypeIdentity(first.StructName), unscopedGoTypeIdentity(second.StructName)
	if left == "" || right == "" || left == right {
		return ""
	}
	return fmt.Sprintf(" on structs %s and %s", left, right)
}

func (v compositeDefinitionValidator) managedData() error {
	return validateNamedDefinitions(
		v.database.ManagedData,
		managedDataSourceIdentity,
		canonicalManagedDataDefinition,
		func(data ManagedData, _ string) error {
			return fmt.Errorf(
				"conflicting managed data key definitions for file %q on table %q",
				path.Join(data.SourceDir, data.File),
				QualifyTableName(data.Schema, data.Table),
			)
		},
	)
}

func validateNamedDefinitions[T any, K comparable](
	definitions []T,
	identity func(T) K,
	canonicalize func(T) T,
	conflict func(T, K) error,
) error {
	seen := make(map[K]T, len(definitions))
	for _, definition := range definitions {
		key := identity(definition)
		canonical := canonicalize(definition)
		if previous, exists := seen[key]; exists && !equivalentDefinitions(previous, canonical) {
			return conflict(definition, key)
		}
		seen[key] = canonical
	}
	return nil
}

func equivalentDefinitions[T any](left, right T) bool {
	return equivalentDefinitionValues(reflect.ValueOf(left), reflect.ValueOf(right))
}

func equivalentDefinitionValues(left, right reflect.Value) bool {
	if !left.IsValid() || !right.IsValid() {
		return left.IsValid() == right.IsValid()
	}
	if left.Type() != right.Type() {
		return false
	}
	switch left.Kind() {
	case reflect.Interface, reflect.Pointer:
		return equivalentIndirectDefinitionValues(left, right)
	case reflect.Slice, reflect.Array:
		return equivalentSequenceDefinitionValues(left, right)
	case reflect.Map:
		return equivalentMapDefinitionValues(left, right)
	case reflect.Struct:
		return equivalentStructDefinitionValues(left, right)
	case reflect.Bool:
		return left.Bool() == right.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return left.Int() == right.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return left.Uint() == right.Uint()
	case reflect.Float32, reflect.Float64:
		return left.Float() == right.Float()
	case reflect.Complex64, reflect.Complex128:
		return left.Complex() == right.Complex()
	case reflect.String:
		return left.String() == right.String()
	case reflect.Chan, reflect.UnsafePointer:
		return left.Pointer() == right.Pointer()
	case reflect.Func:
		return left.IsNil() && right.IsNil()
	}
	return false
}

func equivalentIndirectDefinitionValues(left, right reflect.Value) bool {
	if left.IsNil() || right.IsNil() {
		return left.IsNil() == right.IsNil()
	}
	return equivalentDefinitionValues(left.Elem(), right.Elem())
}

func equivalentSequenceDefinitionValues(left, right reflect.Value) bool {
	if left.Len() != right.Len() {
		return false
	}
	for index := range left.Len() {
		if !equivalentDefinitionValues(left.Index(index), right.Index(index)) {
			return false
		}
	}
	return true
}

func equivalentMapDefinitionValues(left, right reflect.Value) bool {
	if left.Len() != right.Len() {
		return false
	}
	for _, key := range left.MapKeys() {
		rightValue := right.MapIndex(key)
		if !rightValue.IsValid() || !equivalentDefinitionValues(left.MapIndex(key), rightValue) {
			return false
		}
	}
	return true
}

func equivalentStructDefinitionValues(left, right reflect.Value) bool {
	for index := range left.NumField() {
		if !equivalentDefinitionValues(left.Field(index), right.Field(index)) {
			return false
		}
	}
	return true
}

func canonicalTableDefinition(table Table) Table {
	table.StructName = ""
	return table
}

func canonicalFieldDefinition(field Field) Field {
	field.StructName = ""
	field.FieldName = ""
	return field
}

func canonicalIndexDefinition(index Index) Index {
	index.StructName = ""
	index.TableName = ""
	return index
}

func canonicalConstraintDefinition(constraint Constraint) Constraint {
	constraint.StructName = ""
	constraint.Table = ""
	constraint.ForeignColumns = append([]string(nil), constraint.ForeignColumnsOrDefault()...)
	constraint.ForeignColumn = ""
	return constraint
}

func canonicalEmbeddedFieldDefinition(field EmbeddedField) EmbeddedField {
	field.StructName = ""
	return field
}

func canonicalFunctionDefinition(function Function) Function {
	function.StructName = ""
	function.Canonicalize()
	return function
}

func canonicalSequenceDefinition(sequence Sequence) Sequence {
	sequence.StructName = ""
	sequence.Canonicalize()
	return sequence
}

func canonicalViewDefinition(view View) View {
	view.StructName = ""
	return view
}

func canonicalMaterializedViewDefinition(view MaterializedView) MaterializedView {
	view.StructName = ""
	return view
}

func canonicalTriggerDefinition(trigger Trigger) Trigger {
	trigger.StructName = ""
	trigger.Table = ""
	trigger.Canonicalize()
	return trigger
}

func canonicalRLSPolicyDefinition(policy RLSPolicy) RLSPolicy {
	policy.StructName = ""
	policy.Table = ""
	return policy
}

func canonicalRLSEnabledTableDefinition(enabled RLSEnabledTable) RLSEnabledTable {
	enabled.StructName = ""
	enabled.Table = ""
	return enabled
}

func canonicalRoleDefinition(role Role) Role {
	role.StructName = ""
	return role
}

func canonicalManagedDataDefinition(data ManagedData) ManagedData {
	data.StructName = ""
	data.Table = strings.TrimSpace(data.Table)
	data.SourceDir = strings.TrimSpace(data.SourceDir)
	data.File = strings.TrimSpace(data.File)
	data.Keys = append([]string(nil), data.Keys...)
	return data
}

func managedDataSourceIdentity(data ManagedData) string {
	return strings.Join([]string{
		data.Schema,
		strings.TrimSpace(data.Table),
		strings.TrimSpace(data.SourceDir),
		strings.TrimSpace(data.File),
	}, "\x00")
}

func managedDataDefinitionIdentity(data ManagedData) string {
	return managedDataSourceIdentity(data) + "\x00" + strings.Join(data.Keys, "\x00")
}

// ValidateRevokedGrants refuses a privilege db both grants and revokes to one
// role on one object for a dialect both declarations reach.
//
// A declarative source has no statement order, so neither declaration can win
// the way a later statement of a SQL script does, and keeping either one would
// drop the other without a word. A grant spelling ALL contradicts a revoke of
// any privilege on its object. A revoke of ALL does not contradict a grant of
// one privilege on the same object: the pair says the role holds that
// privilege and nothing else there, which is what REVOKE ALL followed by the
// GRANT leaves in a SQL script. Targets are compared by [Grant.SameTarget]
// after the table names are resolved, which [Merge] does before it calls this.
func ValidateRevokedGrants(db *Database) error {
	if db == nil {
		return nil
	}
	for _, declared := range db.RevokedGrants {
		// Compared as canonicalized, so ALL PRIVILEGES and a lower-case
		// spelling meet the keyword. The copy leaves db as it was.
		declared.Canonicalize()
		for _, revoked := range declared.ByColumn() {
			if err := contradictedRevoke(revoked, db.Grants); err != nil {
				return err
			}
		}
	}
	return nil
}

// ValidateDeniedGrants refuses a denied privilege db also grants or revokes to
// one grantee on one object for a dialect both declarations reach, a denied
// grant that names no privilege, and one that carries WITH GRANT OPTION.
//
// On the server a GRANT, a DENY and a REVOKE of one privilege replace each
// other, so a declarative source, which has no statement order, cannot say
// both. A grant spelling ALL contradicts a denied privilege on its object. A
// revoke of ALL does not: the pair says the grantee holds nothing there and is
// denied the one privilege, which REVOKE ALL followed by the DENY leaves in a
// SQL script. Targets are compared by [Grant.SameTarget] after the table names
// are resolved, as [ValidateRevokedGrants] compares them.
func ValidateDeniedGrants(db *Database) error {
	if db == nil {
		return nil
	}
	for _, declared := range db.DeniedGrants {
		declared.Canonicalize()
		if len(declared.Privileges) == 0 {
			return fmt.Errorf("a DENY to %q on %s names no privilege", declared.Role, declared.TargetKey())
		}
		if declared.WithOption {
			return fmt.Errorf("a DENY to %q on %s carries WITH GRANT OPTION, which a DENY has not",
				declared.Role, declared.TargetKey())
		}
		for _, denied := range declared.ByColumn() {
			if err := deniedUnderTheTable(denied, db); err != nil {
				return err
			}
			for _, other := range []struct {
				verbs    string
				declared declaredPrivileges
			}{
				{"denied and granted to", declaredPrivileges{grants: db.Grants, all: true}},
				{"denied to and revoked from", declaredPrivileges{grants: db.RevokedGrants}},
			} {
				if privilege, clash := other.declared.name(denied); clash {
					return fmt.Errorf("%s on %s is both %s %q; declare one or the other",
						privilege, denied.TargetKey(), other.verbs, denied.Role)
				}
			}
		}
	}
	return nil
}

// deniedUnderTheTable refuses a DENY on a column of a privilege the schema
// denies on the whole table to the same grantee.
//
// Measured on SQL Server 2025, a DENY on a column under a DENY on its table
// adds no row, so the comparison would plan the column DENY on every run. A
// DENY on a column under a GRANT on the table adds a row, and the read
// reports both, so the two are declared together.
func deniedUnderTheTable(denied Grant, db *Database) error {
	if len(denied.Columns) == 0 {
		return nil
	}
	table := Grant{Role: denied.Role, OnTable: denied.OnTable, Privileges: denied.Privileges, Dialects: denied.Dialects}
	if privilege, clash := (declaredPrivileges{grants: db.DeniedGrants}).name(table); clash {
		return fmt.Errorf("%s on %s is denied to %q on the whole table, so a DENY on column %s adds nothing; "+
			"declare one or the other", privilege, denied.OnTable, denied.Role, denied.Columns[0])
	}
	return nil
}

// declaredPrivileges is a list of declarations, and whether a declaration of
// ALL in it counts as naming every privilege.
type declaredPrivileges struct {
	grants []Grant
	all    bool
}

// name reports the privilege of denied, a denied grant of one column or of the
// whole object, that one of the declarations also names for the same grantee
// on the same target.
func (d declaredPrivileges) name(denied Grant) (string, bool) {
	grants, all := d.grants, d.all
	for _, declared := range grants {
		declared.Canonicalize()
		for _, grant := range declared.ByColumn() {
			if grant.Role != denied.Role || !grant.SameTarget(denied) || !dialectScopesOverlap(grant.Dialects, denied.Dialects) {
				continue
			}
			for _, privilege := range denied.Privileges {
				if slices.Contains(grant.Privileges, privilege) || (all && slices.Contains(grant.Privileges, "ALL")) {
					return privilege, true
				}
			}
		}
	}
	return "", false
}

// contradictedRevoke reports a grant of a privilege revoked names, column by
// column. A table privilege also contradicts a revoke of the same privilege on
// one of its columns, which PostgreSQL cannot take out of it; a column grant
// does not contradict a revoke of the table privilege, which leaves the column
// privilege to be granted after it.
func contradictedRevoke(revoked Grant, grants []Grant) error {
	target := revoked.TargetKey()
	tableTarget := Grant{OnTable: revoked.OnTable}
	for _, declared := range grants {
		declared.Canonicalize()
		for _, grant := range declared.ByColumn() {
			if grant.Role != revoked.Role || !dialectScopesOverlap(grant.Dialects, revoked.Dialects) {
				continue
			}
			if !grant.SameTarget(revoked) && (len(revoked.Columns) == 0 || !grant.SameTarget(tableTarget) || revoked.OnTable == "") {
				continue
			}
			for _, privilege := range revoked.Privileges {
				if slices.Contains(grant.Privileges, privilege) || slices.Contains(grant.Privileges, "ALL") {
					return fmt.Errorf("%s on %s is both granted to and revoked from %q; declare one or the other",
						privilege, target, revoked.Role)
				}
			}
		}
	}
	return nil
}

// ValidateGrantOptionConsistency refuses two grants for the same role and
// object that disagree on WithOption, for a target where
// [platform.GrantOptionIsPerObject] says the grant option belongs to the
// grantee at the whole object rather than to one privilege.
//
// There, one declaration's WITH GRANT OPTION and another's plain grant on the
// same object cannot both hold: GRANT ... WITH GRANT OPTION makes every
// privilege already granted on the object grantable too, and only REVOKE
// GRANT OPTION takes it back -- from the whole object, not from the privilege
// that asked to keep it. A plan built from both declarations does not
// converge: it alternates between granting the option back, for the one that
// wants it, and revoking it, for the one that does not, forever. Refusing the
// pair here is cheaper than discovering the loop live.
//
// Column-scoped grants are compared at the table they scope, not at their own
// column: MySQL and MariaDB have no per-column grant option to disagree on
// (mysql.columns_priv carries no Grant_priv of its own), so a table-wide
// option and a column grant on the same table share the one bit the table row
// holds. A grant scoped away from dialect by [Grant.Dialects] never reaches
// this target at all, and is left out rather than flagged for a conflict it
// can never actually have.
func ValidateGrantOptionConsistency(db *Database, dialect string) error {
	if db == nil || !platform.GrantOptionIsPerObject(dialect) {
		return nil
	}
	type objectKey struct {
		role   string
		target string
	}
	var order []objectKey
	seenKeys := make(map[objectKey]bool)
	withOption := make(map[objectKey]Grant)
	withoutOption := make(map[objectKey]Grant)
	for _, grant := range db.Grants {
		if !dialectscope.Includes(grant.Dialects, dialect) {
			continue
		}
		key := objectKey{role: grant.Role, target: grantObjectIdentity(grant)}
		if !seenKeys[key] {
			seenKeys[key] = true
			order = append(order, key)
		}
		bucket := withoutOption
		if grant.WithOption {
			bucket = withOption
		}
		if _, seen := bucket[key]; !seen {
			bucket[key] = grant
		}
	}
	for _, key := range order {
		with, hasWith := withOption[key]
		without, hasWithout := withoutOption[key]
		if !hasWith || !hasWithout {
			continue
		}
		return fmt.Errorf(
			"%w: role %q is granted %s on %s WITH GRANT OPTION and %s on the same object without it; "+
				"%s keeps the grant option at the whole object, not at one privilege, so the two "+
				"declarations can never both hold -- declare WITH GRANT OPTION for every grant on this "+
				"object, or for none of them",
			ptaherr.ErrInvalidSchemaDiff, key.role, strings.Join(with.Privileges, ", "), key.target,
			strings.Join(without.Privileges, ", "), strings.ToUpper(platform.NormalizeDialect(dialect)),
		)
	}
	return nil
}

// ValidateGrantColumnSpellings refuses grants that name one column of one
// object for one role in two spellings the target takes for the same column,
// and a revoke that takes back, under another spelling, a privilege a grant
// gives on that column, for a target where [platform.GrantOptionIsPerObject]
// holds: MySQL and MariaDB.
//
// Both compare column names without case, and so does the server's in-memory
// copy of the column privileges, but mysql.columns_priv keeps one row per
// spelling. Measured on MySQL 8.4.13 and 26.10.0 and MariaDB 11.8.9 and
// 12.3.3: after `GRANT SELECT (Name) ON t TO r` and `GRANT UPDATE (name) ON t
// TO r`, `REVOKE SELECT (Name) ON t FROM r` leaves a user holding r able to
// read the column and unable to update it. A declaration that grants the
// column under two spellings asks for exactly that pair, so it is refused
// before anything is compared.
//
// A grant of `SELECT (Name)` beside a revoke of `SELECT (name)` is one
// privilege both granted and revoked. Spelled alike, the statement reader
// folds the two, the later one winning; spelled apart, both reach the
// comparison, and the grant keeps a held `SELECT (Name)`: measured on MySQL
// 8.4.13 and 26.10.0 and MariaDB 11.8.9 and 12.3.3, the plan is empty and a
// user holding the role reads the column. A revoke of another privilege on
// the column, or two revokes, never contradict: a revoke takes a privilege
// under every spelling. Grants and revokes for two roles, or on two objects,
// do not meet: the server keeps the column privileges of each grantee and
// object apart.
func ValidateGrantColumnSpellings(db *Database, dialect string) error {
	if db == nil || !platform.GrantOptionIsPerObject(dialect) {
		return nil
	}
	semantics := identifier.ForDialect(dialect)
	type columnKey struct {
		role, target, column string
	}
	keyOf := func(grant Grant, column string) columnKey {
		return columnKey{
			role: grant.Role, target: grantObjectIdentity(grant),
			column: semantics.ColumnIdentityKey(column),
		}
	}
	spelled := make(map[columnKey]string)
	granted := make(map[columnKey][]string)
	for _, grant := range db.Grants {
		if !dialectscope.Includes(grant.Dialects, dialect) {
			continue
		}
		for _, column := range grant.Columns {
			column = strings.TrimSpace(column)
			key := keyOf(grant, column)
			granted[key] = append(granted[key], grant.Privileges...)
			previous, seen := spelled[key]
			if !seen {
				spelled[key] = column
				continue
			}
			if previous == column {
				continue
			}
			return fmt.Errorf(
				"%w: role %q is granted privileges on one column of %s as %q and as %q; %s compares column "+
					"names without case, so the two are one column, and a privilege granted under one spelling "+
					"and revoked under the other stays in effect -- spell the column one way",
				ptaherr.ErrInvalidSchemaDiff, key.role, key.target, previous, column,
				strings.ToUpper(platform.NormalizeDialect(dialect)),
			)
		}
	}
	for _, revoked := range db.RevokedGrants {
		if !dialectscope.Includes(revoked.Dialects, dialect) {
			continue
		}
		for _, column := range revoked.Columns {
			column = strings.TrimSpace(column)
			key := keyOf(revoked, column)
			previous, seen := spelled[key]
			if !seen || previous == column {
				continue
			}
			privilege, shared := sharedPrivilege(granted[key], revoked.Privileges)
			if !shared {
				continue
			}
			return fmt.Errorf(
				"%w: role %q is granted %s on one column of %s as %q and has it revoked as %q; %s compares "+
					"column names without case, so the two name one privilege the declaration both grants and "+
					"revokes -- declare one or the other",
				ptaherr.ErrInvalidSchemaDiff, key.role, privilege, key.target, previous, column,
				strings.ToUpper(platform.NormalizeDialect(dialect)),
			)
		}
	}
	return nil
}

// sharedPrivilege is the first privilege of revoked that granted gives too,
// ALL on either side standing for every privilege, and whether there is one.
func sharedPrivilege(granted, revoked []string) (string, bool) {
	normalize := func(privilege string) string { return strings.ToUpper(strings.TrimSpace(privilege)) }
	for _, revoke := range revoked {
		for _, grant := range granted {
			switch {
			case normalize(revoke) == normalize(grant), normalize(grant) == "ALL":
				return normalize(revoke), true
			case normalize(revoke) == "ALL":
				return normalize(grant), true
			}
		}
	}
	return "", false
}

// grantObjectIdentity is a grant's target, ignoring the columns it limits
// itself to: the identity MySQL and MariaDB's single object-level grant
// option actually keys on, one level coarser than [Grant.TargetKey].
func grantObjectIdentity(g Grant) string {
	whole := Grant{
		OnTable:          g.OnTable,
		OnSchema:         g.OnSchema,
		OnSequence:       g.OnSequence,
		OnRoutine:        g.OnRoutine,
		RoutineArguments: g.RoutineArguments,
		RoutineKind:      g.RoutineKind,
		OnDatabase:       g.OnDatabase,
		OnObject:         g.OnObject,
		ObjectKind:       g.ObjectKind,
	}
	return whole.TargetKey()
}

// dialectScopesOverlap reports whether some dialect is in both scopes. An empty
// scope is every dialect.
func dialectScopesOverlap(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 {
		return true
	}
	return slices.ContainsFunc(a, func(dialect string) bool { return dialectscope.Includes(b, dialect) })
}

func embeddingIdentity(scope string, field EmbeddedField) string {
	return scope + "\x00" + field.EmbeddedTypeName + "\x00" + field.FieldName
}

type embeddingGroup struct{ table, helper string }

// Compare the whole set of embeddings for one table and type before
// rebinding the sources. A different Go field name in another source
// cannot turn a conflicting definition into an extra column.
func validateSourceEmbeddings(db *Database, tables map[string]string, seen map[embeddingGroup][]EmbeddedField) error {
	groups := make(map[embeddingGroup][]EmbeddedField)
	var order []embeddingGroup
	for _, field := range db.EmbeddedFields {
		table, ok := tables[field.StructName]
		if !ok {
			continue
		}
		key := embeddingGroup{table, unscopedGoTypeIdentity(field.EmbeddedTypeName)}
		if len(groups[key]) == 0 {
			order = append(order, key)
		}
		field.EmbeddedTypeName = key.helper
		groups[key] = append(groups[key], canonicalEmbeddedFieldDefinition(field))
	}
	for _, key := range order {
		fields := groups[key]
		slices.SortStableFunc(fields, func(a, b EmbeddedField) int { return strings.Compare(a.FieldName, b.FieldName) })
		if previous, ok := seen[key]; ok && !equivalentDefinitions(previous, fields) {
			return fmt.Errorf("conflicting embedded field %q definitions on table %q", key.helper, key.table)
		}
		seen[key] = fields
	}
	return nil
}

// validateEmbeddedColumns uses the same expansion as finalization so a
// nested inline field or a default JSON column name participates too.
func validateEmbeddedColumns(db *Database) error {
	type destination struct{ owner, column string }
	names := make(map[destination]string)
	for _, field := range db.EmbeddedFields {
		if field.FieldName == "" {
			continue
		}
		for _, column := range appendEmbeddedColumns(nil, field, db.Fields, db.EmbeddedFields) {
			key := destination{field.StructName, column.Name}
			if prior, ok := names[key]; ok && prior != field.FieldName {
				return fmt.Errorf("embedded fields %q and %q on struct %q both produce column %q", prior, field.FieldName, unscopedGoTypeIdentity(field.StructName), column.Name)
			}
			names[key] = field.FieldName
		}
	}
	return nil
}
