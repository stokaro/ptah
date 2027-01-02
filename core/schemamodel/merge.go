package schemamodel

import "ptah.run/core/schemaext"

// NewDatabase returns an empty Database with every slice and map field
// initialized, ready to accumulate schema objects from one or more sources.
func NewDatabase() *Database {
	return &Database{
		FullTextCatalogs:  make([]schemaext.FullTextCatalog, 0),
		FullTextIndexes:   make([]schemaext.FullTextIndex, 0),
		DefinedTypes:      make([]schemaext.SQLServerType, 0),
		Dictionaries:      make([]schemaext.Dictionary, 0),
		Schemas:           make([]Schema, 0),
		Tables:            make([]Table, 0),
		Fields:            make([]Field, 0),
		Indexes:           make([]Index, 0),
		Constraints:       make([]Constraint, 0),
		Enums:             make([]Enum, 0),
		EmbeddedFields:    make([]EmbeddedField, 0),
		Functions:         make([]Function, 0),
		Sequences:         make([]Sequence, 0),
		Views:             make([]View, 0),
		MaterializedViews: make([]MaterializedView, 0),
		Triggers:          make([]Trigger, 0),
		RLSPolicies:       make([]RLSPolicy, 0),
		RLSEnabledTables:  make([]RLSEnabledTable, 0),
		Roles:             make([]Role, 0),
		Grants:            make([]Grant, 0),
		RevokedGrants:     make([]Grant, 0),
		DeniedGrants:      make([]Grant, 0),
		ManagedData:       make([]ManagedData, 0),
		EmbeddedSources: EmbeddedSources{
			Fields:      make([]Field, 0),
			Definitions: make([]EmbeddedField, 0),
		},
		Dependencies:               make(map[string][]string),
		FunctionDependencies:       make(map[string][]string),
		SelfReferencingForeignKeys: make(map[string][]SelfReferencingFK),
	}
}

// AppendDatabase concatenates every schema slice of src onto dst. The derived
// maps (Dependencies, FunctionDependencies, SelfReferencingForeignKeys) are not
// copied: they are rebuilt from the combined slices by finalizeDatabase, so
// carrying them here would only risk duplicating self-referencing entries.
// A feature object both declare is refused, unless its owner states that it
// is idempotent to declare and the two are equal ([schemaext.Redeclarable]).
func AppendDatabase(dst, src *Database) error {
	objects, err := dst.FeatureObjects.MergeDeclarations(src.FeatureObjects)
	if err != nil {
		return err
	}
	facets, err := dst.Facets.Merge(src.Facets)
	if err != nil {
		return err
	}
	featureCoverage, err := dst.FeatureCoverage.Merge(src.FeatureCoverage)
	if err != nil {
		return err
	}
	dst.FeatureObjects, dst.Facets, dst.FeatureCoverage = objects, facets, featureCoverage
	// A limit one source declared is a limit of the whole composite. Dropping
	// it here would turn "this description does not claim to describe X" into
	// silence, and silence is what a comparator reads as a removal -- the exact
	// failure [ptah.run/core/coverage] exists to prevent. Merging matches
	// what internal/schemafile already does when it composes documents.
	dst.NotDescribed = dst.NotDescribed.Merge(src.NotDescribed)
	dst.Schemas = append(dst.Schemas, src.Schemas...)
	dst.Tables = append(dst.Tables, src.Tables...)
	dst.Fields = append(dst.Fields, src.Fields...)
	dst.Fields = append(dst.Fields, src.EmbeddedSources.Fields...)
	dst.Indexes = append(dst.Indexes, src.Indexes...)
	dst.Constraints = append(dst.Constraints, src.Constraints...)
	dst.Enums = append(dst.Enums, src.Enums...)
	dst.EmbeddedFields = append(dst.EmbeddedFields, src.EmbeddedFields...)
	dst.EmbeddedFields = append(dst.EmbeddedFields, src.EmbeddedSources.Definitions...)
	dst.Functions = append(dst.Functions, src.Functions...)
	dst.FullTextCatalogs = append(dst.FullTextCatalogs, src.FullTextCatalogs...)
	dst.FullTextIndexes = append(dst.FullTextIndexes, src.FullTextIndexes...)
	dst.DefinedTypes = append(dst.DefinedTypes, src.DefinedTypes...)
	dst.Dictionaries = append(dst.Dictionaries, src.Dictionaries...)
	dst.Sequences = append(dst.Sequences, src.Sequences...)
	dst.Views = append(dst.Views, src.Views...)
	dst.MaterializedViews = append(dst.MaterializedViews, src.MaterializedViews...)
	dst.Triggers = append(dst.Triggers, src.Triggers...)
	dst.RLSPolicies = append(dst.RLSPolicies, src.RLSPolicies...)
	dst.RLSEnabledTables = append(dst.RLSEnabledTables, src.RLSEnabledTables...)
	dst.Roles = append(dst.Roles, src.Roles...)
	dst.Grants = append(dst.Grants, src.Grants...)
	dst.RevokedGrants = append(dst.RevokedGrants, src.RevokedGrants...)
	dst.DeniedGrants = append(dst.DeniedGrants, src.DeniedGrants...)
	dst.ManagedData = append(dst.ManagedData, src.ManagedData...)
	return nil
}

// finalizeDatabase rebuilds the derived state shared by every parsed or merged
// database after the caller has applied its collision policy.
func finalizeDatabase(result *Database) error {
	// Process embedded fields BEFORE building dependency graph so that foreign
	// keys contributed by embedded fields are included in dependency analysis.
	result.Fields = ProcessEmbeddedFields(result.EmbeddedFields, result.Fields)
	validator := compositeDefinitionValidator{
		database: result,
		resolver: newTableScopeResolver(result.Tables),
	}
	if err := validator.fields(); err != nil {
		return err
	}
	result.Fields = deduplicateFields(
		result.Fields,
		validator.resolver,
		compositeDeduplicationScope,
	)
	stashCompositeHelperDefinitions(result)

	// Build dependency graph for foreign key ordering.
	BuildDependencyGraph(result)

	// Sort tables and functions by dependency order.
	sortTablesByDependencies(result)
	sortFunctionsByDependencies(result)
	return nil
}

// stashCompositeHelperDefinitions removes source-only composite helpers from
// the public schema surface while retaining them for repeated finalization.
func stashCompositeHelperDefinitions(result *Database) {
	helperStructs := embeddedSourceStructNames(result)
	result.EmbeddedSources.Fields = result.EmbeddedSources.Fields[:0]
	fields := result.Fields[:0]
	for _, field := range result.Fields {
		if helperStructs[field.StructName] {
			result.EmbeddedSources.Fields = append(result.EmbeddedSources.Fields, field)
			if isCompositeHelperType(field.StructName) {
				continue
			}
		}
		field.FieldName = unscopedGoTypeIdentity(field.FieldName)
		fields = append(fields, field)
	}
	result.Fields = fields

	result.EmbeddedSources.Definitions = result.EmbeddedSources.Definitions[:0]
	embeddedFields := result.EmbeddedFields[:0]
	for _, field := range result.EmbeddedFields {
		if helperStructs[field.StructName] {
			result.EmbeddedSources.Definitions = append(result.EmbeddedSources.Definitions, field)
			if isCompositeHelperType(field.StructName) {
				continue
			}
		}
		embeddedFields = append(embeddedFields, field)
	}
	result.EmbeddedFields = embeddedFields
}

func embeddedSourceStructNames(result *Database) map[string]bool {
	tableStructs := make(map[string]bool, len(result.Tables))
	for _, table := range result.Tables {
		tableStructs[table.StructName] = true
	}
	helperStructs := make(map[string]bool)
	for _, embedded := range result.EmbeddedFields {
		if !tableStructs[embedded.StructName] {
			helperStructs[embedded.StructName] = true
		}
		if !tableStructs[embedded.EmbeddedTypeName] {
			helperStructs[embedded.EmbeddedTypeName] = true
		}
	}
	return helperStructs
}

func restoreCompositeHelperDefinitions(result *Database) {
	result.Fields = append(result.Fields, result.EmbeddedSources.Fields...)
	result.EmbeddedFields = append(
		result.EmbeddedFields,
		result.EmbeddedSources.Definitions...,
	)
	result.EmbeddedSources.Fields = nil
	result.EmbeddedSources.Definitions = nil
}

func finalizeAccumulatedDatabase(result *Database) error {
	NormalizeTableScopedNames(result)
	settleAssumptions(result)
	if err := ValidateFieldHosts(result); err != nil {
		return err
	}
	if err := validateDuplicateSchemaObjectDefinitions(result); err != nil {
		return err
	}
	deduplicateComposite(result)
	if err := validateEmbeddedColumns(result); err != nil {
		return err
	}
	return finalizeDatabase(result)
}

// Merge combines several parsed source schemas into a single finalized Database.
//
// It reconciles source-local Go struct associations, concatenates every schema
// slice of the inputs, and then runs the same strict finalization that ParseFS
// applies to the per-file schemas of one directory. Every named object kind
// uses its stable database identity, with
// schema-qualified names where applicable, table-qualified names for fields,
// indexes, constraints, triggers, and RLS objects, and global names for objects
// such as extensions and roles. Identical definitions
// collapse to one; definitions with the same identity but different desired
// properties return a descriptive conflict error. Parser-only Go struct and
// field names do not make otherwise identical definitions conflict.
//
// Embedded fields are then expanded and the dependency graph and table/function
// ordering are rebuilt. The derived maps of the inputs are ignored and
// recomputed from the merged slices. A nil input is skipped.
//
// Merge is the reusable form of the merge ParseFS performs internally, so it can
// assemble a composite desired-state schema from heterogeneous sources (several
// Go roots, or a mix of Go, YAML, and HCL) and feed the result to the existing
// render/compare/migrate paths unchanged.
//
// Inputs may be raw parser output or already-finalized schemas from ParseDir,
// ParseFS, or an OCI artifact. Post-expansion conflict validation and
// deduplication make repeated finalization idempotent.
func Merge(dbs ...*Database) (*Database, error) {
	sources := make([]*Database, 0, len(dbs))
	for _, db := range dbs {
		if db == nil {
			continue
		}
		source := NewDatabase()
		source.FeatureCoverage = db.FeatureCoverage
		if err := AppendDatabase(source, db); err != nil {
			return nil, err
		}
		sources = append(sources, source)
	}
	if err := reconcileTableOwners(sources); err != nil {
		return nil, err
	}

	result := NewDatabase()
	if len(sources) > 0 {
		result.FeatureCoverage = sources[0].FeatureCoverage
	}
	for _, source := range sources {
		if err := AppendDatabase(result, source); err != nil {
			return nil, err
		}
	}
	return finalizeMergedDatabase(result)
}

// MergeAccumulated reconciles and finalizes a mutable accumulator
// assembled by ParseFS. Merge copies and reconciles its inputs first so callers'
// source schemas are never mutated.
func MergeAccumulated(result *Database) (*Database, error) {
	if err := reconcileTableOwners([]*Database{result}); err != nil {
		return nil, err
	}
	return finalizeMergedDatabase(result)
}

func finalizeMergedDatabase(result *Database) (*Database, error) {
	if err := finalizeAccumulatedDatabase(result); err != nil {
		return nil, err
	}
	return result, nil
}
