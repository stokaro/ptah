// Package dbschematogo converts an introspected database schema
// (catalog.Database) into the goschema entity model, so live databases
// can flow through the same diff and planning pipeline as annotated Go
// sources.
package dbschematogo

import (
	"context"
	"maps"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemaprojection"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/catalogfield"
	"ptah.run/internal/catalogspelling"
	"ptah.run/internal/columnsemantics"
	"ptah.run/internal/convert/features"
	"ptah.run/internal/indexbacking"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/pgname"
	"ptah.run/internal/reservedstorage"
	"ptah.run/internal/uniquename"
	"ptah.run/internal/unreadviews"
)

// ConvertDBSchemaToGoSchema converts a database schema to goschema format
// This is needed for down migrations where we use the current DB state as the target
//
// A read whose names are the stored spelling (catalog.Database.StoredNames)
// is converted with the spelling [catalogspelling.Spell] gives it, so every
// name in the result addresses the object it was read from.
//
// dialect names the server the catalog was read from, and decides which
// constraint kinds that server enforces with an index the reader also reports;
// [ptah.run/internal/indexbacking] holds that answer for this converter
// and for migration/schemadiff alike. The caller must supply a target selected
// by runtime, whose column rules read back the defaults its catalog reports.
// Feature conversion runs as a batch and propagates cancellation and service
// errors without publishing a partial schema.
//
// A read holding a view it has no definition of ([catalog.Database.UnreadViews])
// is refused with [unreadviews.Refusal], naming every such view: the schema
// would leave the view out, so a comparison that reaches it would drop the
// view, and a checkpoint or a generated model would lose it. A caller that
// only reports passes the read through [unreadviews.Reported] first.
func ConvertDBSchemaToGoSchema(ctx context.Context, dbSchema *catalog.Database, dialect string, runtime Runtime) (*schemamodel.Database, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	if dbSchema == nil {
		dbSchema = &catalog.Database{}
	}
	if err := unreadviews.Refusal(dbSchema, dialect); err != nil {
		return nil, err
	}
	// A read that reports stored names becomes a schema whose names address
	// the same objects: on Oracle a table stored as orders was created quoted,
	// and only `"orders"` renders and compares as that table rather than as
	// ORDERS (stokaro/ptah#6243).
	spelled := catalogspelling.Spell(*dbSchema, dialect)
	dbSchema = withoutPartitionCopies(&spelled)
	rules, err := targetRules(dialect, runtime)
	if err != nil {
		return nil, err
	}
	readBack, err := targetReadBack(dialect, runtime)
	if err != nil {
		return nil, err
	}
	columnTarget := dialect
	if rules.ColumnService != nil {
		selected, err := runtime.ResolveTarget(dialect)
		if err != nil {
			return nil, err
		}
		columnTarget = selected.Name()
	}
	defaults, err := columnsemantics.Defaults(ctx, rules.ColumnService, columnTarget, identifier.ForDialect(columnTarget), capability.ForDialect(columnTarget), dbSchema.Tables)
	if err != nil {
		return nil, err
	}
	database := newDatabase()
	database.Facets = dbSchema.Facets
	convertSchemas(database, dbSchema.Schemas)
	convertEnums(database, dbSchema.Enums)

	// Index single-column FOREIGN KEY constraints by table.column so the
	// reconstructed fields can carry the foreign reference and its referential
	// actions. This is what lets a down migration restore the prior ON DELETE /
	// ON UPDATE action of a field-level FK (issue #189): the down path treats
	// the introspected (pre-change) database as the target, so the old action
	// must survive the round-trip into goschema.
	columnKeys := indexForeignKeysByColumn(dbSchema)
	tablePrimaryKeys := primaryKeysByTable(dbSchema, dialect)
	tablePKColumns := primaryKeyColumnSets(tablePrimaryKeys)
	tableStructNames := convertTablesAndFields(
		database, dbSchema, columnKeys.byColumn, tablePrimaryKeys, tablePKColumns, rules.Columns, defaults,
	)

	// One decision, consulted by both pools below. A unique constraint and its
	// backing index describe one object, so exactly one of them may be emitted.
	indexDescribed := indexDescribedUniques(dbSchema, readBack)
	database.Indexes = convertIndexes(dbSchema, tableStructNames, indexDescribed, dialect)
	database.Constraints = convertConstraints(dbSchema, tableStructNames, indexDescribed, columnKeys.besideColumn,
		capability.ForDialect(dialect))
	clearColumnUniqueForNamedConstraints(database, dbSchema, tableStructNames)
	convertRLSPolicies(database, dbSchema.RLSPolicies, tableStructNames)
	database.FullTextCatalogs = slices.Clone(dbSchema.FullTextCatalogs)
	database.FullTextIndexes = slices.Clone(dbSchema.FullTextIndexes)
	database.DefinedTypes = slices.Clone(dbSchema.DefinedTypes)
	database.Dictionaries = slices.Clone(dbSchema.Dictionaries)
	convertFunctions(database, dbSchema.Functions)
	convertSequences(database, dbSchema.Sequences)
	convertViews(database, dbSchema.Views)
	convertMaterializedViews(database, dbSchema.MatViews)
	convertTriggers(database, dbSchema.Triggers)
	convertRoles(database, dbSchema.Roles, membershipsFor(dbSchema.RoleMemberships, dialect))
	replayed := replayedColumnSequences(dbSchema.Tables)
	database.Grants = convertGrants(dbSchema.Grants, replayed)
	database.RevokedGrants = append(
		revokedPublicExecute(dbSchema.Grants, dialect),
		revokedOwnerPrivileges(dbSchema.Grants, replayed)...,
	)
	database.DeniedGrants = convertDeniedGrants(dbSchema.Grants)
	convertRLSEnabledTables(database, dbSchema.Tables, tableStructNames)
	// What the read did not look at is part of what the read said. Dropping it
	// here would turn the reader's silence back into desired absence one
	// conversion after it was recorded (stokaro/ptah#1276).
	database.NotDescribed = dbSchema.NotDescribed

	if err := features.RequireFacetPreservation(dbSchema.FacetSlots(), database.FacetSlots()); err != nil {
		return nil, err
	}
	// The reserved names do not become declarations, and neither does what the
	// read records at them. Kept, that knowledge reaches a source's
	// not-described header as an object of the provider's kind the source left
	// out, such as a coordination node named atlas_schema_revisions.
	read, err := reservedstorage.WithoutSubjects(dbSchema.FeatureCoverage, dbSchema.ReservedNames)
	if err != nil {
		return nil, err
	}
	objects, coverage, err := features.Convert(ctx, runtime, dialect, schemaext.Observed, schemaext.Desired, dbSchema.FeatureObjects, read, database.FacetSlots())
	if err != nil {
		return nil, err
	}
	database.FeatureObjects, database.FeatureCoverage = objects, coverage
	database.FunctionDependencies = functionCalls(database.Functions, objects)
	return database, nil
}

// Runtime selects the feature conversion and the comparison rules of the
// target a catalog was read from. *engine.Runtime satisfies it.
type Runtime interface {
	schemaext.TargetResolver
	schemaext.ConversionRuntime
	schemacomparison.Runtime
	schemaprojection.ReadBackRuntime
}

// targetRules are the comparison rules of the target dialect names, under the
// spelling the feature conversion selects it by, and none for a catalog read
// without a dialect.
func targetRules(dialect string, runtime schemacomparison.Runtime) (schemacomparison.Rules, error) {
	if dialect == "" {
		return schemacomparison.Rules{}, nil
	}
	target := dialect
	if normalized := platform.NormalizeDialect(dialect); normalized != "" {
		target = normalized
	}
	return runtime.ComparisonRules(target)
}

// targetReadBack is the read-back service of the target dialect names, and
// none for a catalog read without a dialect.
func targetReadBack(dialect string, runtime schemaprojection.ReadBackRuntime) (schemaprojection.ReadBack, error) {
	if dialect == "" {
		return nil, nil
	}
	target := dialect
	if normalized := platform.NormalizeDialect(dialect); normalized != "" {
		target = normalized
	}
	return runtime.ReadBack(target)
}

func convertSchemas(database *schemamodel.Database, schemas []catalog.Schema) {
	for _, schema := range schemas {
		database.Schemas = append(database.Schemas, schemamodel.Schema{
			Facets:  schema.Facets,
			Name:    schema.Name,
			Comment: schema.Comment,
			Charset: schema.Charset,
			Engine:  schema.Engine,
			Collate: schema.Collate,
		})
	}
}

func newDatabase() *schemamodel.Database {
	return &schemamodel.Database{
		Schemas:           make([]schemamodel.Schema, 0),
		Tables:            make([]schemamodel.Table, 0),
		Fields:            make([]schemamodel.Field, 0),
		Indexes:           make([]schemamodel.Index, 0),
		Constraints:       make([]schemamodel.Constraint, 0),
		Enums:             make([]schemamodel.Enum, 0),
		Functions:         make([]schemamodel.Function, 0),
		Sequences:         make([]schemamodel.Sequence, 0),
		Views:             make([]schemamodel.View, 0),
		MaterializedViews: make([]schemamodel.MaterializedView, 0),
		Triggers:          make([]schemamodel.Trigger, 0),
		RLSPolicies:       make([]schemamodel.RLSPolicy, 0),
		RLSEnabledTables:  make([]schemamodel.RLSEnabledTable, 0),
		Roles:             make([]schemamodel.Role, 0),
		Grants:            make([]schemamodel.Grant, 0),
		RevokedGrants:     make([]schemamodel.Grant, 0),
		DeniedGrants:      make([]schemamodel.Grant, 0),
		Dependencies:      make(map[string][]string),
	}
}

// functionCalls is the call graph of the functions read back: each function's
// name to the names of the read functions its body calls, directly or through an
// aggregate among objects. A plan that creates
// them orders them by it ([schemamodel.Database.FunctionDependencies]), since
// PostgreSQL resolves a LANGUAGE sql body when the function is created, so a
// callee has to exist first. A document gets the graph from
// [schemamodel.Finalize]; a read state is never finalized, and without the
// graph a rehearsal recreates the functions in the order the reader lists them
// and fails with `function auth.verified_claims() does not exist` where
// auth.uid() calls it.
//
// The graph is built by the rule a document's is, over the routines alone, so
// the table graph a read state carries is left as the conversion built it.
func functionCalls(functions []schemamodel.Function, objects schemaext.Objects) map[string][]string {
	graph := &schemamodel.Database{Functions: functions, FeatureObjects: objects}
	schemamodel.BuildDependencyGraph(graph)
	return graph.FunctionDependencies
}

// convertEnums carries the schema the reader recorded, exactly as the domain,
// composite and range conversions below do.
//
// Dropping it made every enum in the result belong to whatever schema the
// consumer defaulted to. On a read covering more than one schema that is a
// claim about a type the database does not hold: `extra.mood` was described as
// `public.mood`, applying the description built the type in `public`, and the
// column in `extra` that uses it was typed against it (stokaro/ptah#1276).
func convertEnums(database *schemamodel.Database, dbEnums []catalog.Enum) {
	for _, dbEnum := range dbEnums {
		database.Enums = append(database.Enums, schemamodel.Enum{
			Facets:  dbEnum.Facets,
			Name:    dbEnum.Name,
			Schema:  dbEnum.Schema,
			Values:  dbEnum.Values,
			Comment: dbEnum.Comment,
		})
	}
}

func convertTablesAndFields(
	database *schemamodel.Database,
	dbSchema *catalog.Database,
	fkByColumn map[tableMemberKey]foreignKeyInfo,
	tablePrimaryKeys map[string]tablePrimaryKey,
	tablePKColumns map[string]map[string]bool,
	columnRules schemacomparison.Columns,
	defaults map[columnsemantics.Column]*schemacomparison.ColumnDefaultReceipt,
) map[string]string {
	tableStructNames := assignTableStructNames(dbSchema.Tables)
	serverNamedKeys := serverNamedPrimaryKeys(dbSchema)
	typeSchemas := catalogfield.TypeSchemas(dbSchema)
	for _, dbTable := range dbSchema.Tables {
		structName := tableStructNames[dbTable.QualifiedName()]
		primaryKey := tablePrimaryKeys[dbTable.QualifiedName()]

		table := schemamodel.Table{
			Facets:          dbTable.Facets,
			StructName:      structName,
			Name:            dbTable.Name,
			Schema:          dbTable.Schema,
			Comment:         dbTable.Comment,
			Collate:         dbTable.Collate,
			PrimaryKey:      primaryKey.columns,
			PrimaryKeyParts: primaryKey.parts,
			// The name rides with the key where the dialect keeps one; see
			// keptPrimaryKeyName.
			PrimaryKeyName: primaryKey.name,
			// A key the server named stays unnamed in every spelling, the
			// column's flag included; see [schemamodel.Table.PrimaryKeyServerNamed].
			PrimaryKeyServerNamed: serverNamedKeys[dbTable.QualifiedName()],
			// The payload rides with the key it belongs to. Nothing else can
			// carry it: convertConstraint refuses a PRIMARY KEY outright so the
			// key renders once, and the column flag has no slot for it.
			PrimaryKeyInclude: primaryKey.include,
			// So do the deferral and the access method, for the same reason.
			PrimaryKeyDeferrable: primaryKey.deferrable,
			PrimaryKeyInitially:  primaryKey.initially,
			PrimaryKeyMethod:     primaryKey.method,
			PrimaryKeyComment:    primaryKey.comment,
			PrimaryKeyFacets:     primaryKey.facets,

			PrimaryKeyWithoutOverlaps: primaryKey.withoutOverlaps,
			// Cloned so the description and the declaration built from it do
			// not share a pointer; a caller mutating one must not reach the
			// other (stokaro/ptah#1027).
			Overrides: tableStorageOverrides(dbTable),
		}
		table.Mode = dbTable.Mode
		for _, projection := range dbTable.Projections {
			table.Projections = append(table.Projections, schemaext.TableProjection(projection))
		}
		for _, assumption := range dbTable.Assumptions {
			table.Assumptions = append(table.Assumptions, schemaext.TableAssumption(assumption))
		}
		database.Tables = append(database.Tables, table)

		// Convert columns to fields
		for _, dbColumn := range dbTable.Columns {
			opts := catalogfield.Options{
				CoveredByTablePrimaryKey: tablePKColumns[dbTable.QualifiedName()][dbColumn.Name],
				Columns:                  columnRules,
			}
			// Carry the field-level foreign key (reference + referential actions)
			// so down migrations can reconstruct it with the prior action.
			if fk, ok := fkByColumn[tableMemberKey{table: dbTable.QualifiedName(), member: dbColumn.Name}]; ok {
				opts.ForeignKey = &catalogfield.ForeignKey{
					Name:        fk.name,
					Reference:   fk.foreign,
					OnDelete:    fk.onDelete,
					OnUpdate:    fk.onUpdate,
					Deferrable:  fk.deferrable,
					Initially:   fk.initially,
					Match:       fk.match,
					NotEnforced: fk.notEnforced,
				}
			}

			// The column itself is described by catalogfield, which the schema
			// comparison reaches too. What is added here is what that package
			// deliberately does not know: the Go source a field was parsed
			// from (stokaro/ptah#2315).
			opts.Default = defaults[columnsemantics.Column{Schema: dbTable.Schema, Table: dbTable.Name, Name: dbColumn.Name}]
			field := catalogfield.Field(dbColumn, opts)
			field.StructName = structName
			field.FieldName = modelName(dbColumn.Name)
			if qualified, ok := qualifiedUserType(dbColumn, typeSchemas); ok {
				field.Type = qualified
			}

			database.Fields = append(database.Fields, field)
		}
	}
	return tableStructNames
}

// qualifiedUserType returns the type of column with its schema, and false where
// its bare name says which type it is: typeSchemas, from
// [catalogfield.TypeSchemas], holds one type of that name, and nothing puts it
// in another schema than the column's.
//
// A column of type b.mood is reported with the name mood alone. Beside an enum
// a.mood, a consumer that looks the name up finds whichever of the two comes
// first, and builds the column with the wrong values. Without a namesake the
// type stays bare, which is how a declaration spells it.
func qualifiedUserType(column catalog.Column, typeSchemas map[string][]string) (string, bool) {
	userType, ok := catalogfield.BareUserType(column)
	if !ok {
		return "", false
	}
	schemas := typeSchemas[userType.Name]
	if len(schemas) == 0 || len(schemas) == 1 && (schemas[0] == "" || schemas[0] == userType.Schema) {
		return "", false
	}
	return userType.Qualified(), true
}

// assignTableStructNames gives every table a struct name of its own, keyed by
// its qualified name.
//
// The model joins a table's columns, indexes and constraints to it through the
// struct name, and the name [dbTableStructName] derives is not one-to-one: it
// capitalizes each underscore-separated part, so "Docs" and docs both derive
// Docs, and "orderItems" and order_items both derive OrderItems. Sharing one,
// two tables are one table to every consumer: `schema inspect` describes each
// with the other's columns, two primary keys included, and `introspect` writes
// one Go type holding both (stokaro/ptah#3647). So a table whose derived name
// is already taken takes the first free numbered form, by the rule every
// reader shares, [uniquename.Next].
//
// Tables claim their names in the byte order of their qualified names. The
// catalog's own order follows the server's collation, which puts "Docs" before
// docs under C and after it under most locales, so taken in that order the
// numbered name would move from one table to the other between two servers
// holding the same schema.
func assignTableStructNames(tables []catalog.Table) map[string]string {
	counts := tableNameCounts(tables)
	ordered := slices.SortedFunc(slices.Values(tables), func(a, b catalog.Table) int {
		return strings.Compare(a.QualifiedName(), b.QualifiedName())
	})
	names := make(map[string]string, len(tables))
	taken := make(map[string]bool, len(tables))
	for _, table := range ordered {
		name := uniquename.Next(dbTableStructName(table, counts), func(name string) bool { return taken[name] })
		taken[name] = true
		names[table.QualifiedName()] = name
	}
	return names
}

func tableNameCounts(tables []catalog.Table) map[string]int {
	counts := make(map[string]int, len(tables))
	for _, table := range tables {
		counts[table.Name]++
	}
	return counts
}

func dbTableStructName(table catalog.Table, tableNameCounts map[string]int) string {
	if tableNameCounts[table.Name] > 1 && strings.TrimSpace(table.Schema) != "" {
		return modelName(table.Schema + "_" + table.Name)
	}
	return modelName(table.Name)
}

func convertIndexes(
	dbSchema *catalog.Database,
	tableStructNames map[string]string,
	indexDescribed map[tableMemberKey]struct{},
	dialect string,
) []schemamodel.Index {
	constraintBackedIndexes := constraintBackedIndexesByTable(dbSchema, indexDescribed, dialect)
	indexes := make([]schemamodel.Index, 0, len(dbSchema.Indexes))
	for _, dbIndex := range dbSchema.Indexes {
		// An index nothing can declare is not described as one. A primary
		// key's index belongs to the key, and SQLite's sqlite_autoindex_* rows
		// name an internal structure whose name the server refuses in a
		// CREATE INDEX -- so describing one produced a schema that could not be
		// replayed into the database it came from (stokaro/ptah#2894).
		//
		// The predicate is shared with migration/schemadiff rather than
		// restated: the comparator recognized this shape and this converter did
		// not, which is the duplication ADR 0015 D2 removes.
		if indexbacking.Unaddressable(dbIndex, dialect) || dbIndex.ManagedBy != (objectidentity.ID{}) {
			continue
		}
		if _, ok := constraintBackedIndexes[tableMemberKey{table: dbIndex.QualifiedTableName(), member: dbIndex.Name}]; ok {
			continue
		}

		index := schemamodel.Index{
			Facets:        dbIndex.Facets,
			StructName:    structNameForTable(tableStructNames, dbIndex.QualifiedTableName(), dbIndex.TableName),
			Name:          dbIndex.Name,
			TableName:     dbIndex.QualifiedTableName(),
			Fields:        dbIndex.Columns,
			Parts:         convertIndexParts(dbIndex.Parts),
			Unique:        dbIndex.IsUnique,
			Condition:     dbIndex.Condition,
			Comment:       dbIndex.Comment,
			Invisible:     dbIndex.Invisible,
			NullsDistinct: cloneBoolPtr(dbIndex.NullsDistinct),
			Type:          dbIndex.Method,

			IncludeColumns: slices.Clone(dbIndex.IncludeColumns),
			StorageParams:  maps.Clone(dbIndex.StorageParams),
			// Carried rather than recomputed: only the reader has the catalog,
			// and an operator class the index's own DDL leaves implicit is
			// reachable no other way.
			Requires: slices.Clone(dbIndex.Requires),
		}
		indexes = append(indexes, index)
	}
	return indexes
}

func convertIndexParts(parts []catalog.IndexPart) []schemamodel.IndexPart {
	if len(parts) == 0 {
		return nil
	}
	converted := make([]schemamodel.IndexPart, len(parts))
	for position, part := range parts {
		converted[position] = schemamodel.IndexPart{
			Name:       part.Name,
			Expr:       part.Expr,
			Operator:   part.Operator,
			Prefix:     part.Prefix,
			Desc:       part.Desc,
			NullsOrder: part.NullsOrder,
		}
		// What the server gives the key anyway stays unstated, as a file that
		// leaves it out does.
		if !part.CollationImplied {
			converted[position].Collation = part.Collation
		}
		if !part.ShardingImplied {
			converted[position].Sharding = part.Sharding
		}
	}
	return converted
}

func convertRLSPolicies(
	database *schemamodel.Database,
	dbPolicies []catalog.RLSPolicy,
	tableStructNames map[string]string,
) {
	for _, dbPolicy := range dbPolicies {
		policy := schemamodel.RLSPolicy{
			StructName:          structNameForTable(tableStructNames, dbPolicy.Table, dbPolicy.Table),
			Name:                dbPolicy.Name,
			Table:               dbPolicy.Table,
			PolicyFor:           dbPolicy.PolicyFor,
			ToRoles:             dbPolicy.ToRoles,
			UsingExpression:     dbPolicy.UsingExpression,
			WithCheckExpression: dbPolicy.WithCheckExpression,
			// Without it a description of a restrictive policy declares a
			// permissive one, which widens the access it was written to narrow.
			Restrictive: dbPolicy.Restrictive,
			Comment:     dbPolicy.Comment,
		}
		database.RLSPolicies = append(database.RLSPolicies, policy)
	}
}

// convertFunctions carries the schema the reader recorded, in Name, which is
// where schemamodel.Function keeps it -- the same place views and materialized
// views keep theirs, and the same place the HCL parser already writes it from a
// `function` block's `schema` attribute.
//
// Dropping it left the name unqualified, so the Atlas-compatible render wrote a
// `function` block with no schema attribute at all and an apply recreated the
// function in whatever schema the connection defaulted to. On a read covering
// more than one schema, `extra.f_extra` came back as `public.f_extra`
// (stokaro/ptah#1276).
func convertFunctions(database *schemamodel.Database, dbFunctions []catalog.Function) {
	for _, dbFunction := range dbFunctions {
		function := schemamodel.Function{
			Facets:     dbFunction.Facets,
			StructName: "", // Functions are not associated with specific structs in DB schema
			Name:       dbFunction.QualifiedName(),
			// The kind travels with the routine. Dropping it here would turn
			// every read-back procedure into a function, which is also what
			// filtering them out at the reader does (stokaro/ptah#1722).
			Kind:       dbFunction.Kind,
			Parameters: dbFunction.Parameters,
			Returns:    dbFunction.Returns,
			Language:   dbFunction.Language,
			Security:   dbFunction.Security,
			Volatility: dbFunction.Volatility,
			DataAccess: dbFunction.DataAccess,
			SQLMode:    dbFunction.SQLMode,
			Settings:   dbFunction.Settings,
			Body:       dbFunction.Body,
			Comment:    dbFunction.Comment,
		}
		database.Functions = append(database.Functions, function)
	}
}

func convertSequences(database *schemamodel.Database, dbSequences []catalog.Sequence) {
	for _, dbSequence := range dbSequences {
		database.Sequences = append(database.Sequences, schemamodel.Sequence{
			Facets:    dbSequence.Facets,
			Name:      dbSequence.Name,
			Schema:    dbSequence.Schema,
			AsType:    dbSequence.DataType,
			Start:     dbSequence.Start,
			Increment: dbSequence.Increment,
			MinValue:  dbSequence.MinValue,
			MaxValue:  dbSequence.MaxValue,
			Cache:     dbSequence.Cache,
			Cycle:     dbSequence.Cycle,
			OwnedBy:   dbSequence.OwnedBy,
			Comment:   dbSequence.Comment,

			CachePerSession: dbSequence.CachePerSession,
		})
	}
}

func convertViews(database *schemamodel.Database, dbViews []catalog.View) {
	for _, dbView := range dbViews {
		database.Views = append(database.Views, schemamodel.View{
			Facets:     dbView.Facets,
			Name:       dbView.QualifiedName(),
			Body:       dbView.Body,
			WithCheck:  sqlutil.CheckOptionRequestsCheck(dbView.CheckOption),
			LocalCheck: sqlutil.CheckOptionIsLocal(dbView.CheckOption),
			Security:   dbView.Security,
			Comment:    dbView.Comment,
			Attributes: dbView.Attributes,
			Options:    slices.Clone(dbView.Options),
		})
	}
}

func convertMaterializedViews(database *schemamodel.Database, dbViews []catalog.MaterializedView) {
	for _, dbView := range dbViews {
		materializedView := schemamodel.MaterializedView{
			Facets:  dbView.Facets,
			Name:    dbView.QualifiedName(),
			Body:    materializedViewBody(dbView),
			Comment: dbView.Comment,
			Options: slices.Clone(dbView.Options),
		}
		database.MaterializedViews = append(database.MaterializedViews, materializedView)
	}
}

// materializedViewBody is the body a description of view declares: the
// definition the server reports, and WITH NO DATA after it for a view the
// server holds without rows. The server keeps no trace of the clause in the
// definition, so without it a rollback, or a replay of the description,
// creates the view filled with rows it did not hold.
func materializedViewBody(view catalog.MaterializedView) string {
	if !view.Unpopulated {
		return view.Body
	}
	return strings.TrimSuffix(strings.TrimSpace(view.Body), ";") + "\nWITH NO DATA"
}

func convertTriggers(database *schemamodel.Database, dbTriggers []catalog.Trigger) {
	for _, dbTrigger := range dbTriggers {
		trigger := schemamodel.Trigger{
			Facets:  dbTrigger.Facets,
			Name:    dbTrigger.Name,
			Table:   dbTrigger.QualifiedTable(),
			Timing:  dbTrigger.Timing,
			Event:   dbTrigger.Event,
			ForEach: dbTrigger.ForEach,
			Body:    dbTrigger.Body,
			Comment: dbTrigger.Comment,

			When:              dbTrigger.When,
			WhenUnread:        dbTrigger.WhenUnread,
			OldTable:          dbTrigger.OldTable,
			NewTable:          dbTrigger.NewTable,
			OldAlias:          dbTrigger.OldAlias,
			NewAlias:          dbTrigger.NewAlias,
			Disabled:          dbTrigger.Disabled,
			FunctionArguments: dbTrigger.FunctionArguments,
			Follows:           dbTrigger.Follows,
			SQLMode:           dbTrigger.SQLMode,
		}
		trigger.Canonicalize()
		// A trigger running a function Ptah did NOT generate for it keeps that
		// function by name rather than by a copy of its source. Describing the
		// source instead made one audit function shared by ten tables into ten
		// functions under ptah_trigger_* names, leaving the original defined and
		// called by nothing -- so changing the audit logic stopped being one
		// edit (stokaro/ptah#2210).
		//
		// The generated name is the discriminator, and it is the same one the
		// reverse conversion uses to fold a body back in.
		//
		// A generated function keeps the reference the read gave it, so a
		// statement made from the description creates and drops the function
		// the database holds rather than whichever one a bare FunctionName
		// resolves to.
		if trigger.RunsDeclaredFunction(dbTrigger.ExecuteFunction) {
			trigger.ExecuteFunction = dbTrigger.ExecuteFunction
		} else {
			trigger.FunctionReference = trigger.GeneratedFunctionReference(dbTrigger.ExecuteFunction)
		}
		database.Triggers = append(database.Triggers, trigger)
	}
}

// membershipsFor is the memberships a description declares: those of a read
// on a target where a declared membership is planned, and none elsewhere. A
// PostgreSQL read reports its role graph for analysis, and a description that
// declared it would be refused by the target it was read from.
func membershipsFor(memberships []catalog.RoleMembership, dialect string) []catalog.RoleMembership {
	if !capability.ForDialect(dialect).Has(capability.RoleMembership) {
		return nil
	}
	return memberships
}

// convertRoles describes the roles of a read, each with the groups it is a
// member of.
func convertRoles(database *schemamodel.Database, dbRoles []catalog.Role, memberships []catalog.RoleMembership) {
	memberOf := make(map[string][]string)
	inherits := make(map[string]bool, len(dbRoles))
	for _, dbRole := range dbRoles {
		inherits[dbRole.Name] = dbRole.Inherit
	}
	memberOptions := make(map[string]map[string]schemamodel.RoleMembershipOptions)
	for _, membership := range memberships {
		memberOf[membership.Member] = append(memberOf[membership.Member], membership.Role)
		if stated := statedMembershipOptions(membership, inherits); !stated.IsZero() {
			if memberOptions[membership.Member] == nil {
				memberOptions[membership.Member] = make(map[string]schemamodel.RoleMembershipOptions)
			}
			memberOptions[membership.Member][membership.Role] = stated
		}
	}
	for _, dbRole := range dbRoles {
		role := Role(dbRole)
		role.MemberOf = memberOf[dbRole.Name]
		role.MemberOptions = memberOptions[dbRole.Name]
		database.Roles = append(database.Roles, role)
	}
}

// Role is the declaration of one role as the catalog holds it, without its
// memberships, which the catalog holds beside the roles. It has no password,
// because no catalog reports one.
func Role(dbRole catalog.Role) schemamodel.Role {
	return schemamodel.Role{
		Facets:          dbRole.Facets,
		Name:            dbRole.Name,
		Login:           dbRole.Login,
		Superuser:       dbRole.Superuser,
		CreateDB:        dbRole.CreateDB,
		CreateRole:      dbRole.CreateRole,
		Inherit:         dbRole.Inherit,
		Replication:     dbRole.Replication,
		BypassRLS:       dbRole.BypassRLS,
		BypassRLSStated: dbRole.BypassRLSStated,
		ConnectionLimit: dbRole.ConnectionLimit,
		ValidUntil:      dbRole.ValidUntil,
		Comment:         dbRole.Comment,
		Group:           dbRole.Group,
		DatabaseUser:    dbRole.DatabaseUser,
		LoginName:       dbRole.LoginName,
	}
}

// statedMembershipOptions describes the options a live membership holds as a
// declaration would state them: only an option that differs from the default,
// so a membership holding the defaults reads back as a plain member_of entry.
// The defaults are admin false, set true, and inherit as the member role's own
// attribute, looked up in inherits.
func statedMembershipOptions(membership catalog.RoleMembership, inherits map[string]bool) schemamodel.RoleMembershipOptions {
	memberInherits := inherits[membership.Member]
	var stated schemamodel.RoleMembershipOptions
	if membership.AdminOption {
		stated.Admin = new(true)
	}
	if membership.InheritOption != nil && *membership.InheritOption != memberInherits {
		stated.Inherit = new(*membership.InheritOption)
	}
	if membership.SetOption != nil && !*membership.SetOption {
		stated.Set = new(false)
	}
	return stated
}

func convertRLSEnabledTables(
	database *schemamodel.Database,
	dbTables []catalog.Table,
	tableStructNames map[string]string,
) {
	for _, dbTable := range dbTables {
		if dbTable.RLSEnabled {
			rlsEnabledTable := schemamodel.RLSEnabledTable{
				StructName: structNameForTable(tableStructNames, dbTable.QualifiedName(), dbTable.Name),
				// Qualified, like every other table reference this file
				// produces -- convertRLSPolicies carries the reader's already
				// qualified name, convertViews and convertMaterializedViews use
				// QualifiedName, convertTriggers uses QualifiedTable.
				//
				// A bare name here resolves against the search path, so a
				// description of a table outside the connection's
				// default schema enabled row security on whatever `users` the
				// path found first -- leaving that table with no policy, which
				// returns no rows to anyone but its owner, and leaving the real
				// table with a policy that was never enforced
				// (stokaro/ptah#2201).
				Table:   dbTable.QualifiedName(),
				Comment: "", // Comment not available in Table for RLS enablement
				// Without it a description of a forced table declares a
				// table whose owner reads past every policy.
				Forced: dbTable.RLSForced,
			}
			database.RLSEnabledTables = append(database.RLSEnabledTables, rlsEnabledTable)
		}
	}
}

// tablePrimaryKey is a primary key the description writes as a declaration of
// its own rather than as a flag on one column.
type tablePrimaryKey struct {
	name       string
	columns    []string
	parts      []schemamodel.PrimaryKeyPart
	include    []string
	deferrable bool
	initially  string
	method     string
	comment    string
	facets     schemaext.Facets
	// withoutOverlaps rides with the key as the other clauses do: the column
	// flag has no slot for it (stokaro/ptah#6330).
	withoutOverlaps bool
}

// primaryKeyMethod is the access method a PRIMARY KEY the catalog reports asks
// for; see [mysqlindex.Method].
func primaryKeyMethod(constraint catalog.Constraint) string {
	if constraint.UsingMethod == nil {
		return ""
	}
	return mysqlindex.Method(*constraint.UsingMethod)
}

func primaryKeyColumnSets(primaryKeysByTable map[string]tablePrimaryKey) map[string]map[string]bool {
	result := make(map[string]map[string]bool, len(primaryKeysByTable))
	for tableName, key := range primaryKeysByTable {
		columnSet := make(map[string]bool, len(key.columns))
		for _, column := range key.columns {
			columnSet[column] = true
		}
		result[tableName] = columnSet
	}
	return result
}

// serverNamedPrimaryKeys answers the tables whose primary key holds a name the
// server chose ([catalog.Constraint.GeneratedName]), keyed by qualified table
// name. Measured on SQL Server 2025, a key declared with no name is held as
// PK__items__3213E83F1435EC19 and reads is_system_named 1.
func serverNamedPrimaryKeys(dbSchema *catalog.Database) map[string]bool {
	result := make(map[string]bool)
	for _, constraint := range dbSchema.Constraints {
		if constraint.GeneratedName && strings.EqualFold(constraint.Type, "PRIMARY KEY") {
			result[constraint.QualifiedTableName()] = true
		}
	}
	return result
}

// primaryKeysByTable selects the primary keys that need a declaration of their
// own, keyed by qualified table name.
//
// A single-column key with nothing else to say is left to the column's own
// `Primary` flag, which reproduces it exactly; writing a table-level key for it
// would put a redundant second spelling into every description.
//
// An INCLUDE payload is the "something else to say". The column flag has
// nowhere to hang it, so a covering key needs the table-level form however few
// columns it has -- `PRIMARY KEY (a) INCLUDE (payload)` is as covering as
// `PRIMARY KEY (a, b) INCLUDE (payload)`, and the column-count test alone
// dropped the first of them before it reached this map at all
// (stokaro/ptah#2199). A deferral is the same kind of payload
// (stokaro/ptah#3824), and so is an access method (stokaro/ptah#3853), and so
// are the settings an owner keeps on the key: the key's facets ride on the
// table, which the column flag has no slot for either.
func primaryKeysByTable(dbSchema *catalog.Database, dialect string) map[string]tablePrimaryKey {
	result := make(map[string]tablePrimaryKey)
	partitions := partitionTables(dbSchema)
	for _, constraint := range dbSchema.Constraints {
		if !strings.EqualFold(constraint.Type, "PRIMARY KEY") {
			continue
		}
		columns := constraint.ColumnNamesOrDefault()
		if len(columns) == 0 {
			continue
		}
		method := primaryKeyMethod(constraint)
		comment := ""
		if described, _ := platform.Lookup(dialect); described.Conversion.ConstraintComments {
			comment = constraint.Comment
		}
		name := keptPrimaryKeyName(constraint, dialect)
		parts := observedKeyParts(constraint, dialect)
		if len(columns) == 1 && name == "" && !partitions[constraint.QualifiedTableName()] && len(constraint.IncludeColumns) == 0 &&
			len(constraint.PrimaryKeyParts) == 0 && !constraint.Deferrable && method == "" && comment == "" &&
			constraint.Facets.IsZero() && !constraint.WithoutOverlaps {
			// The column's flag is the key, and the parts say beside it that
			// the column ascends ([observedKeyParts]).
			if len(parts) > 0 {
				result[constraint.QualifiedTableName()] = tablePrimaryKey{parts: parts}
			}
			continue
		}
		result[constraint.QualifiedTableName()] = tablePrimaryKey{
			name:       name,
			columns:    columns,
			parts:      parts,
			include:    slices.Clone(constraint.IncludeColumns),
			deferrable: constraint.Deferrable,
			initially:  constraint.Initially,
			method:     method,
			comment:    comment,
			facets:     constraint.Facets,

			withoutOverlaps: constraint.WithoutOverlaps,
		}
	}
	if described, _ := platform.Lookup(dialect); described.Comparison.GeneratedKeyIsColumnFlag {
		addFlaggedPrimaryKeys(result, dbSchema.Tables)
	}
	return result
}

// observedKeyParts is the parts of a key a read describes. On a target whose read
// says which columns are descending or indexed by a prefix
// ([descriptor.Comparison.PrimaryKeyParts]), a key read without parts has none of
// either, and each of its columns is stated ascending: a comparison takes a key
// with no parts for one whose source cannot state a direction.
func observedKeyParts(constraint catalog.Constraint, dialect string) []schemamodel.PrimaryKeyPart {
	var parts []schemamodel.PrimaryKeyPart
	for _, part := range constraint.PrimaryKeyParts {
		parts = append(parts, schemamodel.PrimaryKeyPart{Name: part.Name, Prefix: part.Prefix, Desc: part.Desc})
	}
	if described, _ := platform.Lookup(dialect); len(parts) > 0 || !described.Comparison.PrimaryKeyParts {
		return parts
	}
	for _, column := range constraint.ColumnNamesOrDefault() {
		parts = append(parts, schemamodel.PrimaryKeyPart{Name: column})
	}
	return parts
}

// addFlaggedPrimaryKeys adds the key of each table that the read leaves to the
// flags of several columns, as the Oracle reader leaves a key Oracle named
// itself. Written from the flags, a column at a time, the table gets one inline
// PRIMARY KEY for each, which Oracle refuses with ORA-02260, and nothing says
// in which order the key holds them.
func addFlaggedPrimaryKeys(keys map[string]tablePrimaryKey, tables []catalog.Table) {
	for _, table := range tables {
		if _, described := keys[table.QualifiedName()]; described {
			continue
		}
		if columns := table.FlaggedPrimaryKey(); len(columns) > 1 {
			keys[table.QualifiedName()] = tablePrimaryKey{columns: columns}
		}
	}
}

// keptPrimaryKeyName is the name a description gives the primary key
// constraint: the name the catalog holds where the dialect keeps one
// ([descriptor.Conversion.PrimaryKeyNames]), and none where the name is
// table_pkey, which a key declared without a name is given anyway, so the
// compact column spelling still reproduces it.
//
// Without it SQL Server's rich_pk reached the description unnamed, and a
// database built from it held rich_pkey: a DROP CONSTRAINT rich_pk written
// against the source failed against the copy (stokaro/ptah#7113).
func keptPrimaryKeyName(constraint catalog.Constraint, dialect string) string {
	described, _ := platform.Lookup(dialect)
	if !described.Conversion.PrimaryKeyNames || constraint.GeneratedName ||
		strings.TrimSpace(constraint.Name) == "" {
		return ""
	}
	if constraint.Name == constraint.TableName+"_pkey" && (!described.Conversion.ConstraintComments || constraint.Comment == "") {
		return ""
	}
	return constraint.Name
}

// generatedUniqueConstraintName reports whether a single-column UNIQUE carries
// the name its server would have made up, in which case the compact column
// spelling reproduces it exactly and nothing is lost by using it.
//
// The reader says so itself where the catalog or the table's own DDL shows it:
// SQLite reports `a TEXT UNIQUE` under the name of its backing index,
// sqlite_autoindex_t_1. Two more forms need no dialect to recognize:
// PostgreSQL names such a constraint `<table>_<column>_key`, and MySQL and
// MariaDB name it after the column. Anything else is a name somebody chose, and
// choosing one is the only reason to write a table-level constraint for a
// single column.
func generatedUniqueConstraintName(constraint catalog.Constraint, columns []string) bool {
	if len(columns) != 1 {
		return false
	}
	if constraint.GeneratedName {
		return true
	}
	name := strings.TrimSpace(constraint.Name)
	if name == "" {
		return true
	}
	return name == columns[0] || name == constraint.TableName+"_"+columns[0]+"_key"
}

// clearColumnUniqueForNamedConstraints stops a column carrying `unique = true`
// for a constraint the description now names on its own.
//
// Both spellings mean one constraint, so writing both would put two of them in
// the document and plan a duplicate on apply.
//
// A column keeps the flag when the flag is its own key: the catalog holds a
// UNIQUE over the column alone that no index or constraint of the description
// names, because [convertConstraint] left it to the flag. The named constraint
// is then a second key.
// Measured on PostgreSQL 18.6, `CREATE TABLE g2 (a int, UNIQUE (a))` and
// `ALTER TABLE g2 ADD UNIQUE (a)` build g2_a_key and g2_a_key1. Cleared for
// g2_a_key1, the flag takes g2_a_key out of the description, and a diff of the
// database with itself plans to drop it (stokaro/ptah#3819).
func clearColumnUniqueForNamedConstraints(
	database *schemamodel.Database,
	dbSchema *catalog.Database,
	tableStructNames map[string]string,
) {
	ownKeys := columnOwnUniqueKeys(database, dbSchema, tableStructNames)
	named := make(map[tableMemberKey]struct{}, len(database.Constraints))
	for _, constraint := range database.Constraints {
		if !strings.EqualFold(constraint.Type, "UNIQUE") || len(constraint.Columns) != 1 {
			continue
		}
		named[tableMemberKey{table: constraint.StructName, member: constraint.Columns[0]}] = struct{}{}
	}
	// A named unique INDEX covering the column describes the same object, and
	// the column's inline UNIQUE would be a second one. The two pools have to
	// be read together here for the same reason ownership is decided in one
	// place: an object moving between them must not change what the column
	// says. Measured on CockroachDB -- with the covering index owning the
	// object, clearing on constraints alone emitted `email text UNIQUE` beside
	// it and the replay grew an `a_email_key` the source never had
	// (stokaro/ptah#2589).
	for _, index := range database.Indexes {
		if !index.Unique || len(index.Fields) != 1 {
			continue
		}
		named[tableMemberKey{table: index.StructName, member: index.Fields[0]}] = struct{}{}
	}
	for i := range database.Fields {
		field := &database.Fields[i]
		key := tableMemberKey{table: field.StructName, member: field.Name}
		if _, own := ownKeys[key]; own {
			continue
		}
		if _, isNamed := named[key]; isNamed {
			field.Unique = false
		}
	}
}

// columnOwnUniqueKeys answers the columns whose `unique = true` stands for a
// key of their own, keyed by struct and column name: a UNIQUE over the column
// alone that no index or constraint of database describes by its name.
func columnOwnUniqueKeys(
	database *schemamodel.Database,
	dbSchema *catalog.Database,
	tableStructNames map[string]string,
) map[tableMemberKey]struct{} {
	described := make(map[tableMemberKey]struct{}, len(database.Indexes)+len(database.Constraints))
	for _, index := range database.Indexes {
		described[tableMemberKey{table: index.StructName, member: index.Name}] = struct{}{}
	}
	for _, constraint := range database.Constraints {
		described[tableMemberKey{table: constraint.StructName, member: constraint.Name}] = struct{}{}
	}
	own := make(map[tableMemberKey]struct{})
	for _, constraint := range dbSchema.Constraints {
		columns := constraint.ColumnNamesOrDefault()
		if !strings.EqualFold(constraint.Type, "UNIQUE") || len(columns) != 1 {
			continue
		}
		structName := structNameForTable(tableStructNames, constraint.QualifiedTableName(), constraint.TableName)
		if _, ok := described[tableMemberKey{table: structName, member: constraint.Name}]; ok {
			continue
		}
		own[tableMemberKey{table: structName, member: columns[0]}] = struct{}{}
	}
	return own
}

// convertConstraints converts the constraints no column and no index carries.
// besideColumn names, by table and constraint name, the single-column foreign
// keys a column does not carry; see [indexForeignKeysByColumn].
func convertConstraints(
	dbSchema *catalog.Database,
	tableStructNames map[string]string,
	indexDescribed, besideColumn map[tableMemberKey]struct{},
	caps capability.Capabilities,
) []schemamodel.Constraint {
	constraints := make([]schemamodel.Constraint, 0, len(dbSchema.Constraints))
	partitions := partitionTables(dbSchema)
	for _, dbConstraint := range dbSchema.Constraints {
		key := tableMemberKey{table: dbConstraint.QualifiedTableName(), member: dbConstraint.Name}
		if _, ok := indexDescribed[key]; ok {
			continue
		}
		if _, beside := besideColumn[key]; !beside && carriedByItsColumn(dbConstraint) {
			continue
		}
		// A partition's declaration has no column to carry a key.
		if !partitions[dbConstraint.QualifiedTableName()] && uniqueCarriedByItsColumn(dbConstraint) {
			continue
		}
		constraint, ok := convertConstraint(dbConstraint, tableStructNames)
		// A declaration states NOT VALID only where the target writes it.
		// Elsewhere, on SQL Server and Oracle, it describes the constraint
		// validated, and the comparison plans the validation.
		constraint.NotValid = constraint.NotValid && caps.Has(capability.AddConstraintNotValid)
		if ok && dbConstraint.Disabled && caps.Has(capability.DisabledConstraints) {
			// A declaration states a disabled constraint where the target
			// takes one, and names it, since the statement that disables
			// it does. Elsewhere it describes the constraint enabled, and
			// the comparison plans it so.
			constraint.Disabled, constraint.Name = true, dbConstraint.Name
		}
		if ok {
			constraints = append(constraints, constraint)
		}
	}
	return constraints
}

// carriedByItsColumn reports whether a constraint is a foreign key over at most
// one column, which the column carries unless another key over it does. A key
// the server has not validated, or holds disabled, is not: a column's
// reference has no room for NOT VALID, the disabled state, comments or owner
// facets, so each keeps it a constraint of the table. The column spelling
// table(column) also uses commas and parentheses as separators. Keep those
// names in the table constraint's list of identifiers.
func carriedByItsColumn(dbConstraint catalog.Constraint) bool {
	if !strings.EqualFold(dbConstraint.Type, "FOREIGN KEY") || len(dbConstraint.ColumnNamesOrDefault()) > 1 ||
		dbConstraint.NotValid || dbConstraint.Disabled || dbConstraint.Comment != "" || !dbConstraint.Facets.IsZero() {
		return false
	}
	columns := dbConstraint.ForeignColumnsOrDefault()
	return len(columns) == 0 || len(columns) == 1 && !strings.ContainsAny(columns[0], ",()")
}

// uniqueCarriedByItsColumn reports a UNIQUE the column's `unique = true` carries.
//
// A single-column UNIQUE is normally carried by the column's own `unique = true`,
// which is the compact spelling and the one a person writing a schema uses. That
// spelling has no room for a NAME, so a constraint somebody named was described
// without it and came back under the server's generated one --
// `customers_email_key` where the author had written `customers_email_uq`. A
// constraint name is an interface: it appears in every violation error the
// application sees (stokaro/ptah#2102).
//
// NULLS NOT DISTINCT is the exception: the column's `unique = true` has no room for
// it either, so such a key stays a constraint. Measured on PostgreSQL 18.6, `a int
// UNIQUE NULLS NOT DISTINCT` builds `<table>_a_key`, and described as the column's
// flag it compares equal to a plain UNIQUE (stokaro/ptah#3821). A deferrable key
// (stokaro/ptah#3824), a disabled key, a comment and an INCLUDE list are
// exceptions for the same reason: described as the flag, the database differs
// from itself, and applying the description drops the list.
func uniqueCarriedByItsColumn(dbConstraint catalog.Constraint) bool {
	columns := dbConstraint.ColumnNamesOrDefault()
	return strings.EqualFold(dbConstraint.Type, "UNIQUE") && len(columns) <= 1 && generatedUniqueConstraintName(dbConstraint, columns) &&
		!nullsNotDistinct(dbConstraint) && !dbConstraint.Deferrable && !dbConstraint.Disabled && len(dbConstraint.IncludeColumns) == 0 &&
		dbConstraint.Comment == "" && dbConstraint.Facets.IsZero()
}

func convertConstraint(dbConstraint catalog.Constraint, tableStructNames map[string]string) (schemamodel.Constraint, bool) {
	constraintType := strings.ToUpper(dbConstraint.Type)
	columns := dbConstraint.ColumnNamesOrDefault()
	switch constraintType {
	case "PRIMARY KEY":
		return schemamodel.Constraint{}, false
	case "FOREIGN KEY":
		// A key over one column reaches here only when its column carries
		// another; see convertConstraints.
	case "UNIQUE":
	case "CHECK":
		if dbConstraint.CheckClause == nil || strings.TrimSpace(*dbConstraint.CheckClause) == "" {
			return schemamodel.Constraint{}, false
		}
	default:
		return schemamodel.Constraint{}, false
	}

	return schemamodel.Constraint{
		Facets:          dbConstraint.Facets,
		StructName:      structNameForTable(tableStructNames, dbConstraint.QualifiedTableName(), dbConstraint.TableName),
		Name:            declaredConstraintName(dbConstraint),
		ServerNamed:     serverNamedConstraint(dbConstraint),
		Type:            constraintType,
		Table:           dbConstraint.QualifiedTableName(),
		UsingMethod:     derefString(dbConstraint.UsingMethod),
		CheckExpression: derefString(dbConstraint.CheckClause),
		Columns:         columns,
		IncludeColumns:  append([]string(nil), dbConstraint.IncludeColumns...),
		NullsDistinct:   cloneBoolPtr(dbConstraint.NullsDistinct),
		ForeignTable:    dbConstraint.QualifiedForeignTableName(),
		ForeignColumn:   firstString(dbConstraint.ForeignColumnsOrDefault()),
		ForeignColumns:  dbConstraint.ForeignColumnsOrDefault(),
		OnDelete:        derefString(dbConstraint.DeleteRule),
		OnUpdate:        derefString(dbConstraint.UpdateRule),
		Deferrable:      dbConstraint.Deferrable,
		Initially:       dbConstraint.Initially,
		Match:           dbConstraint.Match,
		NotEnforced:     dbConstraint.NotEnforced,
		WithoutOverlaps: dbConstraint.WithoutOverlaps,
		Period:          dbConstraint.Period,
		NotValid:        dbConstraint.NotValid,
		Comment:         dbConstraint.Comment,
		// The index backing this constraint is dropped above so the constraint
		// renders once; what that index needed does not go with it.
		Requires: slices.Clone(dbConstraint.Requires),
	}, true
}

// declaredConstraintName is the name a description gives a constraint: none
// for a UNIQUE or CHECK whose name the server chose, which the comparison pairs
// with an unnamed declaration by its columns or its condition. Written out, a
// name such as Oracle's SYS_C008800 creates a constraint of that name in
// another account, where the server may later choose the same name for one of
// its own and refuse it with ORA-02264.
func declaredConstraintName(dbConstraint catalog.Constraint) string {
	if serverNamedConstraint(dbConstraint) {
		return ""
	}
	return dbConstraint.Name
}

// serverNamedConstraint reports a UNIQUE or CHECK whose name the server chose,
// which a description leaves unnamed and marks
// [schemamodel.Constraint.ServerNamed]. Measured on SQL Server 2025, a table
// created with an unnamed CHECK (n > 0) holds CK__items__n__4AB81AF0; the
// description writes CHECK (([n]>(0))) with no name rather than the name Ptah
// writes for an unnamed CHECK of a schema file, so planned back against that
// database it pairs with the server's CHECK and renames nothing.
func serverNamedConstraint(dbConstraint catalog.Constraint) bool {
	return dbConstraint.GeneratedName && (strings.EqualFold(dbConstraint.Type, "UNIQUE") || strings.EqualFold(dbConstraint.Type, "CHECK"))
}

func constraintBackedIndexesByTable(
	dbSchema *catalog.Database,
	indexDescribed map[tableMemberKey]struct{},
	dialect string,
) map[tableMemberKey]struct{} {
	result := make(map[tableMemberKey]struct{}, len(dbSchema.Constraints))
	for _, constraint := range dbSchema.Constraints {
		key := tableMemberKey{table: constraint.QualifiedTableName(), member: constraint.Name}
		if _, ok := indexDescribed[key]; ok {
			// The index is the description this object keeps, so it is not
			// suppressed and the constraint is dropped instead.
			continue
		}
		// NamedAfterConstraint rather than ServerBacks: this pool matches on the
		// constraint's name, and the name is only evidence about the object for
		// the kinds named here. A foreign key's backing index shares the name on
		// MySQL, MariaDB and Spanner and still needs the column match the
		// comparator does, which this converter has no place to do.
		if indexbacking.NamedAfterConstraint(dialect, indexbacking.KindOf(constraint.Type)) {
			result[key] = struct{}{}
		}
	}
	return result
}

// indexDescribedUniques names the UNIQUE constraints whose same-named index is
// the fuller description of the same object.
//
// A unique constraint and its backing index are one object, and exactly one of
// them may be described: emitting both produces one name and two objects, which
// is worse than the loss it would fix. Which description is kept is decided
// here, once, and both pools consult the answer. Each side filtering the other
// independently is how the payload came to be dropped -- the same rule
// stokaro/ptah#1245 established for the comparator, applied to the description
// path (stokaro/ptah#2589).
//
// INCLUDE payload, visibility, and the index options a target's owner names
// (schemaprojection.ReadBack.UniqueIndexDetail), such as the MySQL family's,
// cannot be kept by the UNIQUE constraint representation. Describe such an
// object as an index so a DB read and rollback preserve the complete
// definition.
func indexDescribedUniques(dbSchema *catalog.Database, readBack schemaprojection.ReadBack) map[tableMemberKey]struct{} {
	covering := make(map[tableMemberKey]struct{})
	for _, index := range dbSchema.Indexes {
		if !index.IsUnique || index.IsPrimary || !uniqueNeedsIndexDescription(index, readBack) {
			continue
		}
		covering[tableMemberKey{table: index.QualifiedTableName(), member: index.Name}] = struct{}{}
	}
	if len(covering) == 0 {
		return nil
	}
	owned := make(map[tableMemberKey]struct{}, len(covering))
	for _, constraint := range dbSchema.Constraints {
		if !strings.EqualFold(constraint.Type, "UNIQUE") || len(constraint.IncludeColumns) != 0 {
			continue
		}
		key := tableMemberKey{table: constraint.QualifiedTableName(), member: constraint.Name}
		if _, ok := covering[key]; ok {
			owned[key] = struct{}{}
		}
	}
	return owned
}

func structNameForTable(tableStructNames map[string]string, qualifiedTableName, fallbackTableName string) string {
	if structName, ok := tableStructNames[qualifiedTableName]; ok {
		return structName
	}
	return modelName(fallbackTableName)
}

func cloneBoolPtr(value *bool) *bool {
	if value == nil {
		return nil
	}
	return new(*value)
}

func firstString(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

// replayedColumnSequences maps a column's owned sequence to the name its
// shorthand creates on replay. A table rename keeps the original sequence
// name, but a fresh SERIAL declaration derives the name from the new table.
// An explicit SEQUENCE NAME recreates the original sequence. Leave grants
// and revoked owner privileges on that catalog name.
func replayedColumnSequences(tables []catalog.Table) map[string]string {
	replayed := make(map[string]string)
	for _, table := range tables {
		for _, column := range table.Columns {
			if column.OwnedSequence == "" {
				continue
			}
			if _, _, named := pgname.SplitIdentitySequence(column.IdentityOptions); named {
				continue
			}
			replayed[catalog.QualifyTableName(table.Schema, column.OwnedSequence)] =
				catalog.QualifyTableName(table.Schema, pgname.Sequence(table.Name, column.Name))
		}
	}
	return replayed
}

// convertGrants describes live grant rows as declarations. A grant on
// a column's sequence follows [replayedColumnSequences].
//
// A row marked [catalog.Grant.IsPartialRevoke] is skipped, because it
// is not a grant: it SUBTRACTS a privilege from a broader grant, and only
// ClickHouse produces one. Describing it as a [schemamodel.Grant] would state the
// exact opposite of what the row says — a document telling an operator the role
// HOLDS a privilege the server records it as having lost — and applying that
// document would grant it for real.
//
// Skipping still leaves the broader grant the exception applies to, so the
// description over-states the role's privileges rather than inverting them.
// That is the safer of the two errors available: over-stating makes a
// comparison find the grant present and plan nothing, so the exception on the
// server survives, while dropping the broader grant as well would make the
// comparison plan a GRANT that wipes the exception out. Ptah's grant model has
// no shape for "this privilege except there", which is why
// [ptah.run/internal/clickhouserbac.ValidateLive] refuses to compare a
// managed role carrying one at all rather than leaving this function to
// approximate it.
func convertGrants(dbGrants []catalog.Grant, replayed map[string]string) []schemamodel.Grant {
	grants := make([]schemamodel.Grant, 0, len(dbGrants))
	for _, dbGrant := range dbGrants {
		if dbGrant.IsPartialRevoke || dbGrant.Implicit || dbGrant.Login || dbGrant.UndescribedObject || dbGrant.Wildcard {
			// An implicit row is what an object holds because it exists, which
			// the object's own declaration already implies. A login's grant
			// names an account no statement of the description creates, so
			// applied elsewhere it would be refused or reach another account.
			// A grant on an undescribed object names an object no statement
			// of the description creates, and is refused the same way.
			// A wildcard grant names a prefix rather than an object, and a
			// declaration has no spelling for one.
			continue
		}
		grants = append(grants, describedGrant(dbGrant, replayed))
	}
	return grants
}

// convertDeniedGrants describes the DENY rows of a read
// ([catalog.Grant.Denied]) as denied grants, so a description withholds what
// the database withholds. Left out, a description applied to another database
// gives a role every privilege a grant on the schema or a role membership
// carries there, the denied ones included.
func convertDeniedGrants(dbGrants []catalog.Grant) []schemamodel.Grant {
	denied := make([]schemamodel.Grant, 0)
	for _, dbGrant := range dbGrants {
		if !dbGrant.Denied {
			continue
		}
		grant := describedGrant(dbGrant, nil)
		grant.WithOption = false
		grant.GrantedBy = ""
		denied = append(denied, grant)
	}
	return denied
}

// describedGrant is the row of a read as a grant of the description.
func describedGrant(dbGrant catalog.Grant, replayed map[string]string) schemamodel.Grant {
	grant := schemamodel.Grant{
		Role:       dbGrant.Role,
		Privileges: []string{dbGrant.Privilege},
		WithOption: dbGrant.WithOption,
		GrantedBy:  dbGrant.GrantedBy,
	}
	_, objectKind := schemamodel.GrantObjectAttribute(dbGrant.ObjectType)
	switch {
	case strings.EqualFold(dbGrant.ObjectType, "DATABASE"):
		grant.OnDatabase = true
	case objectKind:
		grant.OnObject, grant.ObjectKind = dbGrant.QualifiedTarget(), dbGrant.ObjectType
	case strings.EqualFold(dbGrant.ObjectType, "SCHEMA"):
		grant.OnSchema = dbGrant.ObjectName
	case routineGrantObjectTypes[strings.ToUpper(dbGrant.ObjectType)]:
		grant.OnRoutine = dbGrant.QualifiedTarget()
		grant.RoutineArguments = dbGrant.Arguments
		grant.RoutineKind = strings.ToUpper(dbGrant.ObjectType)
	case strings.EqualFold(dbGrant.ObjectType, "SEQUENCE"):
		// PostgreSQL accepts GRANT ... ON TABLE for a sequence, so a sequence
		// described under OnTable still replays. The comparator keys a grant
		// by its object type, though, and the read reports SEQUENCE, so that
		// description would never match the row it was made from.
		grant.OnSequence = dbGrant.QualifiedTarget()
		if name, ok := replayed[grant.OnSequence]; ok {
			grant.OnSequence = name
		}
	default:
		grant.OnTable = dbGrant.QualifiedTarget()
		if dbGrant.Column != "" {
			grant.Columns = []string{dbGrant.Column}
		}
	}
	grant.Canonicalize()
	return grant
}

// revokedOwnerPrivileges describes the privileges an object's owner revoked from
// itself, as revoked grants. Without them a description replays the object with
// its owner holding what the database shows it gave up, and a comparison with a
// database where the owner holds the privilege has nothing to plan.
func revokedOwnerPrivileges(dbGrants []catalog.Grant, replayed map[string]string) []schemamodel.Grant {
	revoked := make([]schemamodel.Grant, 0)
	for _, dbGrant := range dbGrants {
		if dbGrant.OwnerRevoked() {
			revoked = append(revoked, describedGrant(dbGrant, replayed))
		}
	}
	return revoked
}

// routineGrantObjectTypes are the object types a catalog read reports for a
// privilege on a function or procedure.
var routineGrantObjectTypes = map[string]bool{"FUNCTION": true, "PROCEDURE": true}

// revokedPublicExecute describes the routines whose PUBLIC EXECUTE a catalog
// read shows was revoked, on a dialect whose descriptor states
// Conversion.ImplicitRoutineGrants.
//
// PostgreSQL gives PUBLIC EXECUTE on a routine when it is created, and the read
// reports that as an Implicit row until the routine's ACL is first written. A
// routine whose ACL was written and holds no PUBLIC EXECUTE had it revoked, and
// a description that said nothing about it would recreate the routine with the
// privilege back. So each such routine gets a revoked grant. A routine with no
// row at all is outside the read and is left alone.
//
// MySQL and MariaDB give PUBLIC nothing on a routine, and a role's grant on
// one is no sign of a revoke: without the gate, a checkpoint of a history that
// grants EXECUTE on f1 writes `REVOKE EXECUTE ON FUNCTION f1 FROM PUBLIC`,
// which MySQL answers with ERROR 1403.
func revokedPublicExecute(dbGrants []catalog.Grant, dialect string) []schemamodel.Grant {
	if described, _ := platform.Lookup(dialect); !described.Conversion.ImplicitRoutineGrants {
		return nil
	}
	type routine struct{ kind, target, arguments string }
	held := make(map[routine]bool)
	var order []routine
	for _, dbGrant := range dbGrants {
		kind := strings.ToUpper(dbGrant.ObjectType)
		if !routineGrantObjectTypes[kind] {
			continue
		}
		key := routine{kind: kind, target: dbGrant.QualifiedTarget(), arguments: dbGrant.Arguments}
		if _, seen := held[key]; !seen {
			order = append(order, key)
			held[key] = false
		}
		if dbGrant.Role == "PUBLIC" && strings.EqualFold(dbGrant.Privilege, "EXECUTE") {
			held[key] = true
		}
	}
	revoked := make([]schemamodel.Grant, 0)
	for _, key := range order {
		if held[key] {
			continue
		}
		revoked = append(revoked, schemamodel.Grant{
			Role:             "PUBLIC",
			Privileges:       []string{"EXECUTE"},
			OnRoutine:        key.target,
			RoutineArguments: key.arguments,
			RoutineKind:      key.kind,
		})
	}
	return revoked
}

// foreignKeyInfo holds the field-level pieces reconstructed from a database
// FOREIGN KEY constraint.
type foreignKeyInfo struct {
	name     string // constraint name
	foreign  string // "table(column)" reference
	onDelete string // ON DELETE action (NO ACTION normalized away later)
	onUpdate string // ON UPDATE action
	// deferrable and initially carry the deferral the catalog reported, so a
	// single-column foreign key read back off a live server keeps the property
	// the schema declared (stokaro/ptah#1624).
	deferrable bool
	initially  string
	// match and notEnforced carry the MATCH type and enforcement, for the
	// same reason (stokaro/ptah#3853).
	match       string
	notEnforced bool
}

type tableMemberKey struct {
	table  string
	member string
}

// columnForeignKeys is where the database's single-column foreign keys go in
// the model.
type columnForeignKeys struct {
	// byColumn is the key each column carries, by table and column.
	byColumn map[tableMemberKey]foreignKeyInfo
	// besideColumn names, by table and constraint name, the other keys over a
	// column that already carries one. They stay constraints of the table.
	besideColumn map[tableMemberKey]struct{}
}

// indexForeignKeysByColumn decides which single-column FOREIGN KEY each column
// carries. Multi-column keys are not field-level and are left to
// [convertConstraints].
//
// A column carries one key. PostgreSQL 18.6 and MySQL 8.4.11 build two keys
// over one column when a table declares both, so a column with more than one
// carries the key whose name sorts first, and the rest stay constraints of the
// table. Carried on the column alone, the second key would be lost, and a
// database compared with itself would plan to drop one (stokaro/ptah#3873).
func indexForeignKeysByColumn(dbSchema *catalog.Database) columnForeignKeys {
	byColumn := make(map[tableMemberKey][]catalog.Constraint)
	for _, c := range dbSchema.Constraints {
		// A key the server has not validated stays a constraint of the table:
		// a column's reference has no room for NOT VALID.
		if !carriedByItsColumn(c) || c.ColumnName == "" || c.ForeignTable == nil ||
			len(c.ColumnNamesOrDefault()) != 1 {
			continue
		}
		column := tableMemberKey{table: c.QualifiedTableName(), member: c.ColumnName}
		byColumn[column] = append(byColumn[column], c)
	}
	result := columnForeignKeys{
		byColumn:     make(map[tableMemberKey]foreignKeyInfo, len(byColumn)),
		besideColumn: make(map[tableMemberKey]struct{}),
	}
	for column, keys := range byColumn {
		slices.SortFunc(keys, func(a, b catalog.Constraint) int { return strings.Compare(a.Name, b.Name) })
		result.byColumn[column] = columnForeignKey(keys[0])
		for _, beside := range keys[1:] {
			result.besideColumn[tableMemberKey{table: column.table, member: beside.Name}] = struct{}{}
		}
	}
	return result
}

// columnForeignKey is the field-level description of a single-column key.
func columnForeignKey(c catalog.Constraint) foreignKeyInfo {
	foreignTable := c.QualifiedForeignTableName()
	foreignColumn := ""
	if foreignColumns := c.ForeignColumnsOrDefault(); len(foreignColumns) == 1 {
		foreignColumn = foreignColumns[0]
	}
	foreign := foreignTable
	if foreignColumn != "" {
		foreign = foreignTable + "(" + foreignColumn + ")"
	}
	// An ON DELETE column list on a one-column key can name only that
	// column, which is what no list means, so the field needs none.
	return foreignKeyInfo{
		name:        c.Name,
		foreign:     foreign,
		onDelete:    derefString(c.DeleteRule),
		onUpdate:    derefString(c.UpdateRule),
		deferrable:  c.Deferrable,
		initially:   c.Initially,
		match:       c.Match,
		notEnforced: c.NotEnforced,
	}
}

// derefString returns the pointed-to string or "" when nil.
func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// modelName capitalizes each part of a table or column name. Only the
// first rune changes, so initialisms in the rest of the name stay intact.
func modelName(name string) string {
	var result strings.Builder
	for part := range strings.SplitSeq(name, "_") {
		if part == "" {
			continue
		}
		first, size := utf8.DecodeRuneInString(part)
		result.WriteRune(unicode.ToUpper(first))
		result.WriteString(part[size:])
	}
	return result.String()
}

// nullsNotDistinct reports whether a UNIQUE treats NULLs as equal.
func nullsNotDistinct(constraint catalog.Constraint) bool {
	return constraint.NullsDistinct != nil && !*constraint.NullsDistinct
}

// partitionTables names the tables a facet says take their columns from a parent.
func partitionTables(database *catalog.Database) map[string]bool {
	partitions := make(map[string]bool)
	for _, table := range database.Tables {
		if _, _, found := schemaext.ParentTableOf(table.Facets); found {
			partitions[table.QualifiedName()] = true
		}
	}
	return partitions
}

// withoutPartitionCopies leaves out what a partition holds from its parent: the
// copy of a key, a foreign key or a check, and the copy of an index. The server
// makes them when the partition is created or the parent changes, so a description
// that declares them replays `constraint ... already exists`. What a partition
// declares for itself stays. The input is not changed.
func withoutPartitionCopies(database *catalog.Database) *catalog.Database {
	partitions := partitionTables(database)
	if len(partitions) == 0 {
		return database
	}
	filtered := *database
	filtered.Constraints = slices.DeleteFunc(slices.Clone(database.Constraints), func(constraint catalog.Constraint) bool {
		return constraint.Inherited && partitions[constraint.QualifiedTableName()]
	})
	filtered.Indexes = slices.DeleteFunc(slices.Clone(database.Indexes), func(index catalog.Index) bool {
		return index.PartitionAttached && partitions[index.QualifiedTableName()]
	})
	return &filtered
}

// tableStorageOverrides records an explicit row format, including the
// compression needed to replay MySQL index hints in older snapshots.
func tableStorageOverrides(table catalog.Table) map[string]map[string]string {
	if table.RowFormat == "" || !table.RowFormatExplicit && !strings.EqualFold(table.RowFormat, "Compressed") {
		return nil
	}
	overrides := make(map[string]map[string]string)
	for _, described := range platform.Dialects().Dialects() {
		if described.Conversion.RowFormatProperty {
			overrides[described.Name] = map[string]string{"row_format": strings.ToUpper(table.RowFormat)}
		}
	}
	return overrides
}

func uniqueNeedsIndexDescription(index catalog.Index, readBack schemaprojection.ReadBack) bool {
	if len(index.IncludeColumns) > 0 || index.Invisible {
		return true
	}
	return readBack != nil && readBack.UniqueIndexDetail(index)
}
