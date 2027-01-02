// Package goschematodb converts Ptah's desired-schema IR into the DB schema
// shape used by schema comparison. It sits with the other representation
// conversions under internal/convert and serves the comparisons whose current
// side is another desired-schema document rather than a live database reader:
// the file-to-file schema diff and schemadiff.CompareSchemas.
package goschematodb

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/core/schemaprojection"
	"ptah.run/internal/autoincrement"
	"ptah.run/internal/columnkey"
	"ptah.run/internal/columnsequence"
	"ptah.run/internal/convert/features"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/indexkey"
	"ptah.run/internal/mssqlindex"
	"ptah.run/internal/mssqlmode"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlitekey"
	"ptah.run/internal/tableref"
)

// ToDBSchema converts Ptah's desired-schema IR into the DB schema shape used by
// schema comparison. It is intended for comparisons where the current side is
// another desired-schema document -- a local file-to-file diff, or two
// in-memory schemas -- and no live database reader is involved.
//
// dialect names the target the converted schema will be compared under. It
// decides how the one goschema field that carries two concepts is unpacked:
// schemamodel.Index.Type is the PostgreSQL access method on a PostgreSQL-family
// target and the ClickHouse data-skipping-index type on ClickHouse, and the DB
// shape keeps those apart in Method and Type. On a PostgreSQL-family target it
// also adds the EXECUTE that PUBLIC holds on every declared routine the
// document does not revoke it from, because a database built from the document
// would hold it. The target must be registered in runtime. Named feature
// objects and facets use its batched conversion service; a failed conversion
// returns no schema. An index takes the kind, the NULLS orders and the
// predicate the target's table preparation states for it, the spelling the
// comparison reads a declared index in, so a document compared with itself
// plans nothing; a target with indexed tables needs a preparation service.
//
// The target's creation projection predicts what the server decides at
// CREATE, such as a MySQL table's default collation, from the target
// descriptor's static facts; see [ToDBSchemaOn] for a server's own.
func ToDBSchema(ctx context.Context, db *schemamodel.Database, dialect string, runtime Runtime) (*catalog.Database, error) {
	return ToDBSchemaOn(ctx, db, dialect, runtime, ServerFacts{})
}

// ServerFacts are the facts of the server a document is projected for that a
// prediction of its CREATE reads: the default collation of each character set
// and the character set each alias names, in the shape of
// [catalog.Database.CharsetDefaultCollations] and
// [catalog.Database.CharsetAliases]. A caller that read a server, such as a
// dev database, hands its read. A nil CharsetDefaultCollations selects the
// target descriptor's static table, and a nil CharsetAliases the descriptor's
// aliases.
type ServerFacts struct {
	CharsetDefaultCollations map[string]string
	CharsetAliases           map[string]string
}

// ToDBSchemaOn converts db as [ToDBSchema] does, predicting the server's
// choices from facts. The result carries the facts the prediction read, the
// descriptor's table where facts named none, so a comparison against it
// resolves the other side's declaration from the same facts.
func ToDBSchemaOn(ctx context.Context, db *schemamodel.Database, dialect string, runtime Runtime, facts ServerFacts) (*catalog.Database, error) {
	converted, err := toDBSchemasOn(ctx, []*schemamodel.Database{db}, dialect, runtime, facts)
	if err != nil {
		return nil, err
	}
	return converted[0], nil
}

// withDescriptorDefaults is facts with the target descriptor's static
// character set defaults where facts names none.
func withDescriptorDefaults(facts ServerFacts, target string) ServerFacts {
	if facts.CharsetDefaultCollations == nil {
		described, _ := platform.Lookup(target)
		facts.CharsetDefaultCollations = described.Columns.CollationNames.CharsetDefaults
	}
	return facts
}

// ToDBSchemas converts each database as [ToDBSchema] converts it alone, and
// asks the target's creation projection, table preparation and conversion
// services once for all of them rather than once for each. Each service
// predicts, prepares and converts each table and each value on its own, so
// sharing the calls changes no database's result; a migration that projects the removal of each table it creates
// converts one document per table, and through a provider each call is a round
// trip. The databases must not declare the same table, which a target refuses
// in one batch. The result holds one database per input, in order; an error
// returns none.
func ToDBSchemas(ctx context.Context, dbs []*schemamodel.Database, dialect string, runtime Runtime) ([]*catalog.Database, error) {
	return toDBSchemasOn(ctx, dbs, dialect, runtime, ServerFacts{})
}

// toDBSchemasOn converts dbs as [ToDBSchemas] does, predicting from facts.
func toDBSchemasOn(ctx context.Context, dbs []*schemamodel.Database, dialect string, runtime Runtime, facts ServerFacts) ([]*catalog.Database, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	selected, err := runtime.ResolveTarget(dialect)
	if err != nil {
		return nil, err
	}
	dialect = selected.Name()
	facts = withDescriptorDefaults(facts, dialect)
	sources := make([]*schemamodel.Database, len(dbs))
	for i, db := range dbs {
		if db == nil {
			db = &schemamodel.Database{}
		}
		sources[i] = db
	}
	declared, prepared, err := prepareSourceTableSets(ctx, sources, dialect, runtime, facts)
	if err != nil {
		return nil, err
	}
	outs := make([]*catalog.Database, len(declared))
	lowered := make([]*schemamodel.Database, len(declared))
	parts := make([]features.Part, len(declared))
	for i := range declared {
		db, out, err := describeDatabase(ctx, declared[i], prepared[i], dialect, runtime, facts)
		if err != nil {
			return nil, err
		}
		out.CharsetDefaultCollations, out.CharsetAliases = maps.Clone(facts.CharsetDefaultCollations), maps.Clone(facts.CharsetAliases)
		out.Predicted = true
		outs[i], lowered[i] = out, db
		parts[i] = features.Part{Objects: db.FeatureObjects, Coverage: db.FeatureCoverage, Destinations: out.FacetSlots()}
	}
	if err := applyPreparedIndexes(ctx, outs, lowered, dialect, runtime); err != nil {
		return nil, err
	}
	converted, err := features.ConvertParts(ctx, runtime, dialect, schemaext.Desired, schemaext.Observed, parts)
	if err != nil {
		return nil, err
	}
	for i, out := range outs {
		out.FeatureObjects, out.FeatureCoverage = converted[i].Objects, converted[i].Coverage
		out.RoutineUses = routineUses(out, identifier.ForDialect(dialect))
		if err := applyCreationObservations(out, prepared[i], identifier.ForDialect(dialect), dialect); err != nil {
			return nil, err
		}
	}
	return outs, nil
}

// describeDatabase lowers a database whose tables are prepared and describes
// it the way the target's reader would, every feature value still in its
// desired representation. It returns the lowered database, whose feature values
// the caller converts into the description's facet slots.
func describeDatabase(ctx context.Context, db *schemamodel.Database, prepared []schemaprojection.TableCreation, dialect string, runtime Runtime, facts ServerFacts) (*schemamodel.Database, *catalog.Database, error) {
	// The target holds the values a field overrides for it, not the declared
	// ones, and it reports a type apart from the attributes the type's text
	// carries. The comparison reads the desired side the same way, by the same
	// server facts.
	effective := *db
	effective.Fields = schemaprep.ComparedFields(db.Fields, dialect, facts.CharsetAliases, facts.CharsetDefaultCollations)
	// The type of a column is SQL text on the current side, so a name a Go
	// annotation or a YAML document writes without quotes is written with them.
	if described, found := platform.Lookup(dialect); found && described.Comparison.QualifiedTypeNames {
		effective.Fields = schemaprep.QualifyFieldUserTypes(effective.Fields, schemaprep.DeclaredUserTypes{
			Enums: db.Enums, Defined: schemaext.DefinedTypes(db.FeatureObjects),
		}, dialect)
	}
	db = &effective
	// A document converted to stand for a database holds what the target's
	// reader would report, such as the unique index YDB holds for a UNIQUE
	// constraint. No database is read, so nothing is adopted from one.
	db, err := runtime.LowerDesired(ctx, schemapreparation.LoweringRequest{
		Target: dialect, Desired: db, Capabilities: capability.ForDialect(dialect), Semantics: identifier.ForDialect(dialect),
	})
	if err != nil {
		return nil, nil, err
	}
	// A target without standalone enums builds an enum column inline, and a
	// read reports what it built: enum('a','b') on MySQL and MariaDB, a text
	// column with a CHECK on SQLite, SQL Server and Oracle. The comparison
	// lowers the declared side by the same function.
	if schemaprep.InlineEnumDialect(dialect) {
		lowered := *db
		lowered.Fields = schemaprep.LowerInlineEnums(db.Fields, db.Enums, dialect)
		db = &lowered
	}

	tableByStruct := make(map[string]schemamodel.Table, len(db.Tables))
	for _, table := range db.Tables {
		tableByStruct[table.StructName] = table
	}
	readBack, err := runtime.ReadBack(dialect)
	if err != nil {
		return nil, nil, err
	}

	out := &catalog.Database{
		Facets:           db.Facets,
		Schemas:          SchemaEntries(db.Schemas),
		Tables:           toDBTables(db.Tables, db.Fields, db.RLSEnabledTables, dialect, readBack),
		Enums:            toDBEnums(db.Enums),
		Indexes:          toDBIndexes(db.Indexes, tableByStruct, dialect, readBack),
		Constraints:      toDBConstraints(db, tableByStruct, dialect),
		Functions:        toDBFunctions(db.Functions),
		DefinedTypes:     slices.Clone(db.DefinedTypes),
		FullTextCatalogs: slices.Clone(db.FullTextCatalogs),
		FullTextIndexes:  slices.Clone(db.FullTextIndexes),
		Dictionaries:     slices.Clone(db.Dictionaries),
		Sequences:        toDBSequences(db.Sequences),
		Views:            toDBViews(db.Views),
		MatViews:         toDBMaterializedViews(db.MaterializedViews),
		// The owner a document declares for a view is the owner the database
		// it stands for holds, so a file compared with itself plans no OWNER TO.
		ObjectOwners: toDBObjectOwners(db.Views, db.MaterializedViews),
		Triggers:     toDBTriggers(db.Triggers, tableByStruct),
		RLSPolicies:  toDBRLSPolicies(db.RLSPolicies),
		Roles:        toDBRoles(db.Roles),
		Grants:       toDBGrants(db, dialect),

		RoleMemberships: toDBRoleMemberships(db.Roles),
		// A default privilege is an object family of its own rather than an
		// attribute of a grant. Without this line the declaration still parses
		// and the model still carries it, while this side of a file-to-file
		// comparison reports none, so the diff plans the same ALTER DEFAULT
		// PRIVILEGES on every run and never converges.
		// A file-to-file comparison uses this side as the current state, and a
		// document that declared its own limits declares them here too
		// (stokaro/ptah#1276).
		NotDescribed: db.NotDescribed,
	}
	applyTablePrimaryKeys(out, db.Tables)
	applyConstraintPrimaryKeys(out)
	applyPreparedColumnKeys(out, prepared)
	applyPredictedCollations(out, prepared)
	if err := features.RequireFacetPreservation(db.FacetSlots(), out.FacetSlots()); err != nil {
		return nil, nil, err
	}
	return db, out, nil
}

// SchemaEntries converts declared schema entries to the catalog's, as a
// converted database lists them: the name, comment, character set, collation
// and facets each declaration carries.
func SchemaEntries(schemas []schemamodel.Schema) []catalog.Schema {
	out := make([]catalog.Schema, 0, len(schemas))
	for _, schema := range schemas {
		out = append(out, catalog.Schema{
			Facets:  schema.Facets,
			Name:    schema.Name,
			Comment: schema.Comment,
			Charset: schema.Charset,
			Engine:  schema.Engine,
			Collate: schema.Collate,
		})
	}
	return out
}

func toDBTables(
	tables []schemamodel.Table,
	fields []schemamodel.Field,
	rlsEnabledTables []schemamodel.RLSEnabledTable,
	dialect string,
	readBack schemaprojection.ReadBack,
) []catalog.Table {
	fieldsByStruct := make(map[string][]schemamodel.Field)
	for _, field := range fields {
		fieldsByStruct[field.StructName] = append(fieldsByStruct[field.StructName], field)
	}

	out := make([]catalog.Table, 0, len(tables))
	for _, table := range tables {
		enablement, rlsEnabled := tableRLSEnablement(table, rlsEnabledTables)
		var projections []catalog.Projection
		for _, projection := range table.Projections {
			projections = append(projections, catalog.Projection(projection))
		}
		var assumptions []catalog.Assumption
		for _, assumption := range table.Assumptions {
			assumptions = append(assumptions, catalog.Assumption(assumption))
		}
		out = append(out, catalog.Table{
			Facets:      table.Facets,
			Mode:        table.Mode,
			Projections: projections,
			Assumptions: assumptions,
			Name:        table.Name,
			Schema:      table.Schema,
			Type:        "TABLE",
			Comment:     table.Comment,
			RowFormat:   table.Overrides[platform.NormalizeDialect(dialect)]["row_format"],
			Columns:     toDBColumns(table, fieldsByStruct[table.StructName], dialect, readBack),
			RLSEnabled:  rlsEnabled,
			RLSForced:   rlsEnabled && enablement.Forced,
		})
	}
	return out
}

// tableRLSEnablement finds the enablement a table declares, if any. Both flags
// the catalog carries -- enabled and forced -- are read off the one entry this
// finds, so the two cannot be matched to different declarations.
func tableRLSEnablement(
	table schemamodel.Table,
	enabledTables []schemamodel.RLSEnabledTable,
) (schemamodel.RLSEnabledTable, bool) {
	index := slices.IndexFunc(enabledTables, func(enabled schemamodel.RLSEnabledTable) bool {
		return enabled.StructName != "" && enabled.StructName == table.StructName ||
			enabled.Table == table.QualifiedName() ||
			table.Schema == "" && enabled.Table == table.Name
	})
	if index < 0 {
		return schemamodel.RLSEnabledTable{}, false
	}
	return enabledTables[index], true
}

// toDBColumns describes a table's columns the way the server would report
// them.
//
// A key column is NOT NULL on the server whatever it declares -- on SQLite,
// depending on the table's shape -- and the comparison normalizes the desired
// side to that answer. A schema file read as the current side of a diff keeps
// `id bigint PRIMARY KEY` as a nullable field, so without the same answer here
// the same file compared with itself planned SET NOT NULL on every key column
// (stokaro/ptah#3658).
func toDBColumns(table schemamodel.Table, fields []schemamodel.Field, dialect string, readBack schemaprojection.ReadBack) []catalog.Column {
	keyColumns := sqlitekey.KeyColumns(table, fields)
	described, _ := platform.Lookup(dialect)
	conversion := described.Conversion
	// A literal is held as a catalog reports it, with each backslash doubled
	// where a backslash in a string is an escape, as MySQL reports it.
	literalAsRead := defaultlit.AsRead
	if described.Lexical.BackslashEscapes {
		literalAsRead = defaultlit.AsReadEscaped
	}
	out := make([]catalog.Column, 0, len(fields))
	for i, field := range fields {
		if sqlitekey.KeyColumnIsNotNull(dialect, table, keyColumns, field) ||
			autoincrement.NotNull(field, described.Columns) {
			field.Nullable = false
		}
		column := toDBColumn(field, i+1, literalAsRead)
		column.IsAutoIncrement = autoincrement.DeclaredOn(field, dialect)
		// A target that builds every auto-increment column as an identity
		// column reports the generation of each, and the comparison reads it.
		if described.Comparison.AutoIncrementIdentity {
			column.IdentityGeneration = autoincrement.Generation(field)
		}
		// A target that stores a declared type as another reports the one it
		// stores: Oracle a TEXT column as a CLOB, CockroachDB an INT column at
		// its integer width. The comparison folds the declared side the same
		// way, so a declared type kept here compared unequal to itself and
		// planned a change for every such column. The target's owner answers
		// (schemaprojection.ReadBack).
		if readBack != nil {
			if stored, ok := readBack.ColumnType(field.Type); ok {
				column.DataType = stored
				column.ColumnType = stored
			}
		}
		if conversion.OwnedSequences {
			column.OwnedSequence, _ = columnsequence.Declared(table.Name, field)
		}
		out = append(out, column)
	}
	return out
}

// toDBColumn describes field as a read reports it, with a literal default
// written by literalAsRead.
func toDBColumn(field schemamodel.Field, ordinal int, literalAsRead func(columnType, value string) string) catalog.Column {
	nullable := "NO"
	if field.Nullable {
		nullable = "YES"
	}
	column := catalog.Column{
		Facets:     field.Facets,
		Name:       field.Name,
		DataType:   field.Type,
		ColumnType: field.Type,
		// A type a declaration names in the target engine's own words is one
		// a catalog would report, and the comparison reads it so rather than
		// as a portable name to map. Without it, a comparison of two SQL
		// Server files under ptah-compat mapped the current side's varchar(20)
		// to nvarchar(20) and planned nothing for a change to nvarchar(20). A type
		// written as raw SQL is in the engine's words too.
		TypeIsDeclaredText: field.TypeIsDeclaredText || field.TypeRawSQL,
		IsNullable:         nullable,
		// A description's own name for the NOT NULL, so a comparison between
		// two descriptions sees it the way it sees one read from a catalog.
		NotNullConstraintName: field.NotNullConstraintName,
		OrdinalPosition:       ordinal,
		IsAutoIncrement:       autoincrement.Declared(field),
		IdentityGeneration:    strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(field.IdentityGeneration), " ", "_")),
		IsPrimaryKey:          field.Primary,
		IsUnique:              field.Unique,
		Collate:               field.Collate,
		EffectiveCollate:      field.Collate,
		// The column's own comment, which a read reports beside it. Without
		// it, a schema file compared with itself planned the comment again
		// on every commented column.
		Comment:       field.Comment,
		GeneratedKind: field.GeneratedKind,
		// The start and the increment a declaration gives an identity or a
		// Serial, which a YDB comparison reads a Serial's sequence by: a
		// description compared with itself has to find them equal.
		IdentityStart:     field.IdentityStart,
		IdentityIncrement: field.IdentityIncrement,
		// And the rest of an identity's options, which a description read
		// from a PostgreSQL-family catalog carries, so it converts back the
		// way it was read.
		IdentityOptions: field.IdentityOptions,
		// The type a read found the column's sequence to have, where it is
		// not the column's, so a read converts back the way it was read.
		OwnedSequenceType: field.OwnedSequenceType,
	}
	if field.DefaultSet {
		// A literal is held as a catalog reports it ([defaultlit.AsRead]): the
		// bare `x` a struct tag declares on a text column is the string `'x'`.
		// Held bare, a description of the literal `1 + 2` reads like the
		// expression `(1 + 2)`, and a comparison takes the two for one default.
		column.ColumnDefault = new(literalAsRead(field.Type, field.Default))
	} else if field.DefaultExpr != "" {
		column.ColumnDefault = new(field.DefaultExpr)
	}
	if column.ColumnDefault != nil {
		column.DefaultConstraintName = field.DefaultConstraintName
	}
	if field.GeneratedExpression != "" {
		column.GeneratedExpression = new(field.GeneratedExpression)
	}
	return column
}

func applyTablePrimaryKeys(schema *catalog.Database, tables []schemamodel.Table) {
	primaryByTable := make(map[string]map[string]struct{})
	for _, table := range tables {
		if len(table.PrimaryKey) == 0 {
			continue
		}
		columns := make(map[string]struct{}, len(table.PrimaryKey))
		for _, column := range table.PrimaryKey {
			columns[column] = struct{}{}
		}
		primaryByTable[table.QualifiedName()] = columns
	}
	for tableIdx, table := range schema.Tables {
		columns := primaryByTable[table.QualifiedName()]
		if len(columns) == 0 {
			continue
		}
		for columnIdx, column := range table.Columns {
			if _, ok := columns[column.Name]; ok {
				schema.Tables[tableIdx].Columns[columnIdx].IsPrimaryKey = true
			}
		}
	}
}

// applyConstraintPrimaryKeys marks the columns of every PRIMARY KEY declared
// as a table constraint, as a read marks the columns of the key it reports.
//
// A key declared through the table or a field is marked where its columns are
// described. One declared as a constraint was left unmarked, and dbschematogo
// reads a single-column key from the column's mark: converted back, the
// declaration had no primary key, and the plan dropped the one it came from.
func applyConstraintPrimaryKeys(schema *catalog.Database) {
	for _, constraint := range schema.Constraints {
		if !strings.EqualFold(constraint.Type, "PRIMARY KEY") {
			continue
		}
		columns := constraint.ColumnNamesOrDefault()
		for tableIdx, table := range schema.Tables {
			if table.QualifiedName() != constraint.QualifiedTableName() {
				continue
			}
			for columnIdx, column := range table.Columns {
				if slices.Contains(columns, column.Name) {
					schema.Tables[tableIdx].Columns[columnIdx].IsPrimaryKey = true
				}
			}
		}
	}
}

func toDBEnums(enums []schemamodel.Enum) []catalog.Enum {
	out := make([]catalog.Enum, 0, len(enums))
	for _, enum := range enums {
		out = append(out, catalog.Enum{
			Facets:  enum.Facets,
			Name:    enum.Name,
			Schema:  enum.Schema,
			Values:  append([]string(nil), enum.Values...),
			Comment: enum.Comment,
		})
	}
	return out
}

// toDBIndexes converts desired-state indexes into the DB shape.
//
// Everything the comparator reads has to survive this hop. Before issue #1272
// the access method, the structured key parts and the INCLUDE payload were
// dropped here, which was invisible only because the PostgreSQL comparator
// ignored all three; once it started reading them, a `schema diff` whose
// --from side is a local file would have reported a rebuild for every index
// carrying any of them against the database it was inspected from.
func toDBIndexes(
	indexes []schemamodel.Index,
	tables map[string]schemamodel.Table,
	dialect string,
	readBack schemaprojection.ReadBack,
) []catalog.Index {
	out := make([]catalog.Index, 0, len(indexes))
	for _, index := range indexkey.ReadTexts(indexes, dialect) {
		tableName, schema := indexTable(index.StructName, index.TableName, tables)
		out = append(out, catalog.Index{
			Facets:         index.Facets,
			Name:           index.Name,
			TableName:      tableName,
			Schema:         schema,
			Columns:        append([]string(nil), index.Fields...),
			Parts:          toDBIndexParts(index.Parts, index.Fields, index.Operator),
			IsUnique:       index.Unique,
			Condition:      index.Condition,
			Comment:        index.Comment,
			Invisible:      index.Invisible,
			NullsDistinct:  clonePtr(index.NullsDistinct),
			Method:         indexAccessMethod(index.Type, dialect, readBack),
			IncludeColumns: append([]string(nil), index.IncludeColumns...),
			StorageParams:  maps.Clone(index.StorageParams),
			Requires:       slices.Clone(index.Requires),
		})
	}
	return out
}

// indexAccessMethod reports schemamodel.Index.Type as an access method only where
// that is what it means. On the PostgreSQL family the type is the access
// method, and on YDB it carries how the index is maintained, synchronously or
// not, which the YDB comparison reads from Method on the current side
// (descriptor.Conversion.IndexTypeIsMethod). On ClickHouse the selected owner
// consumes the field as the data-skipping-index type, a facet rather than an
// access method. Where a read reports something else, the target's owner says
// what (schemaprojection.ReadBack): a MySQL-family read reports INDEX_TYPE,
// and the comparison reads the index's kind and method from it, so left empty
// a declared FULLTEXT or SPATIAL index compared with its own conversion read
// as a plain one and was dropped and added again.
func indexAccessMethod(indexType, dialect string, readBack schemaprojection.ReadBack) string {
	if mssqlmode.Enabled(dialect) && mssqlindex.Special(indexType) {
		return indexType
	}
	if described, _ := platform.Lookup(dialect); described.Conversion.IndexTypeIsMethod {
		return indexType
	}
	if readBack != nil {
		if method, ok := readBack.IndexMethod(indexType); ok {
			return method
		}
	}
	return ""
}

// toDBIndexParts converts structured key parts, resolving the index-level
// operator class the way the renderer applies it: a part without its own class
// inherits the index's, so the DB shape -- which has no index-level slot --
// records the resolved value per part.
//
// An index that names its columns as Fields and an operator class for the
// whole index has no parts to carry the class, so each column becomes a part
// that holds it, as a read reports the class of every key. Without them the
// class was lost, and a GIN index on gin_trgm_ops compared with its own
// conversion was dropped and created again.
func toDBIndexParts(parts []schemamodel.IndexPart, fields []string, indexOperator string) []catalog.IndexPart {
	if len(parts) == 0 && strings.TrimSpace(indexOperator) != "" {
		for _, field := range fields {
			parts = append(parts, schemamodel.IndexPart{Name: field})
		}
	}
	if len(parts) == 0 {
		return nil
	}
	converted := make([]catalog.IndexPart, len(parts))
	for position, part := range parts {
		operator := part.Operator
		if operator == "" {
			operator = indexOperator
		}
		converted[position] = catalog.IndexPart{
			Name:       part.Name,
			Expr:       part.Expr,
			Operator:   operator,
			Prefix:     part.Prefix,
			Desc:       part.Desc,
			Collation:  part.Collation,
			Sharding:   part.Sharding,
			NullsOrder: part.NullsOrder,
		}
	}
	return converted
}

func toDBConstraints(declared *schemamodel.Database, tables map[string]schemamodel.Table, dialect string) []catalog.Constraint {
	tablesList, fields, constraints := declared.Tables, declared.Fields, declared.Constraints
	members := schemaprep.IndexTableMembers(fields, constraints)

	out := make([]catalog.Constraint, 0, len(constraints)+len(tablesList)+len(fields))
	type constraintIdentity struct {
		kind   string
		schema string
		table  string
		name   string
		// definition tells unnamed constraints apart. Keyed by the empty name
		// alone, every unnamed constraint of a table after the first would be
		// dropped here, and a `schema diff` whose current side declares two
		// unnamed CHECKs on one table would compare against one of them
		// (stokaro/ptah#3729).
		definition string
	}
	seen := make(map[constraintIdentity]struct{})
	appendConstraint := func(constraint catalog.Constraint) {
		key := constraintIdentity{
			kind:   strings.ToUpper(strings.TrimSpace(constraint.Type)),
			schema: constraint.Schema,
			table:  constraint.TableName,
			name:   constraint.Name,
		}
		if constraint.Name == "" {
			key.definition = unnamedConstraintDefinition(constraint)
		}
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		out = append(out, constraint)
	}

	for _, table := range tablesList {
		if len(table.PrimaryKey) == 0 {
			continue
		}
		var parts []catalog.IndexPart
		if slices.ContainsFunc(table.PrimaryKeyParts, func(part schemamodel.PrimaryKeyPart) bool { return part.Prefix != "" || part.Desc }) {
			for _, part := range table.PrimaryKeyParts {
				parts = append(parts, catalog.IndexPart{Name: part.Name, Prefix: part.Prefix, Desc: part.Desc})
			}
		}
		appendConstraint(catalog.Constraint{
			// The key's settings ride on the constraint the key becomes.
			Facets:          table.PrimaryKeyFacets,
			Name:            tablePrimaryKeyName(table),
			TableName:       table.Name,
			Schema:          table.Schema,
			Type:            "PRIMARY KEY",
			ColumnNames:     append([]string(nil), table.PrimaryKey...),
			ColumnName:      first(table.PrimaryKey),
			PrimaryKeyParts: parts,
			// The key's INCLUDE payload, which a read reports beside its
			// columns and the comparison compares.
			IncludeColumns: slices.Clone(table.PrimaryKeyInclude),
			Deferrable:     table.PrimaryKeyDeferrable,
			Initially:      table.PrimaryKeyInitially,
			UsingMethod:    optionalStringPtr(table.PrimaryKeyMethod),
			Comment:        table.PrimaryKeyComment,

			WithoutOverlaps: table.PrimaryKeyWithoutOverlaps,
			// A key a description read under a name the server chose.
			GeneratedName: table.PrimaryKeyServerNamed,
		})
	}
	for _, constraint := range constraints {
		tableName, schema := indexTable(constraint.StructName, constraint.Table, tables)
		dbConstraint := catalog.Constraint{
			Facets:         constraint.Facets,
			Name:           constraint.Name,
			GeneratedName:  constraint.ServerNamed,
			TableName:      tableName,
			Schema:         schema,
			Type:           constraint.Type,
			ColumnNames:    append([]string(nil), constraint.Columns...),
			ColumnName:     first(constraint.Columns),
			CheckClause:    optionalStringPtr(constraint.CheckExpression),
			NullsDistinct:  clonePtr(constraint.NullsDistinct),
			IncludeColumns: append([]string(nil), constraint.IncludeColumns...),
			UsingMethod:    optionalStringPtr(constraint.UsingMethod),
			// The server reports a disabled constraint untrusted as well.
			NotValid:    constraint.NotValid || constraint.Disabled,
			Disabled:    constraint.Disabled,
			Comment:     constraint.Comment,
			Deferrable:  constraint.Deferrable,
			Initially:   constraint.Initially,
			Match:       constraint.Match,
			NotEnforced: constraint.NotEnforced,
			Requires:    slices.Clone(constraint.Requires),

			WithoutOverlaps: constraint.WithoutOverlaps,
			Period:          constraint.Period,
		}
		if constraint.ForeignTable != "" {
			foreignTable, foreignSchema := splitTableIdentity(constraint.ForeignTable)
			dbConstraint.ForeignTable = new(foreignTable)
			dbConstraint.ForeignSchema = foreignSchema
			dbConstraint.ForeignColumn = optionalStringPtr(constraint.ForeignColumn)
			dbConstraint.ForeignColumns = append([]string(nil), constraint.ForeignColumnsOrDefault()...)
			dbConstraint.DeleteRule = optionalStringPtr(constraint.OnDelete)
			dbConstraint.UpdateRule = optionalStringPtr(constraint.OnUpdate)
		}
		appendConstraint(dbConstraint)
	}
	for _, table := range tablesList {
		// The names the comparison's other side gives these CHECKs, so a
		// document compared with itself pairs every one of them.
		ownFields, ownConstraints := members.CheckInputs(table, fields, constraints)
		checkNames := schemaprep.ColumnCheckNames(table, ownFields, ownConstraints, dialect)
		for _, field := range ownFields {
			for _, constraint := range toDBFieldConstraints(table, schemaprep.WithJSONCheck(field, dialect), checkNames[field.Name]) {
				appendConstraint(constraint)
			}
		}
		for _, key := range columnOwnKeys(declared, table, ownFields, dialect) {
			appendConstraint(key)
		}
		// A table's `checks` list renders as named CHECKs, and the comparison's
		// other side holds them. Left out here, a document compared with itself
		// planned every entry as an addition.
		for _, check := range schemaprep.TableCheckConstraints(table, ownFields, ownConstraints, dialect) {
			appendConstraint(catalog.Constraint{
				Name:        check.Name,
				TableName:   table.Name,
				Schema:      table.Schema,
				Type:        "CHECK",
				CheckClause: new(check.CheckExpression),
			})
		}
	}
	return out
}

// unnamedConstraintDefinition spells what a constraint without a name declares,
// for telling it apart from another unnamed constraint of the same table.
func unnamedConstraintDefinition(constraint catalog.Constraint) string {
	deref := func(value *string) string {
		if value == nil {
			return ""
		}
		return *value
	}
	return strings.Join([]string{
		constraint.Type,
		strings.Join(constraint.ColumnNamesOrDefault(), "\x01"),
		deref(constraint.CheckClause),
		deref(constraint.UsingMethod),
		constraint.QualifiedForeignTableName(),
		strings.Join(constraint.ForeignColumnsOrDefault(), "\x01"),
		// Two constraints that differ only in how they check their rows are
		// two constraints (stokaro/ptah#3853).
		strings.ToUpper(constraint.Match),
		strconv.FormatBool(constraint.NotEnforced),
		// Nor are a temporal key and a plain one (stokaro/ptah#6330).
		strconv.FormatBool(constraint.WithoutOverlaps),
		strconv.FormatBool(constraint.Period),
	}, "\x00")
}

// toDBFieldConstraints converts the CHECK and the foreign key a column declares.
// checkName is the name the column's CHECK takes; see
// [schemaprep.ColumnCheckNames].
// columnOwnKeys describes the key each column's own UNIQUE builds, under the
// name the server gives it, on the engines whose naming [columnkey] measures.
//
// The comparison reads such a column's uniqueness from the database key with
// that name, by the same [columnkey.Name] and [columnkey.Taken] it asks here.
// Without the key, a document compared with itself read every UNIQUE column
// as one without its key, and the plan added the key again.
func columnOwnKeys(declared *schemamodel.Database, table schemamodel.Table, fields []schemamodel.Field, dialect string) []catalog.Constraint {
	if !columnkey.Named(dialect) {
		return nil
	}
	taken := columnkey.Taken(dialect, []*schemamodel.Database{declared}, table)
	var keys []catalog.Constraint
	for _, field := range fields {
		if !field.Unique {
			continue
		}
		name, ok := columnkey.Name(dialect, table.Name, field.Name, taken)
		if !ok {
			continue
		}
		keys = append(keys, catalog.Constraint{
			Name:        name,
			TableName:   table.Name,
			Schema:      table.Schema,
			Type:        "UNIQUE",
			ColumnName:  field.Name,
			ColumnNames: []string{field.Name},
		})
	}
	return keys
}

func toDBFieldConstraints(table schemamodel.Table, field schemamodel.Field, checkName string) []catalog.Constraint {
	var out []catalog.Constraint
	if field.Check != "" {
		out = append(out, catalog.Constraint{
			Name:        checkName,
			TableName:   table.Name,
			Schema:      table.Schema,
			Type:        "CHECK",
			ColumnName:  field.Name,
			ColumnNames: []string{field.Name},
			CheckClause: new(field.Check),
			NotEnforced: field.CheckNotEnforced,
		})
	}
	if field.Foreign != "" {
		fkRef := schemaprep.ParseForeignKeyReference(field.Foreign)
		if fkRef == nil {
			return out
		}
		name := field.ForeignKeyName
		if name == "" {
			name = schemaprep.GenerateForeignKeyName(table.Name, field.Name)
		}
		foreignTable, foreignSchema := splitTableIdentity(fkRef.Table)
		out = append(out, catalog.Constraint{
			Name:           name,
			TableName:      table.Name,
			Schema:         table.Schema,
			Type:           "FOREIGN KEY",
			ColumnName:     field.Name,
			ColumnNames:    []string{field.Name},
			ForeignTable:   new(foreignTable),
			ForeignSchema:  foreignSchema,
			ForeignColumn:  optionalStringPtr(fkRef.Column),
			ForeignColumns: append([]string(nil), fkRef.ReferencedColumns()...),
			DeleteRule:     optionalStringPtr(field.OnDelete),
			UpdateRule:     optionalStringPtr(field.OnUpdate),
			Deferrable:     field.Deferrable,
			Initially:      field.Initially,
			Match:          field.ForeignKeyMatch,
			NotEnforced:    field.ForeignKeyNotEnforced,
		})
	}
	return out
}

func tablePrimaryKeyName(table schemamodel.Table) string {
	if table.PrimaryKeyName != "" {
		return table.PrimaryKeyName
	}
	if table.Name == "" {
		return "primary"
	}
	return table.Name + "_pkey"
}

func indexTable(structName, explicitTable string, tables map[string]schemamodel.Table) (tableName, schema string) {
	if explicitTable != "" {
		return splitTableIdentity(explicitTable)
	}
	table, ok := tables[structName]
	if !ok {
		return structName, ""
	}
	return table.Name, table.Schema
}

func splitTableIdentity(value string) (name, schema string) {
	ref, ok := tableref.Parse(value)
	if !ok {
		return value, ""
	}
	return ref.Name, ref.Schema
}

func toDBSequences(sequences []schemamodel.Sequence) []catalog.Sequence {
	out := make([]catalog.Sequence, 0, len(sequences))
	for _, sequence := range sequences {
		out = append(out, catalog.Sequence{
			Facets:    sequence.Facets,
			Name:      sequence.Name,
			Schema:    sequence.Schema,
			DataType:  sequence.AsType,
			Start:     clonePtr(sequence.Start),
			Increment: clonePtr(sequence.Increment),
			MinValue:  clonePtr(sequence.MinValue),
			MaxValue:  clonePtr(sequence.MaxValue),
			Cache:     clonePtr(sequence.Cache),
			Cycle:     sequence.Cycle,
			OwnedBy:   sequence.OwnedBy,
			Comment:   sequence.Comment,

			CachePerSession: sequence.CachePerSession,
		})
	}
	return out
}

func toDBFunctions(functions []schemamodel.Function) []catalog.Function {
	out := make([]catalog.Function, 0, len(functions))
	for _, function := range functions {
		function.Canonicalize()
		name, schema := splitTableIdentity(function.Name)
		out = append(out, catalog.Function{
			Facets:     function.Facets,
			Name:       name,
			Kind:       function.Kind,
			Schema:     schema,
			Parameters: function.Parameters,
			Returns:    function.Returns,
			Language:   function.Language,
			Security:   function.Security,
			Volatility: function.Volatility,
			DataAccess: function.DataAccess,
			SQLMode:    function.SQLMode,
			Settings:   function.Settings,
			Body:       function.Body,
			Comment:    function.Comment,
		})
	}
	return out
}

func toDBViews(views []schemamodel.View) []catalog.View {
	out := make([]catalog.View, 0, len(views))
	for _, view := range views {
		name, schema := splitTableIdentity(view.Name)
		checkOption := "NONE"
		switch {
		case view.WithCheck && view.LocalCheck:
			checkOption = "LOCAL"
		case view.WithCheck:
			checkOption = "CASCADED"
		}
		out = append(out, catalog.View{
			Facets:      view.Facets,
			Name:        name,
			Schema:      schema,
			Body:        view.Body,
			CheckOption: checkOption,
			Security:    view.Security,
			Comment:     view.Comment,
			// The view's own WITH clause, which the comparison compares.
			// Without it, a view declaring SCHEMABINDING compared with its
			// own conversion was replaced on every run.
			Attributes: slices.Clone(view.Attributes),
			Options:    slices.Clone(view.Options),
		})
	}
	return out
}

// toDBObjectOwners is the owner of each view and materialized view that
// declares one, as a read reports it. A view that declares none has no row: an
// owner nobody declared is no part of the document.
func toDBObjectOwners(views []schemamodel.View, materialized []schemamodel.MaterializedView) []catalog.ObjectOwner {
	var out []catalog.ObjectOwner
	for _, view := range views {
		if view.Owner != "" {
			name, schema := splitTableIdentity(view.Name)
			out = append(out, catalog.ObjectOwner{Kind: objectowner.View.Label(), Schema: schema, Name: name, Owner: view.Owner})
		}
	}
	for _, view := range materialized {
		if view.Owner != "" {
			name, schema := splitTableIdentity(view.Name)
			out = append(out, catalog.ObjectOwner{Kind: objectowner.MaterializedView.Label(), Schema: schema, Name: name, Owner: view.Owner})
		}
	}
	return out
}

func toDBMaterializedViews(views []schemamodel.MaterializedView) []catalog.MaterializedView {
	out := make([]catalog.MaterializedView, 0, len(views))
	for _, view := range views {
		name, schema := splitTableIdentity(view.Name)
		out = append(out, catalog.MaterializedView{
			Facets:  view.Facets,
			Name:    name,
			Schema:  schema,
			Body:    view.Body,
			Comment: view.Comment,
			Options: slices.Clone(view.Options),
		})
	}
	return out
}

func toDBTriggers(triggers []schemamodel.Trigger, tables map[string]schemamodel.Table) []catalog.Trigger {
	out := make([]catalog.Trigger, 0, len(triggers))
	for _, trigger := range triggers {
		trigger.Canonicalize()
		tableName, schema := indexTable(trigger.StructName, trigger.Table, tables)
		out = append(out, catalog.Trigger{
			Facets:  trigger.Facets,
			Name:    trigger.Name,
			Schema:  schema,
			Table:   tableName,
			Timing:  trigger.Timing,
			Event:   trigger.Event,
			ForEach: trigger.ForEach,
			Body:    trigger.Body,
			Comment: trigger.Comment,

			// The function a declaration names is the one the catalog would
			// report the trigger runs. Without it a declaration held as the
			// current side states neither a function nor a body, and a read
			// held as the desired side, which names the function and keeps its
			// source, compares that source with nothing: an unchanged trigger
			// is planned for replacement on every run.
			ExecuteFunction:   trigger.ExecuteFunction,
			When:              trigger.When,
			WhenUnread:        trigger.WhenUnread,
			OldTable:          trigger.OldTable,
			NewTable:          trigger.NewTable,
			OldAlias:          trigger.OldAlias,
			NewAlias:          trigger.NewAlias,
			Disabled:          trigger.Disabled,
			FunctionArguments: slices.Clone(trigger.FunctionArguments),
			Follows:           trigger.Follows,
			SQLMode:           trigger.SQLMode,
		})
	}
	return out
}

func toDBRLSPolicies(policies []schemamodel.RLSPolicy) []catalog.RLSPolicy {
	out := make([]catalog.RLSPolicy, 0, len(policies))
	for _, policy := range policies {
		out = append(out, catalog.RLSPolicy{
			Name:                policy.Name,
			Table:               policy.Table,
			PolicyFor:           policy.PolicyFor,
			ToRoles:             policy.ToRoles,
			UsingExpression:     policy.UsingExpression,
			WithCheckExpression: policy.WithCheckExpression,
			Restrictive:         policy.Restrictive,
			Comment:             policy.Comment,
		})
	}
	return out
}

func toDBRoles(roles []schemamodel.Role) []catalog.Role {
	out := make([]catalog.Role, 0, len(roles))
	for _, role := range roles {
		passwordState := catalog.RolePasswordAbsent
		if role.Password != "" {
			passwordState = catalog.RolePasswordPresent
		}
		out = append(out, catalog.Role{
			Facets:          role.Facets,
			Name:            role.Name,
			Login:           role.Login,
			Superuser:       role.Superuser,
			CreateDB:        role.CreateDB,
			CreateRole:      role.CreateRole,
			Inherit:         role.Inherit,
			Replication:     role.Replication,
			BypassRLS:       role.BypassRLS,
			BypassRLSStated: role.BypassRLSStated,
			ConnectionLimit: role.ConnectionLimit,
			ValidUntil:      role.ValidUntil,

			PasswordState: passwordState,
			Comment:       role.Comment,
			Group:         role.Group,
			DatabaseUser:  role.DatabaseUser, LoginName: role.LoginName,
		})
	}
	return out
}

// toDBRoleMemberships describes each declared membership the way a catalog
// read reports it: one edge from the group to its member, in declaration
// order.
func toDBRoleMemberships(roles []schemamodel.Role) []catalog.RoleMembership {
	var out []catalog.RoleMembership
	for _, role := range roles {
		for _, group := range role.MemberOf {
			if group = strings.TrimSpace(group); group != "" {
				stated := role.MemberOptions[group]
				membership := catalog.RoleMembership{Role: group, Member: role.Name, AdminOption: stated.Admin != nil && *stated.Admin}
				if stated.Inherit != nil {
					membership.InheritOption = new(*stated.Inherit)
				}
				if stated.Set != nil {
					membership.SetOption = new(*stated.Set)
				}
				out = append(out, membership)
			}
		}
	}
	return out
}

// toDBGrants describes the grants and the denied grants of db as the rows a
// read reports: one per privilege and column. A denied grant is a DENY row,
// marked as SQL Server's reader marks one ([catalog.Grant.Denied]).
func toDBGrants(db *schemamodel.Database, dialect string) []catalog.Grant {
	var out []catalog.Grant
	for _, grant := range db.Grants {
		out = append(out, grantRows(grant)...)
	}
	for _, denied := range db.DeniedGrants {
		for _, row := range grantRows(denied) {
			row.WithOption, row.GrantedBy = false, ""
			row.IsPartialRevoke, row.Denied = true, true
			out = append(out, row)
		}
	}
	if described, _ := platform.Lookup(dialect); described.Conversion.ImplicitRoutineGrants {
		out = append(out, implicitRoutineGrants(db)...)
	}
	return out
}

// grantRows is the row of each privilege and column grant names.
func grantRows(grant schemamodel.Grant) []catalog.Grant {
	var out []catalog.Grant
	grant.Canonicalize()
	for _, privilege := range grant.Privileges {
		objectType := "TABLE"
		objectName := grant.OnTable
		objectSchema := ""
		arguments := ""
		switch {
		case grant.OnDatabase:
			objectType = "DATABASE"
			objectName = ""
		case grant.OnObject != "":
			objectType = grant.ObjectKind
			objectName, objectSchema = splitTableIdentity(grant.OnObject)
		case grant.OnSchema != "":
			objectType = "SCHEMA"
			objectName = grant.OnSchema
		case grant.OnSequence != "":
			objectType = "SEQUENCE"
			objectName, objectSchema = splitTableIdentity(grant.OnSequence)
		case grant.OnRoutine != "":
			objectType = grant.RoutineKind
			objectName, objectSchema = splitTableIdentity(grant.OnRoutine)
			arguments = grant.RoutineArguments
		default:
			objectName, objectSchema = splitTableIdentity(objectName)
		}
		columns := grant.Columns
		if len(columns) == 0 {
			columns = []string{""}
		}
		for _, column := range columns {
			out = append(out, catalog.Grant{
				Role:       grant.Role,
				Privilege:  privilege,
				ObjectType: objectType,
				Schema:     objectSchema,
				ObjectName: objectName,
				Arguments:  arguments,
				Column:     column,
				WithOption: grant.WithOption,
				GrantedBy:  grant.GrantedBy,
			})
		}
	}
	return out
}

// implicitRoutineGrants describes the EXECUTE PUBLIC holds on every routine the
// document declares and does not revoke it from, the way a catalog read reports
// it: one [catalog.Grant] marked Implicit.
//
// PostgreSQL gives PUBLIC that privilege when CREATE FUNCTION or CREATE
// PROCEDURE runs, so a database built from this document holds it without a
// GRANT. Leaving it out would make this side of a file-to-file comparison
// claim the privilege is absent, and a document that revokes it would plan no
// REVOKE against a document that does not.
//
// A routine an owner defines, such as an aggregate, is one of them: the server
// gives PUBLIC the same privilege on it, and GRANT names it as a function.
func implicitRoutineGrants(db *schemamodel.Database) []catalog.Grant {
	var out []catalog.Grant
	for _, function := range slices.Concat(db.Functions, definedFunctions(db.FeatureObjects)) {
		function.Canonicalize()
		kind := "FUNCTION"
		if function.IsProcedure() {
			kind = "PROCEDURE"
		}
		routine := schemamodel.Grant{OnRoutine: function.Name, RoutineArguments: function.Parameters}
		if publicExecuteDeclared(db, routine) {
			continue
		}
		name, schema := splitTableIdentity(function.Name)
		out = append(out, catalog.Grant{
			Role:       "PUBLIC",
			Privilege:  "EXECUTE",
			ObjectType: kind,
			Schema:     schema,
			ObjectName: name,
			Arguments:  function.Parameters,
			Implicit:   true,
		})
	}
	return out
}

// publicExecuteDeclared reports whether the document grants or revokes
// PUBLIC's EXECUTE on routine itself, either of which replaces the implicit
// privilege: a grant is described by [toDBGrants], and a revoke says it is
// absent.
func publicExecuteDeclared(db *schemamodel.Database, routine schemamodel.Grant) bool {
	matches := func(grant schemamodel.Grant) bool {
		return grant.Role == "PUBLIC" && grant.OnRoutine != "" &&
			sameRoutine(grant, routine) &&
			(slices.Contains(grant.Privileges, "EXECUTE") || slices.Contains(grant.Privileges, "ALL"))
	}
	return slices.ContainsFunc(db.RevokedGrants, matches) || slices.ContainsFunc(db.Grants, matches)
}

// sameRoutine compares two routine targets by name and input argument types,
// the way PostgreSQL resolves the routine a GRANT or REVOKE names.
func sameRoutine(a, b schemamodel.Grant) bool {
	aName, aSchema := splitTableIdentity(a.OnRoutine)
	bName, bSchema := splitTableIdentity(b.OnRoutine)
	return aName == bName && (aSchema == "" || bSchema == "" || aSchema == bSchema) &&
		routineargs.InputTypes(a.RoutineArguments) == routineargs.InputTypes(b.RoutineArguments)
}

func clonePtr[T any](value *T) *T {
	if value == nil {
		return nil
	}
	return new(*value)
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func optionalStringPtr(value string) *string {
	if value == "" {
		return nil
	}
	return new(value)
}
