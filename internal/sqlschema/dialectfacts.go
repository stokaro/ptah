package sqlschema

import (
	"strings"
	"sync"
	"sync/atomic"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
)

// readingFacts is what a source dialect's descriptor says about reading a
// schema file: how its names resolve, how its server names an unnamed index,
// CHECK or foreign key, and what a schema is there.
type readingFacts struct {
	name        string
	names       descriptor.Names
	indexNaming descriptor.IndexNaming
	checkNaming descriptor.CheckNaming
	// checkNamesRefused reports that the descriptor states where the server
	// keeps a CHECK name unique, so schemaprep.ValidateCheckNames refuses two
	// CHECKs of one name for every kind of source.
	checkNamesRefused bool
	selection         descriptor.SchemaSelection
	// databaseIsSchema reports that a database of the server is what the model
	// calls a schema, so CREATE DATABASE declares one.
	databaseIsSchema bool
	// createdTypeNames reports that a type somebody created is found by its
	// name in the letter case the catalog holds, as the descriptor's
	// Comparison.QualifiedTypeNames states for the PostgreSQL family.
	createdTypeNames bool
	// defaultSchema is the schema an unqualified name means offline.
	defaultSchema string
	// temporarySchema, temporarySchemaPrefix and temporaryTablePrefix are the
	// descriptor's TemporarySchema, TemporarySchemaPrefix and
	// TemporaryTablePrefix: the names that make an object temporary; see
	// [temporaryObjectRefusal].
	temporarySchema       string
	temporarySchemaPrefix string
	temporaryTablePrefix  string
	// temporaryDatabase is the descriptor's TemporaryDatabase; see
	// [temporaryDatabaseRefusal].
	temporaryDatabase string
	constraintNaming  descriptor.ConstraintNaming
	foreignKeyNaming  descriptor.ForeignKeyNaming
	// foreignKeyNameRules and identifierLimit bound the names the server
	// keeps for an unnamed foreign key and an unnamed CHECK.
	foreignKeyNameRules descriptor.ForeignKeyNameRules
	identifierLimit     descriptor.IdentifierLimit
	columns             descriptor.Columns
	statements          descriptor.Statements
	// grammarDrops is what the grammar states about DROP.
	grammarDrops []descriptor.Drop
	// routines is the routine grammar the dialect writes its routines in,
	// which says how a routine node's header converts.
	routines string
	// doubleQuotedStrings distinguishes literals from quoted identifiers.
	doubleQuotedStrings bool
	// typesNamedForEngine is the descriptor's Comparison.MapsPortableTypes.
	// Its renderer writes a portable type name as a type of the engine's own,
	// and a type named for the engine as it stands, so a read that takes the
	// engine's own type names ([EngineTypeNames]) marks each column
	// [schemamodel.Field.TypeIsDeclaredText].
	typesNamedForEngine bool
	// serialOwnsSequence is the descriptor's Comparison.SerialOwnsSequence: a
	// column of a serial type draws from a sequence it owns; see
	// [Document.foldColumnSequences].
	serialOwnsSequence bool
	// ownedSequences is the descriptor's Conversion.OwnedSequences: a column of
	// a serial type owns the sequence that fills it.
	ownedSequences bool
	// serialDefault is the descriptor's Comparison.SerialDefault: the default a
	// column of a serial type draws from where its sequence is not read.
	serialDefault string
	// keyExpressions reports that a primary key lists expressions the server
	// stores as written, as ClickHouse's sorting key does. It reads the
	// descriptor's Comparison.PrimaryKeyUnnamed: such a key is no named
	// constraint over columns.
	keyExpressions bool
	// primaryKeyLeavesNotNull reports that a primary key sets an independent
	// NOT NULL that survives dropping the key.
	primaryKeyLeavesNotNull bool
	// indexNamesPerTable reports that an index name is unique within its
	// table rather than its schema, so two tables of a schema may each have an
	// index of one name; see [indexCommentTarget].
	indexNamesPerTable bool
	// grantOptionRevokedWithPrivilege is the descriptor's
	// GrantOptionRevokedWithPrivilege: the server has no statement that takes
	// the grant option alone, so a declared REVOKE GRANT OPTION FOR is
	// refused; see [appendRevoke].
	grantOptionRevokedWithPrivilege bool
	// backslashNames is the descriptor's Lexical.IdentifierBackslashEscapes:
	// a backslash inside a quoted name starts an escape; see
	// [refuseUnreadableQuotedNames].
	backslashNames bool
	// sequenceGrantsByName is the descriptor's Conversion.SequenceGrantsByName:
	// a grant on a table name may name a sequence; see
	// [resolveSequenceGrants].
	sequenceGrantsByName bool
	// publicNamesARole is the descriptor's PublicNamesARole: PUBLIC in a
	// GRANT names a role of that name, so a grantee keeps the case it was
	// written in; see [normalizeGrantee].
	publicNamesARole bool
	// tableNamespace is the descriptor's Identifiers.TableNamespace: the
	// kinds that take their names from the tables' namespace; see
	// [storedNames.followShared].
	tableNamespace descriptor.TableNamespace
	// triggerNames is the descriptor's Identifiers.Triggers: where the server
	// keeps trigger names and how it compares them; see
	// [storedNames.trigger].
	triggerNames descriptor.TriggerNames
	// foldsUnquoted reports that the descriptor states an
	// Identifiers.UnquotedFold: the server stores a bare name folded and a
	// quoted one as written; see [resolveDeclaredName].
	foldsUnquoted bool
	// indexNames is the descriptor's Identifiers.IndexNames: how the server
	// compares two index names; see [sameIndexName].
	indexNames identifier.Comparison
}

// readingFactsCache keeps each dialect name's facts once read. A read asks
// for them for every name a statement writes, and a lookup copies the whole
// descriptor. A registered spelling keeps the descriptor it was first given
// for the life of the process, so the cache is safe; a name no descriptor
// carries is not cached, since a later platform.Register may describe it.
var readingFactsCache sync.Map

// factsOf returns what the descriptor of sourcePlatform says about reading a
// schema file, or the zero facts for a dialect no descriptor describes, the
// empty name among them: names as written, and no unnamed index, CHECK or
// foreign key named.
func factsOf(sourcePlatform string) readingFacts {
	if cached, ok := readingFactsCache.Load(sourcePlatform); ok {
		if facts, ok := cached.(readingFacts); ok {
			return facts
		}
	}
	described, found := platform.Lookup(sourcePlatform)
	if !found {
		return readingFacts{}
	}
	facts := readingFacts{
		name:              described.Name,
		names:             described.Names,
		indexNaming:       described.IndexNaming,
		checkNaming:       described.CheckNaming,
		checkNamesRefused: described.CheckNames.Scope != "",
		selection:         described.Schemas.Selection,

		databaseIsSchema: described.Schemas.Selection == descriptor.SchemaSelectionDatabase ||
			described.Schemas.ConnectedDatabaseOnly,

		createdTypeNames:        described.Comparison.QualifiedTypeNames,
		defaultSchema:           described.DefaultSchema,
		temporarySchema:         described.TemporarySchema,
		temporarySchemaPrefix:   described.TemporarySchemaPrefix,
		temporaryTablePrefix:    described.TemporaryTablePrefix,
		temporaryDatabase:       described.TemporaryDatabase,
		tableNamespace:          described.Identifiers.TableNamespace,
		triggerNames:            described.Identifiers.Triggers,
		foldsUnquoted:           described.Identifiers.UnquotedFold != "",
		indexNames:              identifier.Comparison(described.Identifiers.IndexNames),
		constraintNaming:        described.ConstraintNaming,
		foreignKeyNaming:        described.ForeignKeyNaming,
		foreignKeyNameRules:     described.ForeignKeyNameRules,
		identifierLimit:         described.IdentifierLimit,
		columns:                 described.Columns,
		statements:              described.Statements,
		grammarDrops:            described.Grammar.Forms.Drops,
		routines:                described.Grammar.Routines.Body,
		doubleQuotedStrings:     described.Comparison.DoubleQuotedStrings,
		serialOwnsSequence:      described.Comparison.SerialOwnsSequence,
		ownedSequences:          described.Conversion.OwnedSequences,
		serialDefault:           described.Comparison.SerialDefault,
		keyExpressions:          described.Comparison.PrimaryKeyUnnamed,
		primaryKeyLeavesNotNull: !described.Comparison.PrimaryKeyNullable && !described.Comparison.KeyOwnsNotNull,
		typesNamedForEngine:     described.Comparison.MapsPortableTypes,
		indexNamesPerTable:      identifier.IndexNamespace(described.Identifiers.IndexNamespace) == identifier.IndexNamespaceTable,

		grantOptionRevokedWithPrivilege: described.GrantOptionRevokedWithPrivilege,
		sequenceGrantsByName:            described.Conversion.SequenceGrantsByName,
		publicNamesARole:                described.PublicNamesARole,
		backslashNames:                  described.Lexical.IdentifierBackslashEscapes,
	}
	readingFactsCache.Store(sourcePlatform, facts)
	return facts
}

// viewsBlockDrop reports whether the server of sourcePlatform refuses a plain
// DROP TABLE or DROP VIEW of an object a view or a materialized view reads, so a
// read refuses the statement too.
//
// A descriptor states it ([descriptor.Statements.ViewsBlockDropTable]), and a
// read with no dialect takes the zero answer. A dialect no descriptor describes
// is an engine a provider serves, and no provider states it, so the read takes
// the answer that cannot accept what the server refuses. Measured with `DROP
// VIEW a` while view c reads a: the Spanner emulator behind PGAdapter 0.56.2
// refuses it (`Cannot drop VIEW a on which there are dependent views: c`), as it
// refuses DROP TABLE of a table a view reads. DuckDB 2.0.0 takes both, and then
// refuses `CREATE VIEW c AS SELECT id FROM a` with `Table with name a does not
// exist`, so a read that took the drop would end with a view no plan can create.
func viewsBlockDrop(sourcePlatform string) bool {
	facts := factsOf(sourcePlatform)
	if facts.name == "" {
		return strings.TrimSpace(sourcePlatform) != ""
	}
	return facts.statements.ViewsBlockDropTable
}

// optionOwner is a dialect whose grammar writes table options, and the
// options.
type optionOwner struct {
	dialect string
	options []descriptor.TableOption
}

// registryFacts is what the SQL reader reads across every registered
// dialect, for one registry: the dialects that own table options and the
// options they own, the dialects that read DO blocks, and the dialect a read
// with no dialect reads a DO block as.
type registryFacts struct {
	registry     *descriptor.Registry
	optionOwners []optionOwner
	// ownedOptions are the options, as the parser reports them, that some
	// dialect's TableOptions state. They are that dialect's alone, so none is
	// kept among the properties of the dialect a table is read as.
	ownedOptions map[string]bool
	// doBlockReaders are the dialects whose DO-block language has a reader,
	// in registry order.
	doBlockReaders []string
	doBlockReader  string
}

// registryFactsCache keeps the facts of the newest registry asked about. A
// registry is immutable and platform.Register replaces it, so the facts of a
// registry stay true for it.
var registryFactsCache atomic.Pointer[registryFacts]

// factsOfRegistry returns the cross-dialect facts of the process registry.
func factsOfRegistry() *registryFacts {
	registry := platform.Dialects()
	if cached := registryFactsCache.Load(); cached != nil && cached.registry == registry {
		return cached
	}
	facts := &registryFacts{registry: registry, ownedOptions: make(map[string]bool)}
	for _, described := range registry.Dialects() {
		if len(described.TableOptions) > 0 {
			facts.optionOwners = append(facts.optionOwners, optionOwner{dialect: described.Name, options: described.TableOptions})
		}
		for _, option := range described.TableOptions {
			facts.ownedOptions[option.Option] = true
		}
		if doBlockServices(described.Statements.DoBlocks).Roles != nil {
			facts.doBlockReaders = append(facts.doBlockReaders, described.Name)
		}
	}
	if len(facts.doBlockReaders) > 0 {
		facts.doBlockReader = facts.doBlockReaders[0]
	}
	registryFactsCache.Store(facts)
	return facts
}
