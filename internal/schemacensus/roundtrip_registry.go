package schemacensus

import (
	"slices"

	"ptah.run/internal/mssqlkey"
)

// RecordedLoss is a set of census fixtures whose round trip is known to plan
// a change, and why: every fixture, on every dialect, in every direction
// named. Directions nil means both.
//
// It is a ratchet entry, not a description. The gate requires the measured
// losses to be exactly the recorded ones, so a new loss fails, and so does a
// repaired one until its entry is removed.
type RecordedLoss struct {
	Fixtures   []string
	Dialects   []string
	Directions []Direction
	Reason     string
}

// Unreached is a compared field a change of which does not reach the plan,
// on the named dialects and directions, and why.
//
// Dialects nil means the dialect-free requirement of a [Comparison] field.
// Directions nil means both. [RoundTripGaps] holds the defects, each with the
// Issue that tracks its repair, and [RoundTripExemptions] the entries that are
// right, which name none. The gate requires the measured set to be exactly
// their union.
type Unreached struct {
	Field      string
	Dialects   []string
	Directions []Direction
	// Issue is the URL of the issue that owns the repair of a gap. One issue
	// can own several gaps of one cause.
	Issue  string
	Reason string
}

// UnmeasuredEntry is a compared field the round trip cannot ask about, and
// why that is acceptable for now.
type UnmeasuredEntry struct {
	Field  string
	Reason string
}

// The reasons a fixture's round trip is known to plan a change. Each one is a
// false migration a user of `ptah schema diff` would be shown.
const (
	lossRoutinePublicExecute = "dbschematogo drops the EXECUTE that PUBLIC holds on a procedure, so the converted-back declaration revokes it"
	lossNotValidUnwritten    = "a declaration states NOT VALID only where the target writes it, so the converted-back declaration " +
		"describes the constraint validated and the plan validates it; an engine with no validation statement refuses the plan, " +
		"and no reader of one reports a NOT VALID constraint"
)

// The reasons a compared field is known not to reach the plan. Each one is a
// change `ptah schema diff` answers with "Schemas are synced".
const (
	gapCommonEngine = "the engine a YAML or Go declaration gives its table for every target reaches CREATE TABLE and " +
		"no comparison, so another one is reported as synced; an engine stated for the target, or in a SQL file, is " +
		"compared, and the run warns that it cannot plan the change"
	gapMemoryIndexMethod = "MySQL keeps USING HASH on a MEMORY table and builds BTREE on any other, and the comparison " +
		"does not know the table's engine, so it takes whatever the server reports"
)

// The issues that own the gaps.
const (
	issueTableEngine  = "https://github.com/stokaro/ptah/issues/8002"
	issueMemoryMethod = "https://github.com/stokaro/ptah/issues/2834"
)

// viewOwnerDialects are the targets that manage the owner of a view.
var viewOwnerDialects = []string{"cockroachdb", "postgres", "yugabytedb"}

// The reasons a compared field does not reach the plan by design.
const (
	exemptReferenceIdentity = "an object is known by its reference, which carries its name, its schema and what it " +
		"stands on, and the value repeats them: a source that writes another one declares another object, which the " +
		"plan creates (TestRoundTrip_AnotherIdentityIsAnotherObject)"
	exemptDialectScope = "a declaration scoped to other targets does not describe this one, so an object of its " +
		"identity is compared in neither direction, and its drop is not planned " +
		"(schemadiff.TestCompare_AScopedObjectAlreadyInTheDatabaseIsNotPlannedForRemoval)"
	exemptTableEngineChange = "the plan has no statement that moves an existing table to another storage engine, so " +
		"the comparison reports the table undecided, naming the engine, rather than in sync"
	exemptFirstCounterValue = "it is the first value a new table's counter gives, and every row moves the counter, so " +
		"the value a live table holds says nothing about the one declared"
	exemptDiscardedBlockSize = "MySQL takes KEY_BLOCK_SIZE on any table and keeps it on one with ROW_FORMAT=COMPRESSED " +
		"alone, so a change elsewhere would be planned on every run and never applied " +
		"(mysqlcompare.TestIndexBlockSizeService_CompareFacets)"
	exemptKeyPartRefusal = "no plan replaces a primary key for a prefix length or a direction, so the comparison " +
		"refuses the change, naming the key the database holds"
	exemptKeyPartName = "a source that names a key's columns in parts names them in PrimaryKey too, and the " +
		"comparison reads them there"
	exemptUnqueriedQuery = "an offline comparison leaves an aggregate's query uncompared where both sides have one, " +
		"and compares it once a server has normalized the declared one"
	exemptOracleGenerated = "Oracle stores its own spelling of a generated column's expression, so without a server to " +
		"ask, the comparison names the column and warns that its expression was not compared"
	exemptTypeSpelling = "it says whether a writer takes the type's name as it stands, and the comparison reads the " +
		"type the name stands for"
	exemptSQLiteKeyName = "SQLite keeps the name in the text of the table alone: no pragma reports it, no error names " +
		"it and no statement addresses the key by it, so a rename would rebuild the table for nothing"
	exemptObservedOwner = "the owner a read reports is an observation, never a declaration, so the converted-back " +
		"declaration leaves the owner unmanaged and a change of it plans nothing"
	exemptCoupledGranularity = "a granularity's state changes only with its value: an explicit one carries a value and no " +
		"other state may, so no single change of the state is valid. The value beside it is reached"
	exemptCoupledSetting = "a setting's state changes only with its value: an explicit one carries a value and no " +
		"other state may, so no single change of the state is valid. The value beside it is reached"
	exemptCoupledRoleReset = "a role setting's reset changes only with its value: a reset carries no value and a setting " +
		"without one is refused, so no single change of the flag is valid. The value beside it is reached"
	exemptCoupledRoleSelection = "TO ALL changes only with its exceptions: exceptions stand only beside TO ALL, and the " +
		"fixture that sets it names one. The selection's names and exceptions are reached"
	exemptCoupledPredicateType = "the fixture's other predicate is a BLOCK for every operation, and a second BLOCK beside " +
		"it is refused, so no single change of the type is valid there. The predicate's other fields are reached"
	exemptRoleKeyword = "a role keyword such as CURRENT_USER has no observation until a server resolves it, and the " +
		"conversion refuses it; a connected comparison reads the server's resolution from pgpolicy.NormalizedPolicy.Roles"
	exemptGeneratedFunctionReference = "it says where and under which name a read found the function Ptah generates for a " +
		"trigger, not what the function should be: the comparison plans no move or rename, and a replacement or removal " +
		"reads it from the database side"
	exemptClickHouseKey = "every fixture's only key column is its primary one, and a ClickHouse MergeTree table " +
		"without a sorting key is refused"
	exemptFeatureCoverage = "it is what a feature comparison may conclude from: without it the comparison refuses the " +
		"objects as not inspected, which is the comparison reading it"
	exemptNotDescribed = "records what a description does not describe, which turns an absence on one side into no " +
		"conclusion. A schema compared with its own conversion holds the same objects on both sides, so no change of it " +
		"can plan something; migration/schemadiff's coverage tests compare it with a read that disagrees"
	exemptSharedRowSecurity = "a shared row-level security declaration reaches no catalog: each target converts it to " +
		"its owner's model or skips it, so only the dialect-free comparison of two declarations reads it"
	exemptTypeClearedAttributes = "a cleared range attribute converts to the empty attribute an absent one converts to, so " +
		"it differs only from a current range that holds the attribute; pgtypeprovider.TestCompareTypes_FindsChanges measures that"
	exemptClearedAttributes = "a cleared range attribute converts to the empty attribute an absent one converts to, so " +
		"it differs only from a current range that holds the attribute; compare.TestRanges_AttributeChangesAreReported measures that"
	exemptAggregateArguments = "the types of the list are the aggregate's identity, which a change of the value alone leaves as it is, " +
		"and a name one side leaves out is not compared; postgres_test.TestPlan_Aggregates plans a changed argument name"
	exemptDomainNormalized = "an offline comparison leaves the text of a domain's CHECK and DEFAULT uncompared where the " +
		"other side has one, and compares it only once a server has normalized it"
	exemptOracleDomainSpelling = "Oracle stores its own spelling of a domain's CHECK and DEFAULT and no probe asks the " +
		"server how it spells a declaration's, so a comparison leaves both create-only"
	exemptIfNotExists        = "IF NOT EXISTS says how a statement behaves when the object exists; no catalog records it"
	exemptGrantOptionRevoked = "a declared REVOKE GRANT OPTION FOR says the schema takes an option, and no catalog " +
		"records who took one: a privilege held without the option converts the same with the flag and without it, " +
		"so the comparison it changes is with a database that holds the option, which " +
		"compare.TestGrants_TakesAGrantOptionTheSchemaRevokes measures"
	exemptCustomSQL = "statements the author appends verbatim; no catalog describes them, so a comparison has " +
		"nothing to hold them against"
	exemptRoleSelection = "removing the selection either changes nothing, on a target the role is selected for, or puts " +
		"on the converted side a role the declaration does not name, and the comparison never removes such a role " +
		"(compare.TestRolesComparison)"
	exemptPassword       = "a catalog holds no readable password, so a declaration converted back from one has none"
	exemptDatabaseEngine = "no plan changes the engine or the comment of a ClickHouse database: the comparison reports that the database has another"
	exemptWholeServer    = "a schema of this engine is a database, and only a whole-server comparison compares databases " +
		"(stokaro/ptah#3789); this comparison reads one database"
	exemptVirtualTable = "the comparison refuses any change of a SQLite virtual table, because rebuilding it destroys " +
		"the module's storage (stokaro/ptah#1028); the refusal names the table, which is the comparison reading it"
	exemptSequenceCacheScope = "no declaration names a sequence cache's scope, so the comparison keeps the scope " +
		"the database holds and plans nothing for the scope alone: a declared cache=10 over a CockroachDB " +
		"sequence created with PER SESSION CACHE 10 is in sync"
	exemptServerNamedCheck = "it says the server chose the CHECK's name, so a render writes the CHECK unnamed; " +
		"an unnamed CHECK pairs with one the server named by its condition, whichever name either side carries"
	exemptResolvedSchema = "it says a statement reads the schema of a table, and of a policy, the declaration wrote " +
		"without one when it runs; a catalog records where the objects are, not how a declaration spelled their " +
		"names, so the declaration converted back from a read names the schema and a change of the flag plans nothing"
	exemptServerNamedKey = "it says the server chose the primary key's name, so a render writes the key unnamed; " +
		"a key the declaration leaves unnamed takes the live key's name, whichever name either side carries"
	exemptNotValidPermits = "NOT VALID permits an unvalidated constraint and does not demand one: a validated " +
		"one satisfies it, and no statement unvalidates a constraint. Without it, an unvalidated constraint plans " +
		"VALIDATE CONSTRAINT"
	exemptCockroachNullsOrder = "CockroachDB has no NULLS FIRST or NULLS LAST in an index key (v26.3.2 answers " +
		"`unimplemented: this syntax`) and orders NULLs by the key's direction, which the comparison reads"
	exemptCockroachKeyClauses = "no source declares one for CockroachDB: its descriptor states neither KeyClauses nor KeySharding, " +
		"so a COLLATE stays in the text of an expression, and HASH and ASC on a key are not read"
	exemptCockroachOperatorClass = "CockroachDB reports no operator class: on v26.3.2 pg_index.indclass is 0 for every " +
		"key and pg_opclass is empty, also for an index built with gin_trgm_ops"
	exemptCockroachIndexStorage = "CockroachDB accepts WITH (fillfactor = 70) on CREATE INDEX and stores nothing: " +
		"pg_class.reloptions stays empty on v26.3.2"
	exemptViewTargetMove = "ClickHouse changes no materialized view's target in place (26.11 answers ALTER TABLE mv " +
		"MODIFY TO dst with a syntax error), and the comparison reports a changed target undecided, naming both tables, " +
		"rather than replacing the view to move its rows"
	exemptViewStorageChange = "ClickHouse changes no materialized view's storage in place, and the comparison reports a " +
		"changed clause undecided, naming the clause and both statements, rather than replacing the view and dropping its rows"
	exemptViewTargetRequired = "a target names a table, and a view without TO carries no value of the kind: a cleared " +
		"target is refused where it is rendered, which is the comparison reading it"
	exemptSystemPeriod         = "SQL Server requires an explicit migration to change a system period, its history or its retention"
	exemptYugabyteIndexStorage = "YugabyteDB 2026.1.2 refuses every index storage parameter Ptah writes: fillfactor " +
		"and deduplicate_items are unrecognized, ybgin does not support fastupdate, and BRIN, which pages_per_range " +
		"belongs to, is not supported"
)

// RoundTripUnmeasured is every compared field the round trip cannot ask
// about for a reason other than a recorded loss, and why.
func RoundTripUnmeasured() []UnmeasuredEntry {
	const unknownFacet = "declared only by the census's unknown-facet fixture, which every target refuses"
	const noServerSpelling = "no census fixture declares a server's spelling; a connected comparison attaches one"
	const providerOnly = "every built-in target refuses it by capability, so no pair is in scope; the YDB " +
		"provider, which the census does not run, plans it"
	const publicationFilter = "only a declaration kept from a read carries one, and a plan that would write one " +
		"is refused, so no census fixture declares it"
	return []UnmeasuredEntry{
		{Field: "pgtable.DesiredPartition.Normalized", Reason: noServerSpelling},
		{Field: "pgtable.DesiredPartitionMember.Normalized", Reason: noServerSpelling},
		{Field: "pgtable.NormalizedPartitionBound.SourceKey", Reason: noServerSpelling},
		{Field: "pgtable.NormalizedPartitionBound.Key", Reason: noServerSpelling},
		{Field: "pgtable.DesiredExclusion.Normalized", Reason: noServerSpelling},
		{Field: "pgtable.NormalizedExclusion.SourceKey", Reason: noServerSpelling},
		{Field: "pgtable.NormalizedExclusion.Elements", Reason: noServerSpelling},
		{Field: "pgtable.NormalizedExclusion.WhereCondition", Reason: noServerSpelling},
		{Field: "pgtable.NormalizedPartition.SourceKey", Reason: noServerSpelling},
		{Field: "pgtable.NormalizedPartition.Key", Reason: noServerSpelling},
		{Field: "mssqlschema.DesiredSecurityPolicy.Normalized", Reason: noServerSpelling},
		{Field: "pgtype.DesiredDomain.Normalized", Reason: noServerSpelling},
		{Field: "pgtype.NormalizedDomain.Checks", Reason: noServerSpelling},
		{Field: "pgtype.NormalizedDomain.Default", Reason: noServerSpelling},
		{Field: "pgtype.NormalizedDomain.Unanswered", Reason: noServerSpelling},
		{Field: "pgtype.NormalizedExpression.Refused", Reason: noServerSpelling},
		{Field: "pgtype.NormalizedExpression.SQL", Reason: noServerSpelling},
		{Field: "pgpublication.Member.Columns", Reason: publicationFilter},
		{Field: "pgpublication.Member.RowFilter", Reason: publicationFilter},
		{Field: "schemamodel.Database.Facets", Reason: unknownFacet},
		{Field: "schemamodel.Enum.Facets", Reason: unknownFacet},
		{
			Field: "schemamodel.Field.OwnedSequenceType",
			Reason: "no declaration writes it: only a schema converted from a read of PostgreSQL carries it, where " +
				"the sequence a serial column owns has another type than the column",
		},
		{Field: "schemamodel.Field.UniqueExpr", Reason: "every target refuses it: uniqueness over an expression is not implemented"},
		{Field: "schemamodel.Schema.Facets", Reason: unknownFacet},
		{Field: "schemamodel.Sequence.Facets", Reason: unknownFacet},
		{Field: "tsschema.DesiredContinuousAggregate.Normalized", Reason: noServerSpelling},
		{Field: "tsschema.NormalizedBody.Body", Reason: noServerSpelling},
		{Field: "schemamodel.Grant.ObjectKind", Reason: providerOnly},
		{Field: "schemamodel.Grant.OnDatabase", Reason: providerOnly},
		{Field: "schemamodel.Grant.OnObject", Reason: providerOnly},
		{Field: "schemamodel.Role.Group", Reason: providerOnly},
		{Field: "schemamodel.Trigger.WhenUnread", Reason: "only a declaration converted from a read that could " +
			"not report a WHEN condition carries it, and a plan that would write such a trigger is refused, so no " +
			"census fixture declares it; the trigger comparison and planner tests measure it"},
		{Field: "schemamodel.Role.MemberOfStated", Reason: "it decides only whether a membership the server " +
			"holds and the declaration leaves out is revoked, and a round trip reads back no membership its " +
			"fixture does not declare; the membership comparison tests measure it"},
	}
}

// alternates holds valid values for each field that removing or perturbing
// cannot change without a refusal, so the probe can change it and still be
// compared. A refusal proves the conversion validates the field; it does not
// prove the comparison reads it.
//
// The n-th instance of the field a fixture declares takes the n-th value,
// cycling, so a field whose instances must differ -- the tiers of one TTL --
// stays valid.
func alternates() map[string][]any {
	return map[string][]any{
		// Another mode is valid only without an OFFSET; the AFTER fixture
		// changes to EVERY.
		"chschema.Schedule.Mode": {"EVERY"},
		// A mode is one of three keywords, and INVOKER is refused on a
		// materialized view.
		"chschema.ViewSecurity.Mode": {"NONE"},
		// Change the column to another valid type so the comparison reaches
		// the decision about replacing the view.
		"chschema.DesiredViewStorage.PlainColumns": {"`id` UInt32"},
		// A key layout facet requires a valid keyword. Change NONCLUSTERED
		// to CLUSTERED to measure an explicit layout change in both directions.
		"mssqlkey.Clustering.Layout": {mssqlkey.Clustered},
		// A role setting's value is SQL the owner reads, so a suffix makes it
		// text no statement may carry; another value of each setting is a
		// change it can plan.
		"pgrole.Setting.Value": {"'$user', app", "'45s'"},
		// Trigger events and cast methods take a fixed vocabulary.
		"pgobjects.Definition.Event":  {"ddl_command_start"},
		"pgobjects.Definition.Method": {"BINARY"},
		// Perturbing the two-word target type leaves an invalid SQL name.
		"pgobjects.Definition.Target": {"uuid"},
		// Constraint contexts reject unknown kinds. A different common kind
		// lets the probe measure comparison rather than input validation.
		"schemamodel.Constraint.Type": {"UNIQUE"},
		// Removing a ClickHouse index's type leaves an index the comparison
		// refuses as not inspected; another type is a change it can plan.
		"schemamodel.Index.Overrides": {map[string]map[string]string{"clickhouse": {"type": "minmax", "granularity": "4"}}},
		// Another host string names no table, so the index moves to the other
		// table of the two-table fixtures instead.
		"schemamodel.Index.StructName": {"A"},
		// A suffix makes a character set no server knows, whose default
		// collation nothing can say; another known one is a change.
		"mysqlschema.DesiredColumnSettings.Charset": {"utf8mb4"},
		"mysqlschema.DesiredTable.Charset":          {"utf8mb4"},
		// Several integer types are one type on some engines; a text type is
		// another type on each.
		"schemamodel.EmbeddedField.Type": {"TEXT"},
		"schemamodel.Index.TableName":    {"a"},
	}
}

// Alternates is every field with alternate values, sorted, for the gate that
// checks each names a field and fits its type.
func Alternates() []string {
	names := make([]string, 0, len(alternates()))
	for name := range alternates() {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// RoundTripLosses is every fixture whose round trip is known to plan a change.
func RoundTripLosses() []RecordedLoss { return slices.Clone(roundTripLosses) }

var roundTripLosses = []RecordedLoss{
	{Fixtures: []string{"grant-routine"}, Dialects: []string{"postgres"}, Directions: []Direction{FromCatalog}, Reason: lossRoutinePublicExecute},
	// On Oracle and SQL Server the validation is the deliberate answer: an
	// untrusted constraint has no spelling in a schema file, which states it
	// validated (stokaro/ptah#7359).
	{
		Fixtures:   []string{"constraint-check-not-valid"},
		Dialects:   []string{"clickhouse", "mariadb", "mysql", "oracle", "sqlite", "sqlserver"},
		Directions: []Direction{FromCatalog},
		Reason:     lossNotValidUnwritten,
	},
}

// RoundTripGaps is every compared field a conversion or the comparison is
// known to drop, with the issue that owns the repair.
func RoundTripGaps() []Unreached { return slices.Clone(roundTripGaps) }

var roundTripGaps = []Unreached{
	{Field: "schemamodel.Constraint.UsingMethod", Dialects: []string{"mysql"}, Issue: issueMemoryMethod, Reason: gapMemoryIndexMethod},
	{Field: "schemamodel.Table.Engine", Dialects: []string{"mariadb", "mysql"}, Issue: issueTableEngine, Reason: gapCommonEngine},
	{Field: "schemamodel.Table.PrimaryKeyMethod", Dialects: []string{"mysql"}, Issue: issueMemoryMethod, Reason: gapMemoryIndexMethod},
}

// RoundTripExemptions is every compared field that does not reach a plan by
// design, with the reason.
func RoundTripExemptions() []Unreached { return slices.Clone(roundTripExemptions) }

var roundTripExemptions = []Unreached{
	{Field: "mssqlproperty.Property.Column", Dialects: []string{"sqlserver"}, Reason: exemptReferenceIdentity},
	{Field: "mssqlproperty.Property.Name", Dialects: []string{"sqlserver"}, Reason: exemptReferenceIdentity},
	{Field: "mssqlproperty.Property.Schema", Dialects: []string{"sqlserver"}, Reason: exemptReferenceIdentity},
	{Field: "mssqlproperty.Property.Table", Dialects: []string{"sqlserver"}, Reason: exemptReferenceIdentity},
	{Field: "mssqlstorage.DesiredFilegroup.Name", Dialects: []string{"sqlserver"}, Reason: exemptReferenceIdentity},
	{Field: "mssqlstorage.DesiredFunction.Name", Dialects: []string{"sqlserver"}, Reason: exemptReferenceIdentity},
	{Field: "mssqlstorage.DesiredScheme.Name", Dialects: []string{"sqlserver"}, Reason: exemptReferenceIdentity},
	{Field: "synonym.Synonym.Name", Dialects: []string{"oracle", "sqlserver"}, Reason: exemptReferenceIdentity},
	{Field: "synonym.Synonym.Schema", Dialects: []string{"oracle", "sqlserver"}, Reason: exemptReferenceIdentity},
	{Field: "mysqlschema.DesiredIndexBlockSize.KeyBlockSize", Dialects: []string{"mysql"}, Reason: exemptDiscardedBlockSize},
	{Field: "schemamodel.Constraint.Facets", Dialects: []string{"mysql"}, Reason: exemptDiscardedBlockSize},
	{Field: "schemamodel.Table.PrimaryKeyFacets", Dialects: []string{"mysql"}, Reason: exemptDiscardedBlockSize},
	{Field: "mysqlschema.DesiredTable.AutoIncrement", Dialects: []string{"mariadb", "mysql"}, Reason: exemptFirstCounterValue},
	{Field: "mysqlschema.DesiredTable.Engine", Dialects: []string{"mariadb", "mysql"}, Reason: exemptTableEngineChange},
	{Field: "schemamodel.Table.Overrides", Dialects: []string{"mysql"}, Reason: exemptTableEngineChange},
	{Field: "schemamodel.Database.Schemas", Dialects: []string{"clickhouse", "mariadb", "mysql"}, Reason: exemptWholeServer},
	{Field: "schemamodel.Schema.Name", Dialects: []string{"clickhouse", "mariadb", "mysql"}, Reason: exemptWholeServer},
	{Field: "schemamodel.Field.GeneratedExpression", Dialects: []string{"oracle"}, Reason: exemptOracleGenerated},
	{Field: "schemamodel.Field.TypeIsDeclaredText", Dialects: []string{"clickhouse", "sqlite"}, Reason: exemptTypeSpelling},
	{Field: "schemamodel.Field.TypeRawSQL", Dialects: []string{"clickhouse"}, Reason: exemptTypeSpelling},
	{Field: "schemamodel.Function.Dialects", Dialects: []string{"clickhouse", "sqlite"}, Reason: exemptDialectScope},
	{
		Field:      "schemamodel.Function.Dialects",
		Dialects:   []string{"cockroachdb", "mariadb", "mysql", "oracle", "postgres", "sqlserver", "yugabytedb"},
		Directions: []Direction{ToCatalog},
		Reason:     exemptDialectScope,
	},
	{
		Field:      "schemamodel.Grant.Dialects",
		Dialects:   []string{"cockroachdb", "yugabytedb"},
		Directions: []Direction{ToCatalog},
		Reason:     exemptDialectScope,
	},
	{
		Field:      "schemamodel.MaterializedView.Dialects",
		Dialects:   []string{"clickhouse", "mariadb", "mysql", "oracle", "sqlite", "sqlserver"},
		Directions: []Direction{ToCatalog},
		Reason:     exemptDialectScope,
	},
	{
		Field:      "schemamodel.Sequence.Dialects",
		Dialects:   []string{"cockroachdb", "mariadb", "oracle", "sqlserver", "yugabytedb"},
		Directions: []Direction{ToCatalog},
		Reason:     exemptDialectScope,
	},
	{Field: "schemamodel.Trigger.Dialects", Dialects: []string{"clickhouse"}, Reason: exemptDialectScope},
	{
		Field:      "schemamodel.Trigger.Dialects",
		Dialects:   []string{"cockroachdb", "mariadb", "mysql", "oracle", "postgres", "sqlite", "sqlserver", "yugabytedb"},
		Directions: []Direction{ToCatalog},
		Reason:     exemptDialectScope,
	},
	{
		Field:      "schemamodel.View.Dialects",
		Dialects:   []string{"clickhouse", "mariadb", "mysql", "oracle", "sqlite"},
		Directions: []Direction{ToCatalog},
		Reason:     exemptDialectScope,
	},
	{Field: "schemamodel.Trigger.FunctionReference", Dialects: []string{"postgres"}, Reason: exemptGeneratedFunctionReference},
	{Field: "schemamodel.PrimaryKeyPart.Desc", Dialects: []string{"mariadb", "mysql", "sqlserver"}, Reason: exemptKeyPartRefusal},
	{Field: "schemamodel.PrimaryKeyPart.Prefix", Dialects: []string{"mariadb", "mysql"}, Reason: exemptKeyPartRefusal},
	{Field: "schemamodel.Table.PrimaryKeyParts", Dialects: []string{"mariadb", "mysql", "sqlserver"}, Reason: exemptKeyPartRefusal},
	{
		Field: "schemamodel.PrimaryKeyPart.Name", Dialects: []string{"clickhouse"}, Directions: []Direction{ToCatalog},
		Reason: exemptKeyPartName,
	},
	{
		Field:    "schemamodel.PrimaryKeyPart.Name",
		Dialects: []string{"cockroachdb", "mariadb", "mysql", "oracle", "postgres", "sqlite", "sqlserver", "yugabytedb"},
		Reason:   exemptKeyPartName,
	},
	{Field: "schemamodel.Table.PrimaryKeyName", Dialects: []string{"sqlite"}, Reason: exemptSQLiteKeyName},
	{
		Field:    "tsschema.DesiredContinuousAggregate.Body",
		Dialects: []string{"cockroachdb", "postgres", "yugabytedb"},
		Reason:   exemptUnqueriedQuery,
	},
	{
		Field: "schemamodel.Role.BypassRLSStated", Dialects: []string{"postgres"},
		Reason: "an omitted option and NOBYPASSRLS give a new role the same access. TestRoleBypassOptionPresence compares both with an existing role that has BYPASSRLS",
	},
	{Field: "schemaext.FullTextCatalog.Default", Dialects: []string{"sqlserver"}, Reason: "changing the default full-text catalog requires an explicit migration"},
	{Field: "schemaext.SystemPeriod.End", Dialects: []string{"sqlserver"}, Reason: exemptSystemPeriod},
	{Field: "schemaext.SystemPeriod.HiddenEnd", Dialects: []string{"sqlserver"}, Reason: exemptSystemPeriod},
	{Field: "schemaext.SystemPeriod.HiddenStart", Dialects: []string{"sqlserver"}, Reason: exemptSystemPeriod},
	{Field: "schemaext.SystemPeriod.HistorySchema", Dialects: []string{"sqlserver"}, Reason: exemptSystemPeriod},
	{Field: "schemaext.SystemPeriod.HistoryTable", Dialects: []string{"sqlserver"}, Reason: exemptSystemPeriod},
	{Field: "schemaext.SystemPeriod.Retention", Dialects: []string{"sqlserver"}, Reason: exemptSystemPeriod},
	{Field: "schemaext.SystemPeriod.Start", Dialects: []string{"sqlserver"}, Reason: exemptSystemPeriod},
	{Field: "schemaext.SystemPeriod.Unit", Dialects: []string{"sqlserver"}, Reason: exemptSystemPeriod},
	{Field: "schemaext.SystemPeriod.Versioned", Dialects: []string{"sqlserver"}, Reason: exemptSystemPeriod},
	{Field: "schemaext.TableMode.Graph", Dialects: []string{"sqlserver"}, Reason: "switching a table between ordinary, node and edge storage requires a rebuild"},
	{Field: "schemaext.TableMode.MemoryOptimized", Dialects: []string{"sqlserver"}, Reason: "switching between memory-optimized and disk storage requires a rebuild"},
	{Field: "schemaext.TableMode.Period", Dialects: []string{"sqlserver"}, Reason: exemptSystemPeriod},
	{Field: "schemamodel.Table.Mode", Dialects: []string{"sqlserver"}, Reason: "changing the storage mode or system period requires a rebuild or an explicit migration"},
	{Field: "pgobjects.Definition.Class", Dialects: []string{"postgres"}, Reason: "the object class determines its required fields, so changing only the class leaves an invalid declaration"},
	{Field: "schemamodel.Table.AssumptionsStated", Reason: "only an empty declaration distinguishes omission from removal, and the catalog records ASSUME constraints without the declaration's intent"},
	{Field: "schemamodel.Table.ProjectionsStated", Reason: "only an empty declaration distinguishes omission from removal, and the catalog records projections without the declaration's intent"},
	{Field: "schemamodel.Grant.GrantOptionRevoked",
		Dialects: []string{"cockroachdb", "mariadb", "mysql", "postgres", "sqlserver", "yugabytedb"}, Reason: exemptGrantOptionRevoked},
	{Field: "pgtable.PartitionMember.Bound", Dialects: []string{"postgres", "yugabytedb"}, Reason: "a changed bound is compared once a connected server normalizes it; without one the owner leaves the change undecided"},
	{Field: "chschema.DesiredWorkloadEntity.WorkloadEntity", Dialects: []string{"clickhouse"}, Reason: "an entity is a resource or a workload, so the owner refuses one that is neither"},
	{Field: "chschema.WorkloadEntity.Resource", Dialects: []string{"clickhouse"}, Reason: "an entity is a resource or a workload, so the owner refuses a resource whose body is removed"},
	{Field: "chschema.ResourceClause.Access", Dialects: []string{"clickhouse"}, Reason: "the owner refuses an access other than READ or WRITE, so a perturbed spelling is refused rather than planned"},
	{Field: "chschema.WorkloadSetting.Value", Dialects: []string{"clickhouse"}, Reason: "the owner checks a setting value against the setting's grammar, so a perturbed value is refused rather than planned"},
	{Field: "mysqlschema.DesiredPartition.Method", Dialects: []string{"mariadb", "mysql"}, Reason: "the owner refuses a method other than RANGE, LIST, HASH or KEY, so a perturbed spelling is refused rather than planned"},
	{Field: "pgtable.DesiredPartition.Type", Dialects: []string{"clickhouse", "oracle", "sqlite", "sqlserver"}, Reason: "the target reports PostgreSQL partition declarations as omitted and does not manage their keys"},
	{Field: "pgtable.DesiredPartition.Type", Dialects: []string{"postgres", "yugabytedb"}, Reason: "partition keys cannot change in place; the owner refuses a changed key or requests connected normalization"},
	{Field: "pgtable.DesiredPartition.Parts", Dialects: []string{"clickhouse", "oracle", "sqlite", "sqlserver"}, Reason: "the target reports PostgreSQL partition declarations as omitted and does not manage their keys"},
	{Field: "pgtable.DesiredPartition.Parts", Dialects: []string{"postgres", "yugabytedb"}, Reason: "partition keys cannot change in place; the owner refuses a changed key or requests connected normalization"},
	{Field: "pgtable.PartitionPart.Name", Dialects: []string{"clickhouse", "oracle", "sqlite", "sqlserver"}, Reason: "the target reports PostgreSQL partition declarations as omitted and does not manage their keys"},
	{Field: "pgtable.PartitionPart.Name", Dialects: []string{"postgres", "yugabytedb"}, Reason: "partition keys cannot change in place; the owner refuses a changed key or requests connected normalization"},
	{Field: "pgtable.PartitionPart.Expr", Dialects: []string{"clickhouse", "oracle", "sqlite", "sqlserver"}, Reason: "the target reports PostgreSQL partition declarations as omitted and does not manage their keys"},
	{Field: "pgtable.PartitionPart.Expr", Dialects: []string{"postgres", "yugabytedb"}, Reason: "partition keys cannot change in place; the owner refuses a changed key or requests connected normalization"},
	{Field: "pgtable.PartitionPart.Collation", Dialects: []string{"postgres", "yugabytedb"}, Reason: "partition keys cannot change in place; the owner refuses a changed key or requests connected normalization"},
	{Field: "pgtable.PartitionPart.OperatorClass", Dialects: []string{"postgres", "yugabytedb"}, Reason: "partition keys cannot change in place; the owner refuses a changed key or requests connected normalization"},
	{Field: "chschema.GranularitySetting.State", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptCoupledGranularity},
	{Field: "chschema.RoleSelection.All", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptCoupledRoleSelection},
	{Field: "chschema.Setting.State", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptCoupledSetting},
	{Field: "chschema.DesiredViewStorage.PlainColumns", Dialects: []string{"clickhouse"}, Directions: nil,
		Reason: "the comparison reports both column lists and asks the operator to re-create the view because ClickHouse cannot change its column types in place"},
	{Field: "chschema.DesiredViewStorage.ViewTarget", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewTargetRequired},
	{Field: "chschema.ViewTarget.Schema", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewTargetMove},
	{Field: "chschema.ViewTarget.Table", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewTargetMove},
	{Field: "chschema.DesiredViewStorage.Inner", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewStorageChange},
	{Field: "chschema.InnerStorage.Columns", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewStorageChange},
	{Field: "chschema.InnerStorage.Engine", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewStorageChange},
	{Field: "chschema.InnerStorage.OrderBy", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewStorageChange},
	{Field: "chschema.InnerStorage.PartitionBy", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewStorageChange},
	{Field: "chschema.InnerStorage.PrimaryKey", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewStorageChange},
	{Field: "chschema.InnerStorage.SampleBy", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewStorageChange},
	{Field: "chschema.InnerStorage.Settings", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewStorageChange},
	{Field: "chschema.InnerStorage.TTL", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptViewStorageChange},
	{Field: "pgrole.Setting.Reset", Dialects: []string{"postgres"}, Reason: exemptCoupledRoleReset},
	{Field: "coverage.Object.Kind", Dialects: nil, Directions: nil, Reason: exemptNotDescribed},
	{Field: "coverage.Object.Name", Dialects: nil, Directions: nil, Reason: exemptNotDescribed},
	{Field: "coverage.Object.Provenance", Dialects: nil, Directions: nil, Reason: exemptNotDescribed},
	{Field: "coverage.Object.Reason", Dialects: nil, Directions: nil, Reason: exemptNotDescribed},
	{Field: "coverage.Set.Objects", Dialects: nil, Directions: nil, Reason: exemptNotDescribed},
	{Field: "mssqlschema.Predicate.Type", Dialects: []string{"sqlserver"}, Directions: nil, Reason: exemptCoupledPredicateType},
	{Field: "mssqlschema.DesiredSecurityPolicy.ResolveSchema", Dialects: []string{"sqlserver"}, Directions: nil, Reason: exemptResolvedSchema},
	{Field: "mssqlschema.DesiredSecurityPolicy.ResolveTableSchema", Dialects: []string{"sqlserver"}, Directions: nil, Reason: exemptResolvedSchema},
	{Field: "pgextension.DesiredExtension.IfNotExists", Dialects: []string{"postgres", "yugabytedb"}, Directions: nil, Reason: exemptIfNotExists},
	{Field: "schemamodel.Constraint.NotValid", Dialects: []string{"cockroachdb", "postgres", "yugabytedb"}, Directions: nil, Reason: exemptNotValidPermits},
	{Field: "schemamodel.Constraint.ServerNamed", Dialects: []string{"sqlserver"}, Directions: nil, Reason: exemptServerNamedCheck},
	{Field: "schemamodel.Table.PrimaryKeyServerNamed", Dialects: []string{"sqlserver"}, Directions: nil, Reason: exemptServerNamedKey},
	{Field: "schemamodel.Sequence.CachePerSession", Dialects: []string{"cockroachdb"}, Directions: nil, Reason: exemptSequenceCacheScope},
	{Field: "pgpolicy.RoleSelector.Keyword", Dialects: []string{"cockroachdb", "postgres", "yugabytedb"}, Directions: nil, Reason: exemptRoleKeyword},
	{Field: "pgaggregate.Definition.Arguments", Dialects: []string{"postgres", "yugabytedb"}, Directions: nil, Reason: exemptAggregateArguments},
	{Field: "pgtype.DomainCheck.Expression", Dialects: []string{"postgres", "yugabytedb"}, Directions: nil, Reason: exemptDomainNormalized},
	{Field: "pgtype.DesiredRange.Cleared", Dialects: nil, Directions: nil, Reason: exemptTypeClearedAttributes},
	{Field: "oratype.DesiredDomain.Check", Dialects: []string{"oracle"}, Directions: nil, Reason: exemptOracleDomainSpelling},
	{Field: "oratype.DesiredDomain.Default", Dialects: []string{"oracle"}, Directions: nil, Reason: exemptOracleDomainSpelling},
	{Field: "oratype.DesiredDomain.DefaultExpr", Dialects: []string{"oracle"}, Directions: nil, Reason: exemptOracleDomainSpelling},
	{Field: "schemamodel.Database.FeatureCoverage", Dialects: nil, Directions: nil, Reason: exemptFeatureCoverage},
	{Field: "schemamodel.Database.NotDescribed", Dialects: nil, Directions: nil, Reason: exemptNotDescribed},
	{Field: "schemamodel.Field.Primary", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptClickHouseKey},
	{Field: "schemamodel.MaterializedView.Owner", Dialects: viewOwnerDialects, Directions: []Direction{FromCatalog}, Reason: exemptObservedOwner},
	{Field: "schemamodel.View.Owner", Dialects: viewOwnerDialects, Directions: []Direction{FromCatalog}, Reason: exemptObservedOwner},
	{Field: "pgpublication.DesiredPublication.Owner", Dialects: []string{"postgres"}, Directions: []Direction{FromCatalog}, Reason: exemptObservedOwner},
	{Field: "schemamodel.Index.Operator", Dialects: []string{"cockroachdb"}, Directions: nil, Reason: exemptCockroachOperatorClass},
	{Field: "schemamodel.Index.StorageParams", Dialects: []string{"cockroachdb"}, Directions: nil, Reason: exemptCockroachIndexStorage},
	{Field: "schemamodel.IndexPart.Collation", Dialects: []string{"cockroachdb"}, Directions: nil, Reason: exemptCockroachKeyClauses},
	{Field: "schemamodel.IndexPart.Sharding", Dialects: []string{"cockroachdb"}, Directions: nil, Reason: exemptCockroachKeyClauses},
	{Field: "schemamodel.IndexPart.NullsOrder", Dialects: []string{"cockroachdb"}, Directions: nil, Reason: exemptCockroachNullsOrder},
	{Field: "schemamodel.IndexPart.Operator", Dialects: []string{"cockroachdb"}, Directions: nil, Reason: exemptCockroachOperatorClass},
	{Field: "schemamodel.Index.StorageParams", Dialects: []string{"yugabytedb"}, Directions: nil, Reason: exemptYugabyteIndexStorage},
	{Field: "schemamodel.RLSEnabledTable.Forced", Dialects: nil, Directions: nil, Reason: exemptSharedRowSecurity},
	{Field: "schemamodel.RLSPolicy.Comment", Dialects: nil, Directions: nil, Reason: exemptSharedRowSecurity},
	{
		Field:      "schemamodel.Role.Dialects",
		Dialects:   []string{"clickhouse", "cockroachdb", "mariadb", "mysql", "oracle", "postgres", "sqlite", "sqlserver", "yugabytedb"},
		Directions: nil,
		Reason:     exemptRoleSelection,
	},
	{
		Field:      "schemamodel.Role.Password",
		Dialects:   []string{"cockroachdb", "postgres", "yugabytedb"},
		Directions: []Direction{FromCatalog},
		Reason:     exemptPassword,
	},
	{Field: "schemamodel.Schema.Charset", Dialects: []string{"mariadb", "mysql"}, Directions: nil, Reason: exemptWholeServer},
	{Field: "schemamodel.Schema.Collate", Dialects: []string{"mariadb", "mysql"}, Directions: nil, Reason: exemptWholeServer},
	{Field: "schemamodel.Schema.Comment", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptDatabaseEngine},
	{Field: "schemamodel.Schema.Engine", Dialects: []string{"clickhouse"}, Directions: nil, Reason: exemptDatabaseEngine},
	{
		Field:      "schemamodel.Sequence.IfNotExists",
		Dialects:   []string{"cockroachdb", "mariadb", "oracle", "postgres", "sqlserver", "yugabytedb"},
		Directions: nil,
		Reason:     exemptIfNotExists,
	},
	{
		Field:      "schemamodel.Table.CustomSQL",
		Dialects:   []string{"clickhouse", "cockroachdb", "mariadb", "mysql", "oracle", "postgres", "sqlite", "sqlserver", "yugabytedb"},
		Directions: nil,
		Reason:     exemptCustomSQL,
	},
	{Field: "sqlitetable.DesiredVirtual.Virtual", Dialects: []string{"sqlite"}, Directions: nil, Reason: exemptVirtualTable},
	{Field: "sqlitetable.Virtual.Arguments", Dialects: []string{"sqlite"}, Directions: nil, Reason: exemptVirtualTable},
	{Field: "sqlitetable.Virtual.Module", Dialects: []string{"sqlite"}, Directions: nil, Reason: exemptVirtualTable},
	{
		Field:      "tsschema.DesiredHypertable.IfNotExists",
		Dialects:   []string{"cockroachdb", "postgres", "yugabytedb"},
		Directions: nil,
		Reason:     exemptIfNotExists,
	},
}
