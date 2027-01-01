package builtindialects

import "ptah.run/core/platform/descriptor"

// postgres is PostgreSQL, the head of the family of engines that speak its
// wire protocol and catalog. pgx is the driver's name and postgresql the URL
// scheme libpq accepts.
func postgres() descriptor.Dialect {
	return descriptor.Dialect{
		DiffClauses:   descriptor.DiffClauses{AddTableIfNotExists: true, AddColumnIfNotExists: true, AddIndexIfNotExists: true, DropTableIfExists: true, DropTableCascade: true, MaterializedWithNoData: true},
		Name:          "postgres",
		Aliases:       []string{"pgx", "postgresql"},
		Family:        "postgres",
		DefaultSchema: "public",
		// Measured on PostgreSQL 18.7: CREATE TABLE, CREATE VIEW and CREATE
		// SEQUENCE in pg_temp create the object in the session's pg_temp_N
		// schema with relpersistence t, and so does an index on such a table.
		// A schema named temp is an ordinary schema. The same statements in
		// the session's own pg_temp_9 create temporary objects too, and in
		// pg_temp_8, which no session holds, answer "cannot create relations
		// in temporary schemas of other sessions". CREATE SCHEMA refuses a
		// name that begins with pg_, so no ordinary schema has the prefix.
		TemporarySchema:       "pg_temp",
		TemporarySchemaPrefix: "pg_temp_",
		Identifiers: descriptor.Identifiers{
			IndexNamespace: "schema",
			IndexNames:     "exact",
			TableNames:     "exact",
			ColumnNames:    "exact",
			// Measured on PostgreSQL 18.7: a trigger h on u beside a trigger h
			// on t is created, and a second trigger h on t answers `trigger
			// "h" for relation "t" already exists`.
			Triggers: descriptor.TriggerNames{Namespace: "table"},
		},
		Placeholder:       descriptor.PlaceholderDollar,
		VulnerabilityScan: "supported",

		Capabilities: descriptor.Capabilities{
			DefaultPreset: "Postgres17",
			BannerTokens:  []string{"postgres"},
			Versions:      postgresVersions(),
		},
		IdentifierLimit: descriptor.IdentifierLimit{Max: 63, Unit: "bytes", Truncates: true},

		// How a connection reaches the server.
		Driver: "pgx",

		Query: descriptor.Query{
			Upsert: descriptor.UpsertOnConflict,
		},
		Scripts: descriptor.Scripts{ClientDelimiters: true, Bodies: descriptor.BodiesSQLStandard},

		// The grammars the planner asks for non-blocking DDL in.
		ConcurrentIndexes: true,
		OnlineAlter:       descriptor.OnlineAlterNotValid,

		// Migrations: what the migrator reads.
		// DDL joins the client's transaction, so a body and the revision that
		// records it commit together, measured by
		// TestRevisionCompletionFailure_PostgresTransactionalLive.
		DDLTransactions: "transactional",
		RevisionTable:   postgresFamilyRevisionTable(),

		Schemas: postgresSchemas(),
		// Measured on 17.12: DROP OWNED BY and DROP ROLE IF EXISTS are
		// accepted, the second for an absent role too.
		Roles: descriptor.Roles{OutOfScope: descriptor.RoleScopeReferenced, Widenable: true, DropOwned: true, DropIfExists: true},
		// The bytea input reads a backslash as an escape and refuses a byte
		// that is not UTF-8 (SQLSTATE 22021), so a binary value is spelled in
		// hex digits, relying on standard_conforming_strings. A timestamp
		// literal keeps the instant its offset names.
		Literals: descriptor.Literals{
			BinaryPrefix:    `'\x`,
			BinarySuffix:    `'::bytea`,
			TimestampOffset: true,
		},
		ManagedData: descriptor.ManagedData{
			FlexibleUUID:          true,
			IdentityRefusesInsert: descriptor.IdentityInsertGeneratedAlways,
			OverrideSystemValue:   true,
			SequenceSeed:          postgresFamilySequenceSeed,
			SharedSequenceSeed:    postgresFamilySharedSequenceSeed,
		},
		Seeds: descriptor.Seeds{
			Transactional: true,
		},

		// How an identifier is written, and how a column's own key is named.
		Quoting:    descriptor.Quoting{Style: descriptor.QuoteDouble},
		ColumnKeys: descriptor.ColumnKeyTableColumnKey,

		// Cleanup: what a development database cleanup reads.
		// The writer-only catalog inventory is PostgreSQL proper's alone:
		// it is the only engine of the family the cleanup has been measured
		// against, and CockroachDB and YugabyteDB plans stay conservative
		// until theirs are.
		Cleanup: descriptor.Cleanup{
			QualifiedDrops:    true,
			ForeignKeys:       true,
			Views:             true,
			MaterializedViews: true,
			Enums:             true,
			Domains:           true,
			Composites:        true,
			Ranges:            true,
			Functions:         true,
			CatalogInventory:  true,
			RevisionTables:    true,
			RevisionProbe:     postgresRevisionProbe,
			SchemaScoped:      true,
			Restrict:          true,
		},

		// Lint: what migration lint reads.
		Lint: descriptor.Lint{
			Analyzed:         true,
			DynamicSQL:       descriptor.DynamicSQLExecute,
			InjectionAdvice:  "quote an identifier with quote_ident() or format('%I'), a literal with quote_literal() or format('%L'), and pass values through USING with $1 placeholders",
			OnlineMeasured:   true,
			TypeRestatements: descriptor.TypeRestatementsPostgres,
			AtlasAnalyzer:    "PG",
			// The advisory data reviews PostgreSQL's own contrib modules,
			// fixed in its server releases, and the dev database's catalog
			// says what an extension statement installs.
			ExtensionAdvisories: true,
			// The read lists every enum, domain, composite and range type,
			// view, materialized view, trigger and sequence of the schemas it
			// reads. Lint takes a continuous aggregate, which the read records
			// as a TimescaleDB object, as a materialized view, and a serial or
			// identity sequence off the column that owns it. What the read
			// leaves out is what a drop cannot reach: a type or a function an
			// extension owns, an internal constraint trigger, a partition's
			// copy of its parent's trigger. Routines are not listed: the read
			// leaves out aggregates and Ptah's own trigger functions, which
			// DROP FUNCTION can drop.
			ListedObjects: []string{"type", "view", "materialized_view", "trigger", "sequence"},
		},

		// How a schema file's names are read, and how unnamed indexes and CHECKs are named.
		//
		// Measured on 18.6: a column default, a view and an SQL function body
		// that name app.ids in nextval('app.ids'), currval, setval, a ::regclass
		// cast or CAST(... AS regclass) are refused with `relation "app.ids"
		// does not exist` while the database lacks it; nextval('app.ids'::text)
		// is accepted.
		Names:            descriptor.Names{Unquoted: "ascii_case_insensitive", PublicKeyword: true, RegclassConstants: true},
		IndexNaming:      descriptor.IndexNaming{PrimaryKeySuffix: "pkey"},
		ConstraintNaming: descriptor.ConstraintNamingTableColumnsSuffix,
		// Measured on 18.6: two tables of a schema each hold a CHECK named ck,
		// and one table refuses dd beside DD, which is stored as dd, and holds
		// dd beside "DD". A schema file's unquoted name is read folded, so the
		// model's names compare exactly.
		CheckNames: descriptor.CheckNames{
			Scope:   descriptor.CheckNameScopeTable,
			Refusal: `ERROR: check constraint "{name}" already exists (SQLSTATE 42710)`,
		},
		// A column's collation is written after its type and read back from
		// pg_attribute.attcollation. CockroachDB and YugabyteDB leave it
		// unset: neither renderer path nor reader has been measured there.
		Columns: descriptor.Columns{
			NationalCharAsChar: true, IdentityNotNull: true, SerialNotNull: true, Collations: true, AlterTypeResetsCollation: true,
		},
		// A second CREATE EXTENSION of one extension is refused, measured on
		// 18.6: `extension "pgcrypto" already exists`.
		//
		// Measured on 18: a guarded CREATE TABLE or CREATE SEQUENCE after a
		// table, view, materialized view or sequence of its name is skipped.
		//
		// Measured on 18: ADD PRIMARY KEY (b), DROP CONSTRAINT a_pkey leaves
		// the key over b, and with no key to drop the statement is refused.
		// ALTER COLUMN x SET DEFAULT 3, ALTER COLUMN x DROP DEFAULT leaves the
		// default 3.
		Statements: descriptor.Statements{
			ViewsBlockDropTable: true, CreateRoleOnce: true, OwnerCreateOnce: true, DoBlocks: descriptor.DoBlocksPLpgSQL, RelationsShareNames: true,
			PrimaryKeyDropRunsFirst: true, DefaultDropRunsFirst: true,
		},

		// Dev databases.
		DevRealm: postgresDevRealm,

		// How the common model is lowered for the engine.
		GeneratedTimeouts:      descriptor.GeneratedTimeouts{Lock: "3s", Statement: "30s"},
		GeneratedColumnDefault: "STORED",
		// Measured on PostgreSQL 18: a foreign key to a column no unique key covers
		// fails at CREATE TABLE with 42830, indexed or not.
		ForeignKeyReferencesCheckedAtCreate: true,
		// Measured on PostgreSQL 18.6: ALTER COLUMN TYPE rounds numeric, money,
		// timestamp, timestamptz, time, timetz and interval to the new digits, and
		// numeric under an integer, and succeeds.
		Rounding: postgresRounding,
		// Comparison: what comparing a declaration with a catalog reads.
		Comparison: descriptor.Comparison{
			ForeignKeyChecksSetNullAtWrite: true, ForeignKeyRequiresImmediateKey: true, ForeignKeyTypeComparison: "postgres",

			DeclaredRenames: true,
			TypeAttributes:  descriptor.TypeAttributes{GeneratedIdentity: true, Collation: true, Nullability: true},
			// A bare name folds to lower case and a quoted one keeps its case,
			// section 4.1.1 of the PostgreSQL manual.
			QuotedNamesKeepCase: true,
			// Table 4.2 of the PostgreSQL manual: pg_get_constraintdef prints
			// n > 0 OR n IS NULL AND n <> 5 as
			// ((n > 0) OR ((n IS NULL) AND (n <> 5))), measured on 18.
			OperatorPrecedence:   descriptor.OperatorPrecedencePostgres,
			AggregateNamesColumn: true,

			DeclaredSchemas:    true,
			TimePrecision:      descriptor.TimePrecision{Compared: true, Default: 6},
			BareTypes:          descriptor.BareTypes{Stated: true, FloatBits: 53, RealBits: 24, MoneyScale: 2},
			ForeignKeysOutside: true,
			// pg_constraint.conindid names the index, and `DROP CONSTRAINT`
			// on it answers `cannot drop constraint parent_pkey on table
			// parent because other objects depend on it`, measured on 18.6.
			// The rest of the family has not been measured.
			// Measured on 18.6. The rest of the family has not been measured.
			ForeignKeyMatchesKeyInAnyOrder: true,
			ForeignKeyHoldsItsKey:          true,
			// Without this `code bigint PRIMARY KEY` on a table that holds
			// another key, or none, plans no key and reads as synced, measured
			// on 18.6. The rest of the family has not been measured.
			ColumnPrimaryKeyIsTheTablesKey: true,
			PrimaryKeyRenames:              true,
			IdentityColumns:                true,
			IdentitySequenceOptions:        true,
			SerialOwnsSequence:             true,
			ExpressionProbes:               descriptor.ExpressionProbesPostgres,
			BatchExpressionProbes:          true,
			RolePasswords:                  true,
			DefaultGeneratedKind:           "STORED",
			RoutineTypeAliases:             descriptor.RoutineTypeAliasesPostgres,
			RoutineOverloads:               true,
			QualifiedTypeNames:             true,
			// YugabyteDB leaves this off: a routine created in pg_temp
			// outlives the rollback there, and a copy whose body reads a
			// table would hold it.
			ProbesSQLStandardBodies: true,
			// Measured on 18: after `ALTER COLUMN id TYPE bigint` on a serial
			// column its sequence is still integer and ends at 2147483647,
			// while an identity column's sequence changes with the column.
			// The rest of the family has not been measured.
			SerialSequenceType: true,
		},

		// PostgreSQL keeps one index for equal UNIQUE and PRIMARY KEY
		// constraints of a table. A
		// bare type name its catalog or grammar defines is the built-in type:
		// measured on 17.10, a user domain named money beside a pg_catalog
		// money column (stokaro/ptah#1138). Of the built-in access methods
		// only btree builds a unique index: measured on 18.6, each of the
		// others answers `access method "hash" does not support unique
		// indexes` in its own name.
		Preparation: descriptor.Preparation{
			FoldsIndexConstraints: true,
			PostgresBuiltInTypes:  true,
			NonUniqueIndexMethods: []string{"brin", "gin", "gist", "hash", "spgist"},
		},

		// A serial column owns its sequence, every routine carries EXECUTE
		// for PUBLIC, and an index's declared type is its access method, as a
		// read reports them. The family holds the shared row-level security
		// model, where a policy that names no role applies to PUBLIC. An
		// imported auto-increment column is an identity generated BY DEFAULT,
		// the one spelling that keeps the declared type. Every database holds
		// schema public with USAGE for PUBLIC and the comment `standard public
		// schema`, measured on 18.6. `GRANT SELECT ON s1` and `GRANT SELECT ON
		// TABLE s1` grant on a sequence s1, which the read reports as a
		// sequence grant, measured on 19.
		Conversion: descriptor.Conversion{
			PrimaryKeyNames:           true,
			ConstraintComments:        true,
			OwnedSequences:            true,
			SequenceGrantsByName:      true,
			ImplicitRoutineGrants:     true,
			IndexTypeIsMethod:         true,
			RowLevelSecurity:          true,
			EmptyPolicyRolesArePublic: true,
			AutoIncrementIdentity:     true,
			DefaultSchemaUsage:        true,
			DefaultSchemaComment:      "standard public schema",
			PortableTypes:             postgresFamilyPortableTypes(),
		},

		// Lexing and reach: what internal/dialectlexer and internal/sqlreach
		// read. PostgreSQL's scanner reads E'...', continued strings and
		// U&'...' strings.
		// 18.6 reads a block comment that holds another as one comment.
		Lexical: descriptor.Lexical{EscapeStrings: true, ContinuedStrings: true, UnicodeStrings: true, NestedComments: true, DollarParameters: true},
		Reach:   postgresReach(),

		// Database URLs and the Atlas contract: what internal/atlasurl and the
		// Atlas HCL reader and writer read. postgis and pgvector start their
		// projects' PostgreSQL images (stokaro/ptah#4066).
		URLs: descriptor.URLs{DefaultPort: 5432},
		Atlas: descriptor.Atlas{
			CatalogForm:   descriptor.PostgresCatalogForm,
			DockerImages:  []string{"postgres", "postgis", "pgvector"},
			DockerDrivers: []string{"postgres"},
			HCL: descriptor.AtlasHCL{
				RefusedBlocks: []string{"extension", "policy", "sequence"},
				ColumnTypes:   postgresAtlasColumnTypes(),
				TypeAliases:   postgresAtlasTypeAliases(),
			},
		},

		// Grammar: how the shared DDL parser reads the engine's DDL.
		// PostgreSQL 18.6 takes [NOT] ENFORCED after a CHECK or a foreign key,
		// one per constraint, NOT VALID with VALIDATE CONSTRAINT, MATCH FULL,
		// and answers `MATCH PARTIAL not yet implemented`. The current-time
		// words are keywords: CURRENT_TIMESTAMP() is refused. The server stores
		// one spelling of a string default, ALTER INDEX renames an index, and
		// a routine's body is a string constant in a LANGUAGE. A DO block that
		// writes no LANGUAGE is PL/pgSQL. ALTER TABLE ... ADD CONSTRAINT k
		// UNIQUE USING INDEX i makes the unique index i the key k, renaming it.
		Grammar: descriptor.Grammar{
			ReferencesPrimaryKey: true,
			AlterTableIfExists:   true,
			Columns:              postgresColumnGrammar(),
			Constraints: descriptor.ConstraintGrammar{
				TableNotNull: true,
				Enforcement:  descriptor.Enforcement{Checks: true, ForeignKeys: true, Once: true},
				NotValid:     true,
				Match:        descriptor.Match{Clause: true},
			},
			Indexes:    descriptor.IndexGrammar{Alter: descriptor.AlterIndexRename, KeyClauses: true},
			AlterTable: descriptor.AlterTableGrammar{KeyUsingIndex: true, AddNotNull: true},
			// Measured on PostgreSQL 19: after SET search_path TO a, CREATE
			// TABLE t creates a.t, and after SET search_path TO missing, b it
			// creates b.t in the first schema that exists.
			Statements: descriptor.StatementGrammar{Extensions: true, UserTypes: true, GrantTargetLists: true, SearchPath: true},
			Forms:      postgresStatementForms(),
			Routines: descriptor.RoutineGrammar{
				Body:                      descriptor.RoutineQuotedBody,
				TriggerConditions:         true,
				StatementTriggerByDefault: true,
				DefaultDoBlockLanguage:    descriptor.DoBlocksPLpgSQL,
			},
		},

		// Clean checks: what internal/migrateclean reads. The pinned
		// community binary refuses to adopt a database that holds a table,
		// measured on PostgreSQL 17 on 2026-08-07, and refuses a dev database
		// that holds one "in connected schema", measured on PostgreSQL 18 on
		// 2026-09-26. A dev database an atlas.hcl docker block provisioned
		// starts from the state the block leaves (stokaro/ptah#4056).
		CleanCheck: descriptor.CleanCheck{
			Adoption:        true,
			Dev:             true,
			ConnectedSchema: true,
			StartingPoint:   true,
		},

		// Migrations: what internal/ptahdirective, internal/migrationreplay
		// and internal/txrequire read. The engine's reading decides a migration
		// file's directives when its dialect is unknown. A value added to an
		// existing enum type is refused in a statement of the same transaction,
		// measured on PostgreSQL 18.4: `unsafe use of new value` (55P04). The
		// statements refused inside a transaction block were measured on
		// PostgreSQL 18.6, each answering `... cannot run inside a transaction
		// block` (25001). ANALYZE, REINDEX INDEX and REINDEX TABLE without
		// CONCURRENTLY, CLUSTER of a named table and DISCARD PLANS are
		// accepted there. CLUSTER with no table is refused too, but nothing
		// that follows a statement's first words tells it from CLUSTER of a
		// table, so it is not stated.
		Migration: descriptor.Migration{
			DirectivesWithoutDialect: true,
			EnumValuesCommitFirst:    true,
			RefusedInTransaction: []descriptor.TransactionRefusal{
				{Statement: "CREATE SUBSCRIPTION", StartsWith: []string{"CREATE", "SUBSCRIPTION"}},
				{Statement: "ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY", StartsWith: []string{"ALTER", "TABLE"}, Keywords: []string{"CONCURRENTLY"}},
				{Statement: "VACUUM", StartsWith: []string{"VACUUM"}},
				{Statement: "REINDEX ... CONCURRENTLY", StartsWith: []string{"REINDEX"}, Keywords: []string{"CONCURRENTLY"}},
				{Statement: "REINDEX SCHEMA, DATABASE or SYSTEM", StartsWith: []string{"REINDEX"}, Keywords: []string{"SCHEMA", "DATABASE", "SYSTEM"}},
				{Statement: "CREATE DATABASE", StartsWith: []string{"CREATE", "DATABASE"}},
				{Statement: "DROP DATABASE", StartsWith: []string{"DROP", "DATABASE"}},
				{Statement: "ALTER DATABASE ... SET TABLESPACE", StartsWith: []string{"ALTER", "DATABASE"}, Keywords: []string{"TABLESPACE"}},
				{Statement: "ALTER SYSTEM", StartsWith: []string{"ALTER", "SYSTEM"}},
				{Statement: "CREATE TABLESPACE", StartsWith: []string{"CREATE", "TABLESPACE"}},
				{Statement: "DROP TABLESPACE", StartsWith: []string{"DROP", "TABLESPACE"}},
				{Statement: "DISCARD ALL", StartsWith: []string{"DISCARD", "ALL"}},
			},
		},

		// Transactions: what migration/seeder and internal/schemaclean read.
		Savepoint: descriptor.Savepoint{Create: "SAVEPOINT", Rollback: "ROLLBACK TO SAVEPOINT", Release: "RELEASE SAVEPOINT"},
		// Measured on PostgreSQL 19: SHARE ROW EXCLUSIVE makes an INSERT wait
		// and lets a SELECT through, and conflicts with itself, so a second
		// run waits rather than deadlocks when the ALTER asks for ACCESS
		// EXCLUSIVE. LOCK TABLE outside a transaction block is refused.
		ScanLock: descriptor.ScanLock{Table: "LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE"},
	}
}

// postgresVersions is the ladder of PostgreSQL release lines.
//
// It reads the first dotted number, which a PostgreSQL banner carries first:
// "PostgreSQL 16.3 (Debian ...)". Every major from the oldest measured one, 13,
// through the newest is credited to its own line, and an older one to none.
// Postgres12 adds the stored generated column, Postgres13 DROP EXPRESSION for
// it. Postgres14 is the first with CREATE OR REPLACE TRIGGER, Postgres16 adds
// membership INHERIT and SET options, and Postgres18 differs from Postgres17 by
// the named NOT NULL constraint a live 18 persists (stokaro/ptah#2161).
// PostgreSQL 19 is a line of its own planned as Postgres18: measured on 19.0, it
// agreed with Postgres18 on all 131 decided rows.
func postgresVersions() descriptor.Versions {
	return descriptor.Versions{
		Scheme: "dotted",
		Floor:  "Postgres11",
		Steps: []descriptor.VersionStep{
			{Min: "12", Preset: "Postgres12"},
			{Min: "13", Preset: "Postgres13"},
			{Min: "14", Preset: "Postgres14"},
			{Min: "15", Preset: "Postgres15"},
			{Min: "16", Preset: "Postgres16"},
			{Min: "17", Preset: "Postgres17"},
			{Min: "18", Preset: "Postgres18"},
			{Min: "19", Preset: "Postgres18"},
		},
		Attribution: "through-newest",
		Oldest:      "13",
		Newest:      "19",
	}
}

// postgresDevRealm is how a PostgreSQL dev database is identified, scratched
// and cleaned: by its database name, inside the cluster pg_control_system
// identifies, with a scratch database of its own.
var postgresDevRealm = descriptor.DevRealm{
	Identity:        "query",
	Query:           "SELECT current_database()",
	ClusterQuery:    "SELECT system_identifier::text FROM pg_control_system()",
	ScratchDatabase: true,
	DropSchema:      "DROP SCHEMA IF EXISTS %s CASCADE",
}

// postgresAtlasColumnTypes are the column type names the pinned Atlas
// community binary v1.3.0 models as a bare HCL type for PostgreSQL, measured
// by feeding each name to it bare, as `type = <name>`, against a PostgreSQL
// 17 dev database. Names refused there are absent: hstore, citext, ltree and
// geometry are extension types the dev database does not carry, and they are
// refused when wrapped as well. The multi-word spellings PostgreSQL's catalog
// reports, such as `character varying` and `timestamp with time zone`, are
// absent because two identifiers separated by a space are not one HCL
// expression; they reach the binary through sql(). internal/atlashclrender
// says why a list that is too short is safe and one that is too long is not,
// and the Atlas CE oracle job re-measures every entry.
func postgresAtlasColumnTypes() []string {
	return []string{
		"bigint", "bigserial", "bit", "bool", "boolean", "box", "bytea", "char", "character", "cidr",
		"circle", "date", "daterange", "decimal", "float", "float4", "float8", "inet", "int", "int2",
		"int4", "int4range", "int8", "int8range", "integer", "interval", "json", "jsonb", "line", "lseg",
		"macaddr", "macaddr8", "money", "name", "numeric", "numrange", "oid", "path", "point", "polygon",
		"real", "regclass", "serial", "smallint", "smallserial", "text", "time", "timestamp", "timestamptz", "timetz",
		"tsquery", "tsrange", "tstzrange", "tsvector", "uuid", "varchar", "xml",
	}
}

func postgresAtlasTypeAliases() map[string]string {
	return map[string]string{
		"bit_varying":       "bit varying",
		"character_varying": "character varying",
		"double_precision":  "double precision",
		"year":              "interval year",
		"month":             "interval month",
		"day":               "interval day",
		"hour":              "interval hour",
		"minute":            "interval minute",
		"second":            "interval second",
		"year_to_month":     "interval year to month",
		"day_to_hour":       "interval day to hour",
		"day_to_minute":     "interval day to minute",
		"day_to_second":     "interval day to second",
		"hour_to_minute":    "interval hour to minute",
		"hour_to_second":    "interval hour to second",
		"minute_to_second":  "interval minute to second",
	}
}

// postgresFamilySequenceSeed moves the sequence a serial or identity column
// owns past the values the column holds. pg_get_serial_sequence reads its
// first argument as an identifier and its second as a stored name. A table
// with no row at or past the first value leaves the sequence alone, and so
// does one with no row at or below it, for a sequence that counts down:
// setval to the smallest value then makes the next one a step below it. On
// CockroachDB a SERIAL column takes unique_rowid() by default and owns no
// sequence: measured on v26.4.1, pg_get_serial_sequence answers NULL for it
// and setval of NULL answers NULL rather than an error.
const postgresFamilySequenceSeed = "SELECT setval(pg_get_serial_sequence('" + descriptor.SeedTableText + "', '" +
	descriptor.SeedColumnText + "'), " + descriptor.SeedAggregate + "(" + descriptor.SeedColumn + ")) FROM " +
	descriptor.SeedTable + " HAVING " + descriptor.SeedAggregate + "(" + descriptor.SeedColumn + ") " +
	descriptor.SeedComparison + " " + descriptor.SeedStart

// postgresFamilySharedSequenceSeed moves a sequence that several columns draw
// from past the values of all of them. setval reads its first argument as a
// regclass literal, which takes the sequence's name as an identifier, quoted
// and qualified where it needs to be.
const postgresFamilySharedSequenceSeed = "SELECT setval('" + descriptor.SeedSequenceText + "', " +
	descriptor.SeedAggregate + "(seed.value)) FROM (" + descriptor.SeedValues + ") AS seed (value) HAVING " +
	descriptor.SeedAggregate + "(seed.value) " + descriptor.SeedComparison + " " + descriptor.SeedStart

// postgresFamilyRounding reads a value the PostgreSQL family's conversion would
// change, with the server's own CAST, which rounds as ALTER COLUMN TYPE does: measured
// on PostgreSQL 18.6, YugabyteDB 2026.1 and CockroachDB 26.4, CAST and the ALTER read
// 1234.6, -1234.6 and 1235 back for 1234.567, -1234.567 and an integer, 10:00:01 for
// 10:00:00.987654, '1 day 02:00:00' for '1 day 02:03:04' under interval hour, and
// infinity for infinity. A decimal is compared as an unlimited numeric, since money
// has no comparison with numeric. A serial is not a type CAST takes.
//
// Temporal precision is compared in the declared type with no precision.
// An interval compares with no field limit, so a coarser last field reads as
// a change. A conversion removing a zone is checked separately by counting
// non-NULL values: a clock time does not preserve its offset or instant.
//
// A number under a floating-point type, a timestamp under a date and an array
// are read back in the type the column holds with no size. Measured on
// PostgreSQL 19 and YugabyteDB 2026.1, the server stores 1234567890.123456789
// as 1234567890.1234567 under double precision and 16777217 as 16777216 under
// real, and CAST reads a double back as a numeric of 15 significant digits and
// a real of 6, so a decimal is counted where it has more digits than that. A
// BIGINT whose double lies above the BIGINT range fails to read back, and the
// row is refused with the server's error. CockroachDB 26.4 keeps a FLOAT4 as
// eight bytes, so 16777217 reads back unchanged and no row is counted. Each
// engine keeps a timestamp's date under date, and converts an array element by
// element, numeric(8,3)[] to numeric(8,1)[] reading {1.234} back as {1.2}. An
// array that removes a zone counts the rows with an element that is not NULL.
var postgresFamilyRounding = descriptor.Rounding{
	Decimal:   "CAST({column} AS numeric) IS DISTINCT FROM CAST({column} AS {type})",
	Temporal:  "CAST({column} AS {domain}) IS DISTINCT FROM CAST({column} AS {type})",
	RoundTrip: "CAST({column} AS {held}) IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
	Arrays:    "cardinality(array_remove({column}, NULL)) > 0",
	CastTypes: map[string]string{
		"serial": "integer", "serial4": "integer", "bigserial": "bigint", "serial8": "bigint",
		"smallserial": "smallint", "serial2": "smallint",
	},
	Domains: map[string]string{"interval": "interval"},
	// Measured on PostgreSQL 19, dec(8,1) stores numeric(8,1).
	Synonyms: map[string]string{"dec": "numeric"},
}

// postgresRounding is postgresFamilyRounding with PostgreSQL's own type
// names. A domain can take any name, Oracle's number or MySQL's datetime
// among them, so a type outside these names is the user's, and a conversion
// from or to one that holds digits is refused rather than read by the
// built-in it is named like. Measured on PostgreSQL 19, ALTER COLUMN amount
// TYPE number over a domain number AS numeric(8,1) stores 1234.567 as 1234.6.
// CockroachDB names its types differently (STRING, BYTES, and a built-in
// GEOMETRY) and keeps the family rules without the list.
var postgresRounding = func() descriptor.Rounding {
	rounding := postgresFamilyRounding
	rounding.BuiltIns = postgresBuiltIns
	rounding.CatalogNames = postgresCatalogNames
	return rounding
}()

// postgresCatalogNames are the names pg_type holds for PostgreSQL's built-in
// types, which a quoted type name may be.
var postgresCatalogNames = []string{
	"bool", "bytea", "char", "name", "int8", "int2", "int4", "text", "oid", "json", "xml", "point", "lseg",
	"path", "box", "polygon", "line", "float4", "float8", "circle", "money", "macaddr", "macaddr8", "inet",
	"cidr", "bpchar", "varchar", "date", "time", "timestamp", "timestamptz", "interval", "timetz", "bit",
	"varbit", "numeric", "uuid", "tsvector", "tsquery", "jsonb", "jsonpath", "pg_lsn", "pg_snapshot",
	"txid_snapshot", "int4range", "numrange", "tsrange", "tstzrange", "daterange", "int8range",
	"int4multirange", "nummultirange", "tsmultirange", "tstzmultirange", "datemultirange", "int8multirange",
	"regclass", "regtype", "regproc", "regprocedure", "regoper", "regoperator", "regconfig", "regdictionary",
	"regnamespace", "regrole", "regcollation", "xid", "xid8", "cid", "tid",
}

// postgresColumnGrammar is how the shared DDL parser reads a PostgreSQL column:
// its default, its collation and an array value.
func postgresColumnGrammar() descriptor.ColumnGrammar {
	return descriptor.ColumnGrammar{
		RejectNullConflict: true, ArrayTypeKeyword: true, LiteralCasts: true, BitStringDefaults: true, HexStringDefaults: true,
		CurrentTimeKeywords:  true,
		StoredStringDefaults: true,
		ArrayConstructors:    true,
		QualifiedCollations:  true,
		DropStoredExpression: true,
		// Measured on PostgreSQL 16.16: each of these is a default
		// written bare, stored and printed in upper case. SYSTEM_USER
		// is new in PostgreSQL 16; an older server answers a column
		// reference error. Every other word but TRUE, FALSE, NULL and
		// the current-time keywords is one too.
		NiladicFunctions: []string{
			"CURRENT_CATALOG", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_USER", "SESSION_USER",
			"SYSTEM_USER", "USER",
		},
		BareWordRefusal: "PostgreSQL reads it as a column reference and answers cannot use column " +
			"reference in DEFAULT expression",
		DefaultPredicates: descriptor.DefaultPredicates{
			Refusal: "PostgreSQL 18 reads a comparison, a shift and IS [NOT] DISTINCT FROM in a default written " +
				"without parentheses, and answers a syntax error to every other IS test, to AND, OR and NOT, and to " +
				"BETWEEN, IN and LIKE there; write the whole expression in parentheses, as DEFAULT (1 + 2 IS NOT NULL). " +
				"It answers operator does not exist to ==, in parentheses too; write =",
			Comparison:   true,
			Shift:        true,
			DistinctFrom: true,
		},
		// Measured on PostgreSQL 18: DEFAULT 'now' on a timestamptz
		// stores the creation time, and 'today' on a date the
		// creation date.
		RelativeTimeLiterals: []string{"NOW", "TODAY", "TOMORROW", "YESTERDAY"},
	}
}

// postgresSchemas is how PostgreSQL selects schemas and the statements that move
// or rename a table or column inside them.
func postgresSchemas() descriptor.Schemas {
	return descriptor.Schemas{
		Selection: descriptor.SchemaSelectionSearchPath, Implicit: true,
		// Measured on PostgreSQL 17: REFERENCES u from a table of s1
		// references public.u under the default search path, and s1.u
		// under search_path s1, public.
		BareReferenceInSessionSchema: true,
		// Measured on PostgreSQL 19: the table keeps its row in the
		// schema it moves to, and none is left under the old name.
		MoveTable: "ALTER TABLE {table} SET SCHEMA {schema}",
		// Measured on PostgreSQL 18: a quoted "Users" renamed to users
		// keeps its rows, and so does a column renamed the same way.
		RenameTable:  "ALTER TABLE {table} RENAME TO {name}",
		RenameColumn: "ALTER TABLE {table} RENAME COLUMN {column} TO {name}",
	}
}

// postgresBuiltIns are the names a PostgreSQL type begins with: the catalog
// names, the names the grammar reads unquoted, such as integer, double
// precision and timestamp with time zone, and the serial types a column
// declaration may name, which store the integer of their width.
var postgresBuiltIns = append(append([]string(nil), postgresCatalogNames...),
	"bigint", "boolean", "character", "dec", "decimal", "double", "float", "int", "integer", "national",
	"nchar", "real", "smallint",
	"serial", "serial2", "serial4", "serial8", "smallserial", "bigserial",
)
