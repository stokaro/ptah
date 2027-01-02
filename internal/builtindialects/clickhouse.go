package builtindialects

import (
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/capabilityline"
)

// clickHouse is ClickHouse. Its identifier rules are the conservative ones
// for an engine Ptah has not measured: exact comparison, index names scoped
// to their table, and no default schema.
func clickHouse() descriptor.Dialect {
	return descriptor.Dialect{
		DiffClauses:       descriptor.DiffClauses{AddTableIfNotExists: true, AddColumnIfNotExists: true, AddIndexIfNotExists: true, DropTableIfExists: true},
		Name:              "clickhouse",
		VulnerabilityScan: "supported",
		Aliases:           []string{"ch"},
		Identifiers: descriptor.Identifiers{
			IndexNamespace: "table",
			// Measured on ClickHouse 26.11: a table, a view or a materialized
			// view under a name another of them holds answers
			// TABLE_ALREADY_EXISTS.
			// CREATE OR REPLACE VIEW over a table leaves a view under the name.
			TableNamespace: descriptor.TableNamespace{Views: true, MaterializedViews: true, ReplaceTakesOtherKinds: true},
			IndexNames:     "exact",
			TableNames:     "exact",
			ColumnNames:    "exact",
		},
		Placeholder: descriptor.PlaceholderQuestion,
		// Measured on ClickHouse 26.11.9.22: CREATE TABLE
		// _temporary_and_external_tables.t succeeds, system.tables does not
		// list t, every read and write of it answers code 291, "Direct access
		// to `_temporary_and_external_tables` database is not allowed", and a
		// restart removes it.
		TemporarySchema: "_temporary_and_external_tables",
		// A CHECK needs a name, so Ptah gives an unnamed one its own.
		CheckNaming: descriptor.CheckNamingRequired,

		// ClickHouse has no ALTER TABLE for a change of engine, PARTITION BY,
		// PRIMARY KEY or an ORDER BY that MODIFY ORDER BY cannot make, so the
		// planner creates the table again and copies its rows when asked.
		TableRebuild: true,

		// SELECT version() answers a bare "26.7.3.19"; system.build_options
		// reports VERSION_FULL "ClickHouse 26.7.3.19", which is the server
		// naming itself. CHECK GRANT and the workload entities arrived in
		// 24.11, 25.10 is the first release that evaluates the null-safe
		// comparison in a table's stored expressions. MODIFY REFRESH resolves a
		// dependency without a database from 26.6. The 26.11 line is the first that
		// keeps a quoted not quoted in a stored definition. A string with no
		// readable version takes the lower arm: a database-realm cleanup that
		// the CHECK GRANT key guards is one Ptah would rather decline than run
		// on a privilege answer it could not obtain (stokaro/ptah#916), a table
		// that stores <=> or `not` is refused rather than planned for a server
		// that may refuse its rows or fail to read it back, and a declared
		// workload entity is refused rather than planned for a server that may
		// have none.
		// Ptah models no identifier limit for ClickHouse.
		Capabilities: descriptor.Capabilities{
			DefaultPreset: "ClickHouse24",
			BannerTokens:  []string{"clickhouse"},
			Versions: descriptor.Versions{
				Scheme: "dotted",
				Floor:  "ClickHouse24",
				Steps: []descriptor.VersionStep{
					{Min: "24.11", Preset: "ClickHouse2411"},
					{Min: "25.10", Preset: "ClickHouse2510"},
					{Min: "26.6", Preset: "ClickHouse266"},
					{Min: "26.11", Preset: "ClickHouse2611"},
				},
				Attribution: "measured-lines",
				Measured:    capabilityline.ClickHouseMeasured(),
				Newest:      capabilityline.ClickHouse2612,
			},
		},

		// How a connection reaches the server.
		Driver: "clickhouse",

		// clickhouse-go reads a proxy and its credentials from this parameter.
		URLValuedParameters: []string{"http_proxy"},

		// A URL without a database selects every visible user database.
		Schemas: descriptor.Schemas{
			Selection: descriptor.SchemaSelectionDatabase,
			// Measured on ClickHouse 26.11: a MergeTree table keeps its row
			// in the database it moves to.
			MoveTable: "RENAME TABLE {table} TO {schema}.{name}",
		},

		// ClickHouse runs DELETE, but a plain UPDATE answers `Lightweight
		// updates are not supported. Lightweight updates are supported only
		// for tables with materialized _block_number column`, a per-table
		// setting a statement cannot declare. Its own spelling, ALTER TABLE
		// ... UPDATE, is an asynchronous mutation outside any transaction, so
		// the portable builder does not write it (stokaro/ptah#941). Measured
		// on 24.10.4.191 and 25.8.30.
		Query: descriptor.Query{
			UpsertRefusal: "ClickHouse has no upsert statement: a ReplacingMergeTree deduplicates in the background " +
				"rather than at insert time, which is a table design and not a clause on this INSERT",
			UpdateRefusal: "UPDATE is not a portable statement on ClickHouse: a plain UPDATE runs only on a table " +
				"with the materialized _block_number column, which a statement cannot declare; use " +
				"ALTER TABLE … UPDATE, or enable enable_block_number_column on the table",
		},
		// clickhouse-go reports zero for every successful Exec.
		Scripts:    descriptor.Scripts{ClientDelimiters: true, Bodies: descriptor.BodiesNone, RowCountsUnmeasured: true},
		Statements: descriptor.Statements{DropTableReachesViews: true},

		// Migrations: what the migrator reads.
		DDLTransactions: "no_transaction",
		RevisionTable:   clickHouseRevisionTable(),

		// Measured on 24.10 and 26.11: DROP OWNED BY is a syntax error (code
		// 62), and DROP ROLE IF EXISTS is accepted for an absent role.
		Roles: descriptor.Roles{OutOfScope: descriptor.RoleScopeReferenced, DropIfExists: true},
		// String literals process C-style backslash escapes. A plain UPDATE
		// answers "Lightweight updates are not supported" unless the table
		// carries a materialized _block_number column, which a reference
		// table does not, so a row change is the ALTER TABLE ... UPDATE
		// mutation; the lightweight DELETE has been on by default since 23.3
		// (stokaro/ptah#3281). ClickHouse has neither transactions nor
		// savepoints, so a seed runs statement by statement into a MergeTree
		// tracker whose ORDER BY key constrains nothing.
		Literals: descriptor.Literals{
			NumericBool:      true,
			BackslashEscapes: true,
			BinaryPrefix:     "X'",
			BinarySuffix:     "'",
		},
		ManagedData: descriptor.ManagedData{
			AlterTableUpdate: true,
		},
		Seeds: descriptor.Seeds{
			Tracker: `CREATE TABLE IF NOT EXISTS ` + descriptor.TrackerTable + ` (
    seed_path String,
    env String,
    checksum String,
    applied_at DateTime
) ENGINE = MergeTree ORDER BY seed_path`,
			TablesQuery: "SELECT name FROM system.tables WHERE database = currentDatabase() AND is_temporary = 0",
		},

		// How an identifier is written, and how a column's own key is named.
		Quoting: descriptor.Quoting{Style: descriptor.QuoteBacktick},

		// Cleanup: what a development database cleanup reads.
		// The writer drops every view, dictionary and table, the reader
		// reports tables, views and materialized views and both revision
		// tables, and the writer's cleanup catalog lists the rest.
		Cleanup: descriptor.Cleanup{
			Views:             true,
			MaterializedViews: true,
			Sync:              true,
			// The limits on a dropped table's and partition's size, which
			// a server's configuration can set below what a replay wrote
			// (internal/clickhouselimits.DropSizeSettings).
			DropSettings: "SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0",
			// The cleanup catalog names its objects with their database;
			// the reader's tables and views carry none.
			QualifiedDrops: true,
		},

		// Lint: what migration lint reads.
		Lint: descriptor.Lint{
			AtlasAnalyzer: "CH",
			Analyzed:      true,
			NotNullConsequence: "ClickHouse runs the change as a mutation that fails on the first NULL (CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN) and " +
				"stays unfinished while the column is already declared non-Nullable, so every read of the table fails with the same " +
				"error until the mutation is killed and the column modified back to Nullable; a DEFAULT in the clause does not rescue the NULL",
			NotNullByType: true,
			MergeTreeKeys: true,
			// The change runs on every server of the cluster.
			AlterTableOptions: []string{"ON CLUSTER ?"},
		},

		// Dev databases. The server takes no advisory lock Ptah can hold, so runs on
		// one dev database are serialized with a lock file, which only serializes
		// runs on this machine.
		DevRealm: descriptor.DevRealm{
			Identity: "query",
			Query:    "SELECT currentDatabase()",
			FileLock: "loopback",
		},
		SchemaIsDatabase: true,

		// How the common model is lowered for the engine.
		Lexical: descriptor.Lexical{
			LineComments:               []string{"#", "//"},
			BackslashEscapes:           true,
			IdentifierBackslashEscapes: true,
			// 26.10 reads `SELECT $1abc$x; y$1abc$` as one heredoc, as it
			// does `$_$` and `$A1$`, and `SELECT 1 AS $ab$` as a column
			// alias. 24.10 also reads a tag outside ASCII and `$a-b$` as
			// heredoc tags; the descriptor field says which of them the rule
			// reads.
			HeredocDollarTags: true,
			// 26.11 and 24.10 read `SELECT 1 /* /* */ , 2 */` as one column: a
			// block comment holds block comments, each closed by its own */.
			// A reader that ends the comment at the first */ sees text the
			// server skips, and skips text the server runs.
			NestedComments: true,
			// 26.11 and 24.10 read `SELECT 1 AS a -- x\r/*\n, 2 AS b -- */`
			// as two columns, and the same with // comments: a line comment
			// ends at a line feed, and a carriage return is part of it. A
			// reader that ends the comment at the carriage return reads a
			// block comment the server never opens.
			LineCommentsEndAtLineFeed: true,
			// 26.11 and 24.10 read `SELECT ‘a\’ AS “x y”` as the string
			// a\ under the name x y: no backslash or doubled quote escapes the
			// closing quote, `’` and `”` open nothing, and an unclosed one
			// is refused with code 62. A reader that takes the left quote for an
			// operator reads `/*` inside it as a comment the server never opens.
			UnicodeQuotes: true,
			// 26.11 and 24.10 read '\x5f' as _, '\a' as BEL, '\N' as nothing,
			// '\=' and '\/' as = and /, and keep the backslash in '\z', '\%'
			// and before DEL. A reader with MySQL's escapes reads x5f and a,
			// and compares a name or a path the server reads another way.
			ControlAndHexEscapes: true,
			// 26.11.2 and 24.10.4 skip these between tokens, and no other
			// character of the Unicode categories Zs, Zl, Zp and Cf: measured
			// with `SELECT 1<c>+<c>1`, `SELECT<c>x<c>FROM<c>db.t` and `SELECT
			// f<c>(1)` for each of them. U+180E, U+200B to U+200D, U+2060 and
			// U+FEFF are format characters that White_Space leaves out, so a
			// reader of White_Space reads `remote\u200b(` as a name and an
			// operator where the server calls remote. U+1680 is White_Space,
			// and both lines refuse it.
			Whitespace: "\u0085\u00a0\u180e\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a" +
				"\u200b\u200c\u200d\u2028\u2029\u202f\u205f\u2060\u3000\ufeff",
		},
		// Measured on ClickHouse 26.10: MODIFY COLUMN cuts a Decimal, a Decimal under
		// an integer, a DateTime64 and a Time64 to the new digits and succeeds, and
		// CAST reads back what it stores. assumeNotNull lets the CAST read a NULL,
		// which it refuses to convert to a type that is not Nullable; the comparison
		// with the NULL is NULL, so the row is not counted.
		//
		// Measured on 26.11, a Decimal under Float64 and an integer under a float
		// are stored as the nearest float, 1234567890.123456789 reading back
		// 1234567890.123456768, and a DateTime64 under Date keeps its date, with
		// 1969-12-31 23:59:59 stored as 2149-06-06. A round trip reads the value
		// back in the type the column holds, with its arguments; an integer the
		// float rounds past its range wraps there, which counts the row too.
		//
		// A Nullable or LowCardinality column is read back in the type it wraps.
		// Measured on 24.10 and 26.11, Nullable(Decimal) is Decimal(10, 0), so
		// reading 1.5 back in it counts a row the change keeps, and a bare
		// Nullable is no type at all.
		Rounding: descriptor.Rounding{
			Decimal:   "{column} != CAST(assumeNotNull({column}) AS {type})",
			Temporal:  "{column} != CAST(assumeNotNull({column}) AS {type})",
			RoundTrip: "{column} != CAST(CAST(assumeNotNull({column}) AS {type}) AS {held})",
			// An array compares element by element, and a NULL element equals
			// a NULL element, so RoundTrip reads an array as it stands: measured
			// on 26.11, [1234.567, 1.5] under Array(Decimal(8, 1)) compares
			// unequal, and [1.5, NULL] equal.
			Arrays: "arrayExists(x -> isNotNull(x), {column})",
			// An integer is read back as an Int256, which holds every value of
			// the others and compares with each by value. Measured on 26.11,
			// MODIFY COLUMN stores -5 as 18446744073709551611 under UInt64, and
			// read back as an Int32 that value is -5 again, which would read
			// the change as one that keeps it. A UInt256 at or above 2^255
			// reads back negative, which counts the row it does not fit. A
			// signed integer under UInt256 is the one change this cannot read,
			// since a negative value reads back as itself, so it is refused
			// unread.
			Domains: map[string]string{
				"decimal": "Decimal{args}", "decimal32": "Decimal32{args}", "decimal64": "Decimal64{args}",
				"decimal128": "Decimal128{args}", "decimal256": "Decimal256{args}",
				"datetime": "DateTime{args}", "datetime64": "DateTime64{args}",
				"int8": "Int256", "int16": "Int256", "int32": "Int256", "int64": "Int256", "int128": "Int256",
				"int256": "Int256", "uint8": "Int256", "uint16": "Int256", "uint32": "Int256", "uint64": "Int256",
				"uint128": "Int256", "uint256": "Int256",
			},
			Wrappers: []string{"nullable", "lowcardinality"},
			// A Map and a Tuple compare element by element, and a NULL element
			// compares as NULL: measured on 24.10 and 26.11, map('a', 1.234)
			// under Map(String, Decimal(8, 1)) and (1.234, 'a') under
			// Tuple(Decimal(8, 1), String) read back unequal in the held type,
			// named tuple elements and Nullable values included, and MODIFY
			// COLUMN cuts both as it cuts a Decimal. A Variant is left out: the
			// server refuses to convert one to a Variant of other types, with
			// code 70, rather than read the values.
			Composites: []string{"map", "tuple"},
			// The server's own aliases, which name the type it stores: DEC(8,1)
			// is Decimal(8, 1) and DOUBLE PRECISION is Float64.
			Synonyms: clickHouseSynonyms,
		},
		// Comparison: what comparing a declaration with a catalog reads.
		Comparison: descriptor.Comparison{
			ServerDatabases: true, KeepUndeclaredDatabases: true,
			OmitsIndexPredicates: true,
			NullableTypes:        true,
			// Measured on 26.11, MODIFY COLUMN stores a DateTime of
			// 2024-01-01 10:00:01 as 1704103168 under Float32, and RoundTrip
			// reads it back as 09:59:28. It reads a number as seconds since
			// 1970 under DateTime and cuts the fraction, so 1.5 reads back 1.
			ConvertsTimeToNumber: true,
			ConvertsNumberToTime: true,
			// Measured on 26.12.4, MODIFY COLUMN to JSON stores the text
			// {"b":1,"a":null} as {"b":1}, and JSON to JSON(SKIP b) drops b.
			LossyJSON: true,
			// Measured on 26.12 and 24.10, CREATE TABLE and ADD COLUMN split a
			// Nested column under flatten_nested = 1, the default, and copy its
			// comment, default, codec, TTL and settings to each part. An
			// Array(Tuple(...)) stays whole, and so does a Nested inside
			// another type.
			SplitsNestedColumns: true,
			// A key does not make a column NOT NULL by itself. Measured on
			// 26.3, a sorting key accepts a Nullable column inside an
			// expression whose result is not Nullable, such as
			// ifNull(d, toDate('1970-01-01')), and any Nullable column on a
			// table with allow_nullable_key = 1, and system.columns still
			// marks it is_in_primary_key. The ClickHouse preparation states
			// which columns a table holds NOT NULL
			// (schemapreparation.Table.ColumnNullability).
			PrimaryKeyNullable: true,
			// A primary key is the PRIMARY KEY clause of a MergeTree table,
			// or its ORDER BY where the clause is left out, and takes no
			// name. Measured on 26.11 and 24.10, CREATE TABLE refuses
			// CONSTRAINT pk PRIMARY KEY (id) with a syntax error (code 62),
			// and system.tables reports the key as primary_key, an
			// expression.
			PrimaryKeyUnnamed: true,
			// ClickHouse stores a default with every operation it groups in
			// parentheses, 1 + 2 * 3 as 1 + (2 * 3), so a default is compared
			// as the operations internal/precedence reads.
			OperatorPrecedence: descriptor.OperatorPrecedenceClickHouse,
			// A column computed from an expression is MATERIALIZED unless the
			// declaration names ALIAS or EPHEMERAL, and the renderer writes a
			// portable STORED as MATERIALIZED and VIRTUAL as ALIAS.
			// system.columns reports the kind the server created.
			DefaultGeneratedKind: "MATERIALIZED",
			StoredGeneratedKind:  "MATERIALIZED",
			VirtualGeneratedKind: "ALIAS",
			// Measured on 24.10 and 26.10, `MODIFY COLUMN m REMOVE
			// MATERIALIZED` and `REMOVE ALIAS` leave an ordinary column, and a
			// MODIFY COLUMN that names only the type keeps the expression.
			GeneratedColumnsBecomePlain: true,
		},

		// An enum column is an Enum8, or an Enum16 past 127 values. A portable
		// JSON is a String and a portable TIME is refused, while JSON is a type
		// of ClickHouse's own on every line, and Time on 26.3 and later; 24.10
		// reads Time as Int64.
		Preparation: descriptor.Preparation{
			Enums:        descriptor.EnumNumbered,
			OwnTypeNames: []string{"JSON", "Time"},
		},

		// A row-level security declaration scoped to ClickHouse is its
		// owner's row policy.
		Conversion: descriptor.Conversion{
			RowPolicyOwned: true,
			PortableTypes:  clickhousePortableTypes(),
		},

		// Reach: what internal/sqlreach reads.
		Reach: clickHouseReach(),

		// Database URLs and the Atlas contract: what internal/atlasurl reads.
		URLs: descriptor.URLs{DefaultPort: 9000},
		// `mode "clickhouse" { policies = false }` leaves the row policies
		// out of the run, before system.row_policies is read, through the
		// selector type that names a ClickHouse row policy alone, and the
		// settings profiles and the named collections go the same way. A
		// resource and a workload are one kind of object here, a workload
		// entity, and a dictionary is one `objects = false` leaves out.
		Atlas: descriptor.Atlas{
			DockerDrivers: []string{"clickhouse"},
			DockerImages:  []string{"clickhouse"}, DockerImageExtension: true,
			ModeExclusions: []descriptor.ModeExclusion{
				{Attribute: "policies", Exclude: "*[type=row_policy]"},
				{Attribute: "settings_profiles", Exclude: "*[type=settings_profile]"},
				{Attribute: "named_collections", Exclude: "*[type=named_collection]"},
			},
			ModeManaged: []string{"dictionaries", "resources", "workloads"},
			HCL:         descriptor.AtlasHCL{StringTypeArguments: true, MergeTreeStorage: true},
		},

		// Grammar: how the shared DDL parser reads the engine's DDL.
		// Nullable(T), Array(T), LowCardinality(T) and Map(K, V) take bare
		// type names, so a type argument equal to a column name is ordinary.
		// ClickHouse's MODIFY COLUMN is not measured, so it is not read as
		// MySQL's. A default reads every comparison and predicate without
		// parentheses, and == as =, on 24.10 and 26.10. IS [NOT] DISTINCT
		// FROM is read as 26.10 reads it: 24.10 answers a syntax error to IS
		// DISTINCT FROM and evaluates IS NOT DISTINCT FROM only in JOIN ON,
		// so the renderer refuses it in a stored expression below 25.10
		// (capability.StoredNullSafeComparison). SHOW CREATE TABLE prints a table CHECK's
		// condition without parentheses on 24.10 and 26.11, so the condition
		// is read to the end of its element. A DEFAULT may open with an array
		// literal, which SHOW CREATE TABLE prints for an Array column, and an
		// operand may be indexed: 24.10 and 26.11 store `DEFAULT [1, 2][1]`
		// and print it as written. 24.10 and 26.11 take a default written
		// as a bare CASE ... END, as a name or a number with a `::` cast
		// after it, or opening with INTERVAL, and store each as they store it
		// in parentheses: multiIf(...), CAST(id, 'Int64'), CAST('1', 'Int32')
		// and toIntervalDay(1). 24.10 and 26.11 take a column's SETTINGS
		// (...) and STATISTICS(...), which the parser does not read, so a
		// default before either ends there and the column is refused at it.
		// An engine such as ReplacingMergeTree(ver) takes its arguments in
		// the ENGINE clause.
		Grammar: descriptor.Grammar{Routines: descriptor.RoutineGrammar{Lambda: true},
			AlterTableIfExists: true,
			TrailingTableComma: true,
			Constraints:        descriptor.ConstraintGrammar{BareCheck: true, Assume: true},
			// ClickHouse 26.12 takes LIKE as a column name, in CREATE TABLE
			// and in ADD COLUMN.
			Columns: descriptor.ColumnGrammar{
				LikeNamesColumn:       true,
				TypeArgumentsAreTypes: true, StoredStringDefaults: true, StoredStringEscapes: true, ArrayDefaults: true, ElementAccess: true,
				CaseDefaults: true, IntervalDefaults: true, WordCasts: true,
				UnreadClauses: []string{"SETTINGS", "STATISTICS"},
				GroupedTupleRefusal: "ClickHouse 24.10 reads the group around a tuple of literals as a tuple that holds it, " +
					"stored as tuple((1, 2)), while 26.3 and 26.11 read the group as the tuple itself, so the expression " +
					"means a different value on each line",
				DefaultPredicates: descriptor.DefaultPredicates{
					Refusal: "ClickHouse 24.10 and 26.10 have no shift operator and answer a syntax error at << and >>; " +
						"write bitShiftLeft(a, b) or bitShiftRight(a, b)",
					Comparison: true, DoubleEquals: true, DistinctFrom: true, Is: true,
					Logical: true, Between: true, In: true, Like: true,
				},
				ComputedKinds: clickHouseComputedKinds(),
				// Measured on ClickHouse 26.12: DEFAULT b reads the column b,
				// and DEFAULT current_user calls currentUser().
				BareWordExpressions: true,
			},
			AlterTable: descriptor.AlterTableGrammar{Modify: descriptor.ModifyOther},
			// Measured on ClickHouse 26.11: after USE other, CREATE VIEW t
			// creates other.t, and a database is the model's schema.
			// ClickHouse 26.11 takes CREATE VIEW IF NOT EXISTS, and skips it
			// over a table or a materialized view.
			Statements: descriptor.StatementGrammar{EngineArguments: true, DatabaseEngine: true, TableStructureCopy: true, UseSelectsDatabase: true, ViewIfNotExists: true, RoleIfNotExists: true},
			Forms:      clickHouseStatementForms(),
		},

		// Clean checks: what internal/migrateclean reads. The pinned
		// community binary does not open a ClickHouse URL, so a dev database
		// is refused in the shape of its other refusals.
		CleanCheck: descriptor.CleanCheck{Dev: true},
		// What a schema qualifier on a planned migration, as `migrate diff
		// --qualifier` writes one, would need on ClickHouse.
		QualifierRefusal: "ClickHouse namespaces objects by database rather than by schema within a database, so " +
			"a qualifier is a different kind of name here; enabling it needs that difference settled first, not a " +
			"dialect added to a list",

		// Migrations: the engine's reading decides a migration file's
		// directives when its dialect is unknown.
		Migration: descriptor.Migration{DirectivesWithoutDialect: true},

		// Measured on ClickHouse 26.11: LOCK is not a statement it parses, and
		// it has no transaction that a lock could last to the end of.
		ScanLock: descriptor.ScanLock{Absent: "ClickHouse has no table lock"},
	}
}

// clickHouseComputedKinds are the clauses that give a ClickHouse column its
// value in place of a DEFAULT. Measured on 24.10 and 26.10, MATERIALIZED and
// ALIAS refuse a clause without an expression, and EPHEMERAL takes one or
// none: `e Int64 EPHEMERAL` reports the expression
// defaultValueOfTypeName('Int64').
func clickHouseComputedKinds() []descriptor.ComputedKind {
	return []descriptor.ComputedKind{
		{Keyword: "MATERIALIZED"},
		{Keyword: "ALIAS"},
		{Keyword: "EPHEMERAL", ExpressionOptional: true},
	}
}

// clickHouseRevisionTable is how ClickHouse keeps the migrator's tables.
//
// The engine is named because ClickHouse gives a table none unless asked, and
// whether an unnamed one is legal at all is the server's
// default_table_engine setting, whose own default is None
// (stokaro/ptah#2234). Which engines a revision table can be is the server's
// judgment, so a configured one is passed through.
//
// partial_hashes is TEXT, never JSON NULL: ClickHouse reads a trailing NULL as
// Nullable(T), 24.x refuses Nullable(JSON) outright, and later servers coerce
// the string null into {} (#950). ClickHouse offers the migrator no
// transaction -- its writer's Commit and Rollback do nothing, which
// TestRevisionCompletionFailure_ClickHouseNoTransactionLive measures -- and a
// row changes only through a mutation, which the migrator waits for.
func clickHouseRevisionTable() descriptor.RevisionTable {
	return descriptor.RevisionTable{
		Create: createRevisions,
		CreateAtlas: `CREATE TABLE IF NOT EXISTS {table} (
    version VARCHAR(255) PRIMARY KEY,
    description TEXT NOT NULL,
    type BIGINT NOT NULL DEFAULT 2,
    applied BIGINT NOT NULL DEFAULT 0,
    total BIGINT NOT NULL DEFAULT 0,
    executed_at TIMESTAMP NOT NULL,
    execution_time BIGINT NOT NULL,
    error TEXT NULL,
    error_stmt TEXT NULL,
    hash VARCHAR(255) NOT NULL,
    partial_hashes TEXT NULL,
    operator_version VARCHAR(255) NOT NULL
){engine}`,
		CreateTags: `CREATE TABLE IF NOT EXISTS {table} (
    tag String,
    version Int64,
    recorded_at DateTime64(9, 'UTC'),
    deleted UInt8
) ENGINE = ReplacingMergeTree(recorded_at, deleted) ORDER BY tag`,
		CreateLog:      createLog,
		CreateApplyLog: createApplyLog,
		CreateSchema:   "CREATE DATABASE IF NOT EXISTS {schema}",
		EngineClause:   " ENGINE = MergeTree",
		// A Replicated database refuses a MergeTree table with code 56 under
		// database_replicated_allow_only_replicated_engine, and without it
		// keeps the table's rows on the replica that wrote them. The schema
		// apply log there takes the bare replicated engine: the server gives
		// it default_replica_path and default_replica_name, and refuses an
		// explicit path or replica name with code 36. In any other database
		// the bare engine is refused with code 36 under the stock
		// default_replica_path, whose {uuid} only a Replicated database fills
		// in. Measured on 24.10 and 26.11.
		DatabaseEngineQuery:   "SELECT engine FROM system.databases WHERE name = coalesce(nullIf(?, ''), currentDatabase())",
		DatabaseEngineClauses: map[string]string{"Replicated": " ENGINE = ReplicatedMergeTree"},
		// ALTER TABLE ... ADD without COLUMN is a syntax error here.
		AddColumn: "ADD COLUMN",
		// ClickHouse 24.10 accepts trailing NULL in CREATE TABLE but rejects
		// it in ADD COLUMN. These types preserve the shared log's nullability
		// when an older layout is upgraded in place (stokaro/ptah#6699).
		AddedColumns: map[string]string{
			"run_reference": "Nullable(String)",
			"actor_origin":  "Nullable(String)",
			"repeatable":    "Nullable(String)",
		},
		FirstRow: descriptor.FirstRowLimit,
		Update: `ALTER TABLE {table}
UPDATE {assignments}
WHERE version = ?
SETTINGS mutations_sync = 1`,
		// A key column cannot be updated, so a respelled row is a copy under
		// the new version, and the old one is deleted once it is written.
		Respell: []string{
			"INSERT INTO {table} SELECT '{file}', * EXCEPT (version) FROM {table} WHERE version = '{recorded}'",
			"ALTER TABLE {table} DELETE WHERE version = '{recorded}' SETTINGS mutations_sync = 1",
		},
		Mutations: true,
		// The record of repeatable migrations is the shared one, under the
		// engine clause. Its rows change through mutations, which the run
		// waits for on this replica, as the revision table's do. A mutation
		// reports no rows, so an attempt is no claim. The driver writes
		// bound values into the statement, so the body's length is bounded
		// by max_query_size. A repair deletes the row with DELETE FROM,
		// which ClickHouse runs as a lightweight delete.
		CreateRepeatables: createRepeatables,
		RepeatableUpdate:  "ALTER TABLE {table} UPDATE {assignments} WHERE {where} SETTINGS mutations_sync = 1",
		UncountedUpdates:  true,
		QuerySizeLimit:    "SELECT toInt64(value) FROM system.settings WHERE name = 'max_query_size'",
		QuerySizeSetting:  "max_query_size",
		UpsertTag:         "INSERT INTO {table} (tag, version, recorded_at, deleted) VALUES (?, ?, now64(9), 0)",
		TagServerTime:     true,
		TagReadSuffix:     " FINAL",
		TagTombstone:      "INSERT INTO {table} (tag, version, recorded_at, deleted) VALUES (?, 0, now64(9), 1)",
		VersionCast:       "BIGINT",
		VersionLiteral:    descriptor.VersionLiteralBackslash,
		DerivedTableAs:    " AS",
		JSONAsText:        true,
	}
}

// clickHouseSynonyms are ClickHouse's own type aliases, each with the type the
// server stores for it, as system.data_type_families lists them (alias_to) on
// 24.10 and 26.9, keyed in lower case. internal/chtype reads the same aliases
// to compare a declared type with the catalog, and this package cannot import
// it, since it imports only the descriptor contract;
// TestRoundingSynonyms_AreTheAliasesTheComparisonReads holds the two equal.
var clickHouseSynonyms = map[string]string{
	"bool": "Bool", "boolean": "Bool",
	"timestamp": "DateTime",
	"dec":       "Decimal", "fixed": "Decimal", "numeric": "Decimal",
	"enum":   "Enum",
	"binary": "FixedString",
	"float":  "Float32", "real": "Float32", "single": "Float32",
	"double": "Float64", "double precision": "Float64",
	"inet4":    "IPv4",
	"inet6":    "IPv6",
	"smallint": "Int16", "smallint signed": "Int16",
	"int": "Int32", "int signed": "Int32", "integer": "Int32", "integer signed": "Int32", "mediumint": "Int32",
	"mediumint signed": "Int32",
	"bigint":           "Int64", "bigint signed": "Int64", "signed": "Int64",
	"byte": "Int8", "int1": "Int8", "int1 signed": "Int8", "tinyint": "Int8", "tinyint signed": "Int8",
	"binary large object": "String", "binary varying": "String", "blob": "String", "bytea": "String",
	"char": "String", "char large object": "String", "char varying": "String", "character": "String",
	"character large object": "String", "character varying": "String", "clob": "String", "longblob": "String",
	"longtext": "String", "mediumblob": "String", "mediumtext": "String", "national char": "String",
	"national char varying": "String", "national character": "String",
	"national character large object": "String", "national character varying": "String", "nchar": "String",
	"nchar large object": "String", "nchar varying": "String", "nvarchar": "String", "text": "String",
	"tinyblob": "String", "tinytext": "String", "varbinary": "String", "varchar": "String",
	"varchar2":          "String",
	"smallint unsigned": "UInt16", "year": "UInt16",
	"int unsigned": "UInt32", "integer unsigned": "UInt32", "mediumint unsigned": "UInt32",
	"bigint unsigned": "UInt64", "bit": "UInt64", "set": "UInt64", "unsigned": "UInt64",
	"int1 unsigned": "UInt8", "tinyint unsigned": "UInt8",
}
