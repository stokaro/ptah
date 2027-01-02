package builtindialects

import (
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/capabilityline"
)

// yugabyteDB is YugabyteDB through its PostgreSQL-compatible YSQL API, in the
// PostgreSQL family, with PostgreSQL's identifier rules.
func yugabyteDB() descriptor.Dialect {
	return descriptor.Dialect{
		DiffClauses:   descriptor.DiffClauses{AddTableIfNotExists: true, AddColumnIfNotExists: true, AddIndexIfNotExists: true, DropTableIfExists: true, DropTableCascade: true, MaterializedWithNoData: true},
		Name:          "yugabytedb",
		Aliases:       []string{"yugabyte", "ysql"},
		Family:        "postgres",
		DefaultSchema: "public",
		// Measured on YugabyteDB 2026.1.2.0: CREATE TABLE, CREATE VIEW and
		// CREATE SEQUENCE in pg_temp, and in the session's own
		// pg_temp_<uuid>_2, create the object there with relpersistence t,
		// and so does an index on such a table. CREATE SCHEMA refuses a name
		// that begins with pg_.
		TemporarySchema:       "pg_temp",
		TemporarySchemaPrefix: "pg_temp_",
		Identifiers: descriptor.Identifiers{
			IndexNamespace: "schema",
			IndexNames:     "exact",
			TableNames:     "exact",
			ColumnNames:    "exact",
			// Measured on YugabyteDB 2026.1.2.0: a trigger h on u beside a
			// trigger h on t is created, and a second trigger h on t answers
			// `trigger "h" for relation "t" already exists`.
			Triggers: descriptor.TriggerNames{Namespace: "table"},
		},
		Placeholder: descriptor.PlaceholderDollar,

		// A YugabyteDB banner opens with the PostgreSQL compatibility version,
		// "PostgreSQL 11.2-YB-2024.2.4.0-b0", and names its own release after
		// the "-YB-" marker. The PostgreSQL 11 to 15 engine swap landed in the
		// 2025 line. A string with no readable release takes the lower arm,
		// whose plan runs on both engines (stokaro/ptah#916).
		Capabilities: descriptor.Capabilities{
			DefaultPreset: "YugabyteDB25",
			BannerTokens:  []string{"yugabyte", "-yb-"},
			Versions: descriptor.Versions{
				Scheme: "yb-release",
				Floor:  "YugabyteDB24",
				Steps: []descriptor.VersionStep{
					{Min: "2025", Preset: "YugabyteDB25"},
				},
				Attribution: "measured-lines",
				Measured:    capabilityline.YugabyteDBMeasured(),
				Newest:      capabilityline.YugabyteDB2026,
				Unreadable: descriptor.UnreadableVersion{
					Preset:     "YugabyteDB24",
					Recognized: true,
				},
			},
		},
		IdentifierLimit: descriptor.IdentifierLimit{Max: 63, Unit: "bytes", Truncates: true},

		// How a connection reaches the server.
		Driver:     "pgx",
		WireScheme: "postgres",

		Query: descriptor.Query{
			Upsert: descriptor.UpsertOnConflict,
		},
		Scripts: descriptor.Scripts{ClientDelimiters: true, Bodies: descriptor.BodiesSQLStandard},

		// The grammars the planner asks for non-blocking DDL in.
		ConcurrentIndexes: true,
		OnlineAlter:       descriptor.OnlineAlterNotValid,

		// Migrations: what the migrator reads.
		// The PostgreSQL driver and the transactional migrator path PostgreSQL
		// takes, so this is the contract that code implements; no live
		// revision-completion test drives it yet. A schema statement commits on
		// its own unless yb_ddl_transaction_block_enabled is on, and
		// internal/migratorext/postgres reads what a rollback leaves.
		DDLTransactions: "transactional",
		RevisionTable:   postgresFamilyRevisionTable(),

		Schemas: descriptor.Schemas{
			Selection: descriptor.SchemaSelectionSearchPath, Implicit: true,
			// YugabyteDB reads a name through the search path as PostgreSQL does;
			// not measured on its own server.
			BareReferenceInSessionSchema: true,
			// Measured on YugabyteDB 2026.1.2.0: the table keeps its row.
			MoveTable: "ALTER TABLE {table} SET SCHEMA {schema}",
		},
		// DROP OWNED BY and DROP ROLE IF EXISTS are PostgreSQL's, which YSQL
		// documents.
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
			IdentityRefusesInsert: descriptor.IdentityInsertGeneratedAlways,
			SequenceSeed:          postgresFamilySequenceSeed,
			SharedSequenceSeed:    postgresFamilySharedSequenceSeed,
		},
		Seeds: descriptor.Seeds{
			Transactional: true,
		},

		// How an identifier is written, and how a column's own key is named.
		Quoting: descriptor.Quoting{Style: descriptor.QuoteDouble},

		// Cleanup: what a development database cleanup reads.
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
			RevisionTables:    true,
			RevisionProbe:     postgresRevisionProbe,
			SchemaScoped:      true,
			Restrict:          true,
		},

		// Lint: what migration lint reads.
		Lint: descriptor.Lint{Analyzed: true},

		// How a schema file's names are read, and how unnamed indexes and CHECKs are named.
		//
		// Measured on 2026.1.2.0: the regclass constants are resolved as on
		// PostgreSQL.
		Names:       descriptor.Names{Unquoted: "ascii_case_insensitive", PublicKeyword: true, RegclassConstants: true},
		IndexNaming: descriptor.IndexNaming{PrimaryKeySuffix: "pkey"},
		// Measured on 2026.1.2.0 and 2025.2.9.1 beside PostgreSQL 18.6: an
		// unnamed CHECK over one column or several, a primary key, a UNIQUE
		// over one column or two and a foreign key over one column or two take
		// PostgreSQL's names, t2_y_check1 and t2_y_key1 where the plain name is
		// taken, and the same name over a long column. A NOT NULL takes no
		// name, as on PostgreSQL before 18.
		ConstraintNaming: descriptor.ConstraintNamingTableColumnsSuffix,
		// A second CREATE EXTENSION of one extension is refused, measured on
		// 2026.1.2.0: `extension "pgcrypto" already exists`.
		//
		// Measured on 2026.1.2 as on PostgreSQL: a guarded CREATE TABLE or
		// CREATE SEQUENCE after a relation of its name of any kind is skipped.
		//
		// Measured on 2024.2.11 and 2026.1.2: ADD PRIMARY KEY (b), DROP
		// CONSTRAINT a_pkey leaves the key over b, and ALTER COLUMN x SET
		// DEFAULT 3, ALTER COLUMN x DROP DEFAULT the default 3, as on PostgreSQL.
		Statements: descriptor.Statements{ViewsBlockDropTable: true, OwnerCreateOnce: true, RelationsShareNames: true, PrimaryKeyDropRunsFirst: true, DefaultDropRunsFirst: true},

		// Dev databases.
		DevRealm: descriptor.DevRealm{
			Identity:        "query",
			Query:           "SELECT current_database()",
			ScratchDatabase: true,
		},

		// How the common model is lowered for the engine.
		GeneratedColumnDefault: "STORED",
		// On YugabyteDB 2026.1.2, identity and serial columns read back NOT NULL
		// whatever their definitions say, as on PostgreSQL.
		Columns: descriptor.Columns{NationalCharAsChar: true, IdentityNotNull: true, SerialNotNull: true},
		// Measured on YugabyteDB 2026.1.2.0: a foreign key to a column no unique key
		// covers fails at CREATE TABLE, indexed or not, as on PostgreSQL.
		ForeignKeyReferencesCheckedAtCreate: true,
		// The PostgreSQL conversion, which rounds, and the PostgreSQL functions.
		Rounding: postgresRounding,
		// Comparison: what comparing a declaration with a catalog reads.
		Comparison: descriptor.Comparison{
			ForeignKeyTypeComparison: "integer-width",

			TypeAttributes: descriptor.TypeAttributes{Nullability: true},
			// A bare name folds to lower case and a quoted one keeps its case,
			// as on PostgreSQL.
			QuotedNamesKeepCase: true,
			// A condition is stored in PostgreSQL's groups and spelling,
			// measured on 2024.2.9.1 and 2026.1.2.0.
			OperatorPrecedence:   descriptor.OperatorPrecedencePostgres,
			AggregateNamesColumn: true,

			DeclaredSchemas: true,
			// Measured on YugabyteDB 2026.1.2.0: RENAME CONSTRAINT renames a
			// primary key, one a foreign key references included.
			PrimaryKeyRenames: true,
			// Measured on YugabyteDB 2026.1.2.0: ALTER COLUMN adds, changes
			// and drops an identity and sets its options, as on PostgreSQL. A
			// cache below 100 is raised to it and read back as 100
			// (ysql_sequence_cache_minval).
			IdentityColumns:         true,
			IdentitySequenceOptions: true,
			IdentityCacheFloor:      100,
			TimePrecision:           descriptor.TimePrecision{Compared: true, Default: 6},
			BareTypes:               descriptor.BareTypes{Stated: true, FloatBits: 53, RealBits: 24, MoneyScale: 2},
			ExpressionProbes:        descriptor.ExpressionProbesPostgres,
			RolePasswords:           true,
			RoutineTypeAliases:      descriptor.RoutineTypeAliasesPostgres,
			RoutineOverloads:        true,
			QualifiedTypeNames:      true,
			// The kind GeneratedColumnDefault creates a column declared with
			// none, so such a declaration compares equal to the column Ptah
			// built.
			DefaultGeneratedKind: "STORED",
		},

		// A bare type name PostgreSQL defines is the built-in type here too.
		// YugabyteDB builds a unique hash index as lsm, which takes UNIQUE,
		// and refuses one built as ybgin, measured on 2026.1.2.0: `access
		// method "ybgin" does not support unique indexes`, for gin as well.
		Preparation: descriptor.Preparation{
			PostgresBuiltInTypes:  true,
			NonUniqueIndexMethods: []string{"gin", "ybgin"},
		},

		// A serial column owns its sequence, every routine carries EXECUTE
		// for PUBLIC, and an index's declared type is its access method, as a
		// read reports them. The family holds the shared row-level security
		// model, where a policy that names no role applies to PUBLIC. An
		// imported auto-increment column is an identity generated BY DEFAULT,
		// the one spelling that keeps the declared type. `GRANT SELECT ON s1`
		// and `GRANT SELECT ON TABLE s1` grant on a sequence s1, which the read
		// reports as a sequence grant, measured on 2026.1.2 in the sequence's
		// relacl. Every database holds schema public with USAGE for PUBLIC
		// and the comment `standard public schema`, as PostgreSQL 15 and later
		// do, measured on 2026.1.2 in pg_namespace, for the yugabyte database
		// and for one CREATE DATABASE made.
		Conversion: descriptor.Conversion{
			PrimaryKeyNames:           true,
			OwnedSequences:            true,
			SequenceGrantsByName:      true,
			ImplicitRoutineGrants:     true,
			IndexTypeIsMethod:         true,
			RowLevelSecurity:          true,
			EmptyPolicyRolesArePublic: true,
			AutoIncrementIdentity:     true,
			DefaultSchemaUsage:        true,
			DefaultSchemaComment:      "standard public schema",
			// Measured in a database made by CREATE DATABASE: 2024.2.9.1
			// installs pg_stat_statements 1.6-yb-1.0, and 2026.1.2 installs
			// pg_stat_statements 1.10-yb-2.1 and postgres_fdw 1.1, each into
			// pg_catalog and owned by postgres, as template1 holds them. On
			// 2026.1.2 neither can be dropped: the gv$ foreign tables of the
			// built-in yb_global_views_server depend on both, and DROP
			// EXTENSION answers "cannot drop extension ... because other
			// objects depend on it" (stokaro/ptah#3687, stokaro/ptah#3693).
			ServerExtensions: []string{"pg_stat_statements", "postgres_fdw"},
			PortableTypes:    postgresFamilyPortableTypes(),
		},

		// Lexing and reach: what internal/dialectlexer and internal/sqlreach
		// read. 2026.1.2, measured, reads PostgreSQL's continued strings,
		// across a -- comment and in the escape mode of the first segment, and
		// U&'...' strings: `E'a' --c` and `'\''` on the next line are the
		// one constant `a'`, and U&'\0041' is `A`. It reads a block comment
		// that holds another as one comment.
		Lexical: descriptor.Lexical{EscapeStrings: true, ContinuedStrings: true, UnicodeStrings: true, NestedComments: true, DollarParameters: true},
		Reach:   postgresReach(),

		// Database URLs: what internal/atlasurl reads.
		URLs:  descriptor.URLs{DefaultPort: 5433},
		Atlas: descriptor.Atlas{DockerImages: []string{"ysql"}, DockerImageExtension: true, HCL: descriptor.AtlasHCL{TypeAliases: postgresAtlasTypeAliases()}},

		// Grammar: how the shared DDL parser reads the engine's DDL.
		// 2026.1.2 takes NOT VALID and MATCH FULL, and ALTER INDEX ... RENAME
		// TO and ATTACH PARTITION, which a dump of a partitioned table writes
		// for each partition's copy of an index. A DO block that writes no
		// LANGUAGE is read as PL/pgSQL.
		Grammar: descriptor.Grammar{
			ReferencesPrimaryKey: true,
			AlterTableIfExists:   true,
			Columns: descriptor.ColumnGrammar{
				RejectNullConflict: true, ArrayTypeKeyword: true, LiteralCasts: true, BitStringDefaults: true, HexStringDefaults: true,
				CurrentTimeKeywords:  true,
				StoredStringDefaults: true,
				ArrayConstructors:    true,
				// Measured on YugabyteDB 2026.1.2: each of these is a default
				// written bare, as on PostgreSQL 15. It has no SYSTEM_USER.
				NiladicFunctions: []string{
					"CURRENT_CATALOG", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_USER", "SESSION_USER", "USER",
				},
				BareWordRefusal: "YugabyteDB reads it as a column reference and answers cannot use column " +
					"reference in DEFAULT expression",
				DefaultPredicates: descriptor.DefaultPredicates{
					Refusal: "YugabyteDB 2026.1.2 reads a comparison, a shift and IS [NOT] DISTINCT FROM in a default written " +
						"without parentheses, and answers a syntax error to every other IS test, to AND, OR and NOT, and to " +
						"BETWEEN, IN and LIKE there; write the whole expression in parentheses, as DEFAULT (1 + 2 IS NOT NULL). " +
						"It answers operator does not exist to ==, in parentheses too; write =",
					Comparison:   true,
					Shift:        true,
					DistinctFrom: true,
				},
				// Measured on YugabyteDB 2026.1.2: DEFAULT 'now' and
				// DEFAULT ('now') on a timestamptz store the creation time,
				// and 'today' on a date the creation date.
				RelativeTimeLiterals: []string{"NOW", "TODAY", "TOMORROW", "YESTERDAY"},
			},
			Constraints: descriptor.ConstraintGrammar{
				NotValid: true,
				Match:    descriptor.Match{Clause: true},
			},
			Indexes: descriptor.IndexGrammar{Alter: descriptor.AlterIndexRename, KeyClauses: true, KeySharding: true},
			// Measured on YugabyteDB 2026.1.2.0: after SET search_path TO
			// app, CREATE TABLE t, CREATE VIEW v and a REFERENCES t clause
			// create and find app.t, app.v and app.t; after SET search_path =
			// '' a CREATE TABLE fails with "no schema has been selected to
			// create in".
			Statements: descriptor.StatementGrammar{Extensions: true, UserTypes: true, GrantTargetLists: true, SearchPath: true},
			Forms:      yugabyteStatementForms(),
			Routines: descriptor.RoutineGrammar{
				Body:                      descriptor.RoutineQuotedBody,
				TriggerConditions:         true,
				StatementTriggerByDefault: true,
				DefaultDoBlockLanguage:    descriptor.DoBlocksPLpgSQL,
			},
		},

		// Clean checks: what internal/migrateclean reads. A dev database is
		// judged by the PostgreSQL rules, as CockroachDB's is. The pinned
		// community binary does not open yugabytedb://, and its `migrate
		// apply` gate was never measured here.
		CleanCheck: descriptor.CleanCheck{Dev: true, ConnectedSchema: true},

		// Migrations: the engine's reading decides a migration file's
		// directives when its dialect is unknown, and a generated ADD VALUE is
		// planned by PostgreSQL's rule: it commits before a statement uses the
		// value.
		Migration: descriptor.Migration{
			DirectivesWithoutDialect: true,
			EnumValuesCommitFirst:    true,
		},

		// Transactions: what migration/seeder and internal/schemaclean read.
		Savepoint: descriptor.Savepoint{Create: "SAVEPOINT", Rollback: "ROLLBACK TO SAVEPOINT", Release: "RELEASE SAVEPOINT"},
		// YugabyteDB's LOCK takes ACCESS SHARE alone unless a cluster enables
		// table-level locks (enable_object_locking_for_table_locks), which is
		// off by default; no mode it takes keeps a writer out.
		ScanLock: descriptor.ScanLock{Absent: "YugabyteDB takes no table lock that keeps writers out unless the cluster enables table-level locks"},
	}
}
