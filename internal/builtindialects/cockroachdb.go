package builtindialects

import (
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/capabilityline"
)

// cockroachDB is CockroachDB, in the PostgreSQL family.
//
// It resolves an unqualified name in `public`, as PostgreSQL does: measured
// on v26.3.2, search_path is `"$user", public` and a table created as `t` is
// read as `public.t`. Without the default, `t` and `public.t` are two names
// offline, and a render creates a routine returning `SETOF public.t` before
// the table `t` (stokaro/ptah#4065). Index names stay table-scoped: the same
// server accepts one index name on two tables.
func cockroachDB() descriptor.Dialect {
	return descriptor.Dialect{
		DiffClauses:   descriptor.DiffClauses{AddTableIfNotExists: true, AddColumnIfNotExists: true, AddIndexIfNotExists: true, DropTableIfExists: true, DropTableCascade: true},
		Name:          "cockroachdb",
		Aliases:       []string{"cockroach", "crdb"},
		Family:        "postgres",
		DefaultSchema: "public",
		// Measured on CockroachDB v26.4.2: CREATE TABLE in pg_temp answers
		// "temporary tables are only supported experimentally". With
		// experimental_enable_temp_tables on, CREATE TABLE, CREATE VIEW and
		// CREATE SEQUENCE in pg_temp create the object in the session's
		// pg_temp_<session>_1 with relpersistence t. CREATE SCHEMA refuses a
		// name that begins with pg_.
		TemporarySchema:       "pg_temp",
		TemporarySchemaPrefix: "pg_temp_",
		Identifiers: descriptor.Identifiers{
			IndexNamespace: "table",
			// Measured on CockroachDB 26.4: a table, a view, a materialized
			// view or a sequence under a name another of them holds answers
			// SQLSTATE 42P07. An index name is unique per table. The server
			// takes CREATE VIEW IF NOT EXISTS; it and CREATE MATERIALIZED VIEW
			// IF NOT EXISTS are skipped over a view or a materialized view,
			// and answer SQLSTATE 42809, `"t1" is not a view`, over a table
			// or a sequence.
			TableNamespace: descriptor.TableNamespace{Views: true, MaterializedViews: true, Sequences: true, ViewGuardsOwnKinds: true},
			IndexNames:     "exact",
			TableNames:     "exact",
			ColumnNames:    "exact",
			// Measured on CockroachDB v26.4.2: a trigger h on u beside a
			// trigger h on t is created, and a second trigger h on t answers
			// `trigger "h" for relation "t" already exists`.
			Triggers: descriptor.TriggerNames{Namespace: "table"},
		},
		Placeholder: descriptor.PlaceholderDollar,

		// The whole 25 line takes CockroachDB25, not only the measured 25.4
		// minor: autocommit_before_ddl defaults on across the line, measured
		// on v25.1.10, v25.2.22, v25.3.7 and v25.4.5 (stokaro/ptah#1849).
		// 26.3 is the first line carrying CREATE DOMAIN (stokaro/ptah#1735).
		Capabilities: descriptor.Capabilities{
			DefaultPreset: "CockroachDB26",
			BannerTokens:  []string{"cockroachdb"},
			Versions: descriptor.Versions{
				Scheme: "dotted",
				Floor:  "CockroachDB23",
				Steps: []descriptor.VersionStep{
					{Min: "24.3", Preset: "CockroachDB243"},
					{Min: "25", Preset: "CockroachDB25"},
					{Min: capabilityline.CockroachDB26, Preset: "CockroachDB26"},
					{Min: capabilityline.CockroachDB263, Preset: "CockroachDB263"},
					{Min: capabilityline.CockroachDB264, Preset: "CockroachDB264"},
				},
				Attribution: "measured-lines",
				Measured:    capabilityline.CockroachDBMeasured(),
				Newest:      capabilityline.CockroachDB264,
			},
		},
		IdentifierLimit: descriptor.IdentifierLimit{Max: 63, Unit: "bytes"},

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
		// revision-completion test drives it yet. From v25 a schema statement
		// commits that transaction first unless autocommit_before_ddl is off,
		// and internal/migratorext/postgres reads what a rollback leaves.
		DDLTransactions: "transactional",
		RevisionTable:   postgresFamilyRevisionTable(),

		Schemas: descriptor.Schemas{
			Selection: descriptor.SchemaSelectionSearchPath, Implicit: true,
			// CockroachDB reads a name through the search path as PostgreSQL does;
			// not measured on its own server.
			BareReferenceInSessionSchema: true,
			// Measured on CockroachDB v26.4.2: the table keeps its row.
			MoveTable: "ALTER TABLE {table} SET SCHEMA {schema}",
		},
		// Measured on v26.4.1: DROP OWNED BY is accepted for a role that owns
		// nothing, and DROP ROLE IF EXISTS for an absent role.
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
		// Measured on 26.3.2: the regclass constants PostgreSQL resolves as it
		// reads a statement are resolved too, and so is nextval('app.ids'::text).
		Names: descriptor.Names{
			Unquoted: "unicode_case_insensitive", Roles: "unicode_case_insensitive", PublicKeyword: true, RegclassConstants: true,
		},
		IndexNaming: descriptor.IndexNaming{PrimaryKeySuffix: "pkey"},
		// Measured on v26.4.1 and v25.4.21: `qty int8 CHECK (is_pos(qty))`
		// on `orders` is named `check_qty`, where PostgreSQL names it
		// `orders_qty_check`. Without it the next plan drops the CHECK the
		// server named and adds it back under the PostgreSQL name.
		CheckNaming: descriptor.CheckNamingReferencedColumns,
		// OwnerCreateOnce stays off: a second CREATE EXTENSION of one
		// extension succeeds, measured on 26.3.2.
		//
		// Measured on v26.3.2: `CREATE VIEW t AS SELECT 1; CREATE TABLE IF NOT
		// EXISTS t (a int)` is skipped with `relation "t" already exists`, and
		// so is a guarded CREATE TABLE or CREATE SEQUENCE after a table,
		// materialized view or sequence of its name; the guarded sequence
		// without a notice. Indexes are not in that namespace; see Identifiers.
		//
		// PrimaryKeyDropRunsFirst stays off. Measured on 26.4.3: ADD PRIMARY
		// KEY (b), DROP CONSTRAINT a_pkey answers `multiple primary keys for
		// table "a" are not allowed`, and the other order replaces the key.
		Statements: descriptor.Statements{ViewsBlockDropTable: true, RelationsShareNames: true},
		// Measured on v26.3.5: a serial and an identity column read back NOT NULL.
		Columns: descriptor.Columns{
			IdentityNotNull: true, SerialNotNull: true,
			// Measured on CockroachDB v26.4.3: information_schema.columns
			// reports each word as this call.
			StoredDefaultFunctions: map[string]string{
				"current_user": "current_user()", "current_role": "current_user()", "user": "current_user()",
				"session_user": "session_user()", "current_schema": "current_schema()",
				"current_catalog": "current_database()",
			},
		},

		// Dev databases. The server takes no advisory lock Ptah can hold, so runs on
		// one dev database are serialized with a lock file, which only serializes
		// runs on this machine.
		DevRealm: descriptor.DevRealm{
			Identity:        "query",
			Query:           "SELECT current_database()",
			FileLock:        "loopback",
			ScratchDatabase: true,
		},

		// How the common model is lowered for the engine.
		GeneratedColumnDefault: "STORED",
		// Measured on CockroachDB v26.4.0: a foreign key to a column no unique key
		// covers fails at CREATE TABLE with 23503, indexed or not.
		ForeignKeyReferencesCheckedAtCreate: true,
		// Measured on CockroachDB 26.4: ALTER COLUMN TYPE rounds a sized decimal,
		// timestamp, timestamptz, time and interval to the new digits, and a decimal
		// under an integer, and succeeds. An unsized decimal under a sized one is
		// refused with SQLSTATE 23514 where a value would change, which the scan
		// refuses first.
		Rounding: postgresFamilyRounding,
		// Comparison: what comparing a declaration with a catalog reads.
		// A probe's view goes in a schema, and a routine body is stored
		// reflowed and qualified: measured on v26.3.2, `SELECT * FROM
		// public.items` is stored as `SELECT public.items.id, ... FROM
		// f1.public.items;` (stokaro/ptah#4058).
		Comparison: descriptor.Comparison{
			ForeignKeyTypeComparison: "integer-width",

			TypeAttributes: descriptor.TypeAttributes{GeneratedIdentity: true, Nullability: true},
			// A bare name folds to lower case and a quoted one keeps its case,
			// as on PostgreSQL.
			QuotedNamesKeepCase: true,
			// A condition is stored in PostgreSQL's groups, with BETWEEN, IN
			// and LIKE as written and <> as !=, measured on v25.4.21 and
			// v26.4.2.
			OperatorPrecedence:   descriptor.OperatorPrecedencePostgres,
			AggregateNamesColumn: true,

			DeclaredSchemas:   true,
			TimePrecision:     descriptor.TimePrecision{Compared: true, Default: 6},
			BareTypes:         descriptor.BareTypes{Stated: true, FloatBits: 53, RealBits: 24},
			PrimaryKeyRenames: true,
			IdentityColumns:   true,
			// ALTER COLUMN SET takes each option, measured on v25.4.24 and
			// v26.4.3. CYCLE it refuses there as it does in CREATE TABLE.
			IdentitySequenceOptions: true,
			SerialDefault:           "unique_rowid()",
			ForeignKeysOutside:      true,
			// Measured on v26.3.5.
			ForeignKeyMatchesKeyInAnyOrder: true,
			// Without this `code INT8 PRIMARY KEY` on a table that holds another
			// key plans only the old key's drop, measured on v26.3.5.
			ColumnPrimaryKeyIsTheTablesKey: true,
			ExpressionProbes:               descriptor.ExpressionProbesPostgres,
			ProbeViewsInSchema:             true,
			RewritesRoutineBodies:          true,
			// Measured on v26.4.1 and v25.4.21: `INSERT INTO p VALUES (1)` is
			// stored as `INSERT INTO db.public.p VALUES (1);`, `nextval('s')`
			// as `nextval(2675:::REGCLASS)`, `'a'::mood` as `b'@':::@100212`,
			// and a view's `SELECT id FROM p` as `SELECT id FROM db.public.p`.
			// Without it a drift check over a history that holds such a
			// routine or view reports a change in every one.
			StoredBodyNamesDatabase: true,
			// Without it CREATE TEMPORARY TABLE is refused with XCEXF, and a
			// CHECK is compared as written: v26.4.1 stores `code <> 'C:x'` as
			// `(code != 'C:x'::text)`, so every such CHECK is planned again.
			TemporaryTablesSetting: "experimental_enable_temp_tables",
			// The kind GeneratedColumnDefault creates a column declared with
			// none, so such a declaration compares equal to the column Ptah
			// built. CockroachDB itself builds `AS (expr)` VIRTUAL.
			DefaultGeneratedKind: "STORED",
			RolePasswords:        true,
			RoutineTypeAliases:   descriptor.RoutineTypeAliasesPostgres,
			RoutineOverloads:     true,
			QualifiedTypeNames:   true,
			// Measured on v26.4.1 and v25.4.21: `DEFAULT g()` is stored as
			// `public.g()`. Without it the plan sets every such default again
			// on each run.
			QualifiedRoutineCalls:   true,
			CatalogTypeNames:        true,
			PrimaryKeyStoresColumns: true,
		},

		// A bare type name PostgreSQL defines is the built-in type here too.
		// An inverted index, which gin and gist build, cannot be unique,
		// measured on 26.3.2: `inverted indexes can't be unique`. Hash is no
		// access method there, unique or not.
		Preparation: descriptor.Preparation{
			PostgresBuiltInTypes:  true,
			NonUniqueIndexMethods: []string{"gin", "gist"},
		},

		// A serial column owns its sequence, every routine carries EXECUTE
		// for PUBLIC, and an index's declared type is its access method, as a
		// read reports them. The family holds the shared row-level security
		// model, where a policy that names no role applies to PUBLIC. An
		// imported auto-increment column is an identity generated BY DEFAULT,
		// the one spelling that keeps the declared type. `GRANT SELECT ON s1`
		// and `GRANT SELECT ON TABLE s1` grant on a sequence s1, which the read
		// reports as a sequence grant, measured on v26.4.1 with SHOW GRANTS ON
		// SEQUENCE. Every database holds schema public with CREATE and USAGE
		// for PUBLIC and no comment, measured on v25.4 and v26.4.2 with SHOW
		// GRANTS ON SCHEMA public.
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
			DefaultSchemaCreate:       true,
			PortableTypes:             cockroachPortableTypes(),
		},

		// Lexing and reach: what internal/dialectlexer and internal/sqlreach
		// read. CockroachDB 26.3, measured, refuses a -- comment between
		// continued strings and has no U&'...' strings, so it keeps only the
		// E'...' prefix.
		// v26.3.5 reads a block comment that holds another as one comment.
		Lexical: descriptor.Lexical{EscapeStrings: true, NestedComments: true, DollarParameters: true},
		Reach:   postgresReach(),

		// Database URLs: what internal/atlasurl reads.
		URLs:  descriptor.URLs{DefaultPort: 26257},
		Atlas: descriptor.Atlas{DockerImages: []string{"crdb"}, DockerImageExtension: true, HCL: descriptor.AtlasHCL{TypeAliases: postgresAtlasTypeAliases()}},

		// Grammar: how the shared DDL parser reads the engine's DDL.
		// v26.3.2 takes NOT VALID and MATCH FULL, refuses every deferral
		// clause, and reads INDEX in a table body as an index only before a
		// column list. An index may end with its visibility, which ALTER
		// INDEX table@index changes. A DO block that writes no LANGUAGE is
		// read as PL/pgSQL.
		Grammar: descriptor.Grammar{
			ReferencesPrimaryKey: true,
			AlterTableIfExists:   true,
			Columns: descriptor.ColumnGrammar{
				RejectNullConflict: true, ArrayTypeKeyword: true, LiteralCasts: true, BitStringDefaults: true, HexStringDefaults: true,
				CurrentTimeKeywords:  true,
				StoredStringDefaults: true,
				ArrayConstructors:    true,
				// Measured on CockroachDB v26.4.3: each of these is a default
				// written bare. It stores CURRENT_ROLE and USER as
				// current_user(), CURRENT_CATALOG as current_database(), and
				// the others as a call of their name. It has no SYSTEM_USER.
				NiladicFunctions: []string{
					"CURRENT_CATALOG", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_USER", "SESSION_USER", "USER",
				},
				BareWordRefusal: "CockroachDB v26.4.3 reads it as a column reference and answers variable " +
					"sub-expressions are not allowed in DEFAULT",
				DefaultPredicates: descriptor.DefaultPredicates{
					Refusal: "CockroachDB v26.4.1 reads a comparison, a shift and IS [NOT] DISTINCT FROM in a default written " +
						"without parentheses, and answers a syntax error to every other IS test, to AND, OR and NOT, and to " +
						"BETWEEN, IN and LIKE there; write the whole expression in parentheses, as DEFAULT (1 + 2 IS NOT NULL). " +
						"It answers a syntax error to ==, in parentheses too; write =",
					Comparison:   true,
					Shift:        true,
					DistinctFrom: true,
				},
			},
			Constraints: descriptor.ConstraintGrammar{
				NotValid: true,
				Match:    descriptor.Match{Clause: true},
				Deferral: descriptor.Deferral{
					Refusal: "CockroachDB has no deferrable constraints, and v26.3.2 refuses the clause, NOT DEFERRABLE included",
				},
			},
			Keys:    descriptor.KeyGrammar{IndexKeywords: []string{"INDEX"}, IndexKeywordsNeedColumns: true},
			Indexes: descriptor.IndexGrammar{TrailingVisibility: true, Alter: descriptor.AlterIndexVisibility, Storing: true},
			// Measured on CockroachDB v26.4.2: after SET search_path TO app,
			// CREATE TABLE t, CREATE VIEW v and a REFERENCES t clause create
			// and find app.t, app.v and app.t; after SET search_path = '' a
			// CREATE TABLE fails with 42602.
			Statements: descriptor.StatementGrammar{Extensions: true, UserTypes: true, GrantTargetLists: true, SearchPath: true, ViewIfNotExists: true},
			Forms:      cockroachStatementForms(),
			Routines: descriptor.RoutineGrammar{
				Body:                   descriptor.RoutineQuotedBody,
				TriggerConditions:      true,
				DefaultDoBlockLanguage: descriptor.DoBlocksPLpgSQL,
				// Measured on CockroachDB v26.4.2: after SET search_path TO
				// app, the bodies of a LANGUAGE SQL function, a LANGUAGE
				// plpgsql function and a procedure that read or write t2 are
				// kept as app.t2, and SELECT app.g() from a session with the
				// default path counts the rows of app.t2, not public.t2.
				BindsBody: true,
			},
		},

		// Clean checks: what internal/migrateclean reads. The pinned
		// community binary reaches CockroachDB through a postgres:// URL and
		// judges a dev database by the PostgreSQL rules, measured on
		// CockroachDB 26.2 on 2026-09-27: it refuses a table in the connected
		// schema and, with no search_path, any schema but an empty public. It
		// does not open cockroachdb://, and its `migrate apply` gate was never
		// measured here, so Ptah does not refuse an adoption.
		CleanCheck: descriptor.CleanCheck{Dev: true, ConnectedSchema: true},

		// System schemas: what internal/pgsystemschema reads. CockroachDB
		// exposes crdb_internal through the PostgreSQL catalog surface, but its
		// virtual relations are not ordinary user tables and the PostgreSQL
		// reader cannot inspect them as comparison input, so a read leaves the
		// schema out and a document may not hold it. Matching is exact: a
		// quoted CRDB_INTERNAL is the user's.
		SystemSchemas: descriptor.SystemSchemas{
			Catalog:  []string{"crdb_internal"},
			Reserved: []string{"crdb_internal"},
		},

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
		// Measured on CockroachDB 26.4: LOCK TABLE is refused (0A000). A column
		// type change also runs as a job after its transaction commits.
		ScanLock: descriptor.ScanLock{Absent: "CockroachDB has no LOCK TABLE and converts a column after the transaction commits"},
	}
}
