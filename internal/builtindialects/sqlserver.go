package builtindialects

import (
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/capabilityline"
)

// sqlServer is Microsoft SQL Server. It compares names under a catalog
// collation that only the live server knows, so offline every distinct name
// is a possible conflict; core/platform/identifier.ForSQLServerCatalog
// carries what a live catalog resolved.
func sqlServer() descriptor.Dialect {
	return descriptor.Dialect{
		DiffClauses:      descriptor.DiffClauses{DropTableIfExists: true},
		Name:             "sqlserver",
		Aliases:          []string{"mssql", "sql-server", "sql_server", "tsql", "azuresql"},
		DefaultSchema:    "dbo",
		ConstraintNaming: descriptor.ConstraintNamingServerHash,
		// Measured on SQL Server 2025: CREATE TABLE #t, dbo.#t2, [#q] and ##g
		// each create the table in tempdb rather than the connected database,
		// and an index on #t is the temporary table's.
		TemporaryTablePrefix: "#",
		// Measured on SQL Server 2025: CREATE TABLE tempdb.dbo.t and
		// tempdb..t, run from another database, each create t in tempdb,
		// where tempdb.sys.objects lists it as USER_TABLE.
		TemporaryDatabase: "tempdb",
		Identifiers: descriptor.Identifiers{
			IndexNamespace: "table",
			// Measured on SQL Server 2025: a table, a view or a sequence under
			// a name another of them holds answers Msg 2714. An index name is
			// unique per table.
			TableNamespace: descriptor.TableNamespace{Views: true, Sequences: true},
			IndexNames:     "catalog_unknown",
			TableNames:     "catalog_unknown",
			ColumnNames:    "catalog_unknown",
		},
		Placeholder: descriptor.PlaceholderAtP,

		// @@VERSION opens with the marketing year, "Microsoft SQL Server 2025
		// (RTM-CU7) ... - 17.0.4065.4", so the version is read after the dash.
		// The ladder has one arm: the three declared lines answered the
		// capability probe identically, and the version selects which line an
		// observation belongs to (stokaro/ptah#3190). A banner with no number
		// still named the server.
		Capabilities: descriptor.Capabilities{
			DefaultPreset: "SQLServer2022",
			BannerTokens:  []string{"sql server"},
			Versions: descriptor.Versions{
				Scheme:      "after-dash",
				Floor:       "SQLServer2022",
				Attribution: "measured-lines",
				Measured:    capabilityline.SQLServerMeasured(),
				Newest:      capabilityline.SQLServer2025,
				Unreadable:  descriptor.UnreadableVersion{Recognized: true},
			},
		},
		IdentifierLimit: descriptor.IdentifierLimit{Max: 128, Unit: "characters"},
		// What GRANT ALL grants on a table or a view, one row each in
		// sys.database_permissions: measured on SQL Server 2019, 2022 and
		// 2025. It leaves out ALTER, CONTROL, TAKE OWNERSHIP and VIEW
		// DEFINITION, so a role holding one of them beside a declared ALL
		// holds more than the declaration grants.
		//
		// A grant on a procedure or a function is the same statement, and
		// the reader reads it under TABLE as well. ALL grants EXECUTE on a
		// procedure, EXECUTE and REFERENCES on a scalar function, and the
		// table's list on a table-valued function: measured on 2019, 2022 and
		// 2025.
		AllPrivileges: descriptor.AllPrivileges{
			Kinds: map[string]descriptor.AllPrivilegeList{
				"TABLE":     {Privileges: []string{"DELETE", "INSERT", "REFERENCES", "SELECT", "UPDATE"}},
				"PROCEDURE": {Privileges: []string{"EXECUTE"}},
				"FUNCTION":  {Privileges: []string{"EXECUTE", "REFERENCES"}},
			},
			RoutinesByName: true,
		},

		// @@VERSION names the build and the servicing branch it is on, GDR
		// or CU, and a security fix ships as one build per branch, so a
		// scan matches the build against the fixed build of its own branch.
		VulnerabilityScan: "supported",

		// How a connection reaches the server.
		Driver: "sqlserver",

		// T-SQL has no LIMIT. It accepts OFFSET and FETCH, and only after an
		// ORDER BY, so a row limit the caller ordered by nothing gets `ORDER
		// BY (SELECT NULL)`, or `ORDER BY 1` for DISTINCT
		// (stokaro/ptah#941). GO ends a batch in sqlcmd and SSMS.
		Query:   sqlServerQuery(),
		Scripts: descriptor.Scripts{BatchSeparator: "GO", ClientDelimiters: true, Bodies: descriptor.BodiesTransactSQL},

		// Migrations: what the migrator reads.
		DDLTransactions: "transactional",
		RevisionTable:   sqlServerRevisionTable(),
		// Measured on SQL Server 2025: the table keeps its row in the schema
		// it moves to, and OBJECT_ID of the old name is NULL.
		Schemas:       sqlServerSchemas(),
		SystemSchemas: descriptor.SystemSchemas{Implicit: []string{"sys", "INFORMATION_SCHEMA"}},

		// SQL Server refuses to convert a varchar literal to varbinary, so a
		// binary value is a 0x constant. The reader marks only IDENTITY
		// columns auto-increment, and those refuse an explicit value unless
		// IDENTITY_INSERT is on.
		//
		// T-SQL has no IF NOT EXISTS on CREATE TABLE (Msg 156), so the tracker
		// is guarded by OBJECT_ID, as the migrator's revision table is, and
		// its TIMESTAMP is rowversion, a counter the server fills in (Msg 273
		// on insert), so the column is DATETIME2. The savepoint statements are
		// SAVE TRANSACTION and ROLLBACK TRANSACTION, with no release: measured
		// (stokaro/ptah#3330), SAVEPOINT answers 2812, ROLLBACK TO SAVEPOINT
		// Msg 156 and RELEASE SAVEPOINT Msg 102.
		Literals: descriptor.Literals{
			NumericBool:  true,
			BinaryPrefix: "0x",
		},
		ManagedData: descriptor.ManagedData{
			IdentityRefusesInsert: descriptor.IdentityInsertAutoIncrement,
		},
		Seeds: descriptor.Seeds{
			Tracker: `IF OBJECT_ID(N'` + descriptor.TrackerTableText + `', N'U') IS NULL
BEGIN
    CREATE TABLE ` + descriptor.TrackerTable + ` (
        seed_path VARCHAR(512) PRIMARY KEY,
        env VARCHAR(128) NOT NULL,
        checksum CHAR(64) NOT NULL,
        applied_at DATETIME2 NOT NULL
    )
END`,
			Transactional: true,
		},

		// How an identifier is written, and how a column's own key is named.
		Quoting: descriptor.Quoting{Style: descriptor.QuoteBracket},

		// Cleanup: what a development database cleanup reads.
		// The writer drops foreign keys and tables, and nothing else: the
		// reader populates views, but the writer never drops them.
		Cleanup: descriptor.Cleanup{
			ForeignKeys:    true,
			RevisionTables: true,
			RevisionProbe:  sqlServerRevisionProbe,
		},

		// Lint: what migration lint reads.
		Lint: descriptor.Lint{
			Analyzed:        true,
			DynamicSQL:      descriptor.DynamicSQLExec,
			InjectionAdvice: "pass values as parameters of sp_executesql and wrap an identifier in QUOTENAME() before it joins the text",
			NotNullConsequence: "SQL Server scans the table once to check every row and a row holding NULL fails the statement " +
				"(Msg 515, Cannot insert the value NULL into column); a DEFAULT constraint applies to new rows only",
			TypeRestatements: descriptor.TypeRestatementsAsWritten,
			// Measured on SQL Server 2025: ALTER TABLE dbo.tt DROP c3 removed
			// the CHECK c3, and DROP COLUMN a, CONSTRAINT ck drops both.
			BareAddColumnList: true,
			DropListKinds:     true,
			// Whether the constraints the statement adds or enables are
			// checked against the rows the table holds.
			AlterTableOptions: []string{"WITH CHECK", "WITH NOCHECK"},
		},

		// How a schema file's names are read, and how unnamed indexes and CHECKs are named.
		Names: descriptor.Names{Lookup: "unicode_case_insensitive", TrailingSpacesIgnored: true},
		// sys.sql_modules holds the statement, with the names in its header and
		// not in the query.
		ViewColumnNames: descriptor.ViewColumnNames{ListedApart: true},
		// Measured on SQL Server 2022 (16.0.4325.4) and 2025: a CHECK named ck on
		// one table and the same name on another of the schema is refused, and a
		// table of another schema holds ck. Whether ck and CK are one name
		// follows the database's collation: the default SQL_Latin1_General_CP1_CI_AS
		// refuses the pair, and Latin1_General_100_CS_AS accepts it. Names compare
		// exactly, so Ptah refuses only what holds under every collation and
		// leaves a difference of case to the server.
		CheckNames: descriptor.CheckNames{
			Scope:   descriptor.CheckNameScopeSchema,
			Refusal: "mssql: There is already an object named '{name}' in the database. (2714)",
			TableRefusal: "mssql: Cannot create, drop, enable, or disable more than one constraint, column, index, " +
				"or trigger named '{name}' in this context. Duplicate names are not allowed. (8168)",
		},
		// Measured on SQL Server 2025 (17.0.5065.9): `CREATE UNIQUE CLUSTERED
		// INDEX i ON dbo.v (a)` indexes a view created WITH SCHEMABINDING, and
		// answers Msg 1939 for a view that is not schema bound.
		Statements: descriptor.Statements{ViewIndexAttribute: "SCHEMABINDING", ForeignKeyBlocksDropColumn: true},
		// A read lists every database role, whatever schemas it covers.
		// Measured on 2025: DROP OWNED BY is refused with Msg 343 (unknown
		// object type OWNED), and DROP ROLE IF EXISTS is accepted for an
		// absent role.
		Roles: descriptor.Roles{OutOfScope: descriptor.RoleScopeNone, DropIfExists: true},
		// A serial type is written with IDENTITY, and the server refuses a nullable identity
		// (Msg 8147).
		// Measured on SQL Server 2025 (17.0.5065.9): sys.default_constraints
		// keeps the name CONSTRAINT df_t_code DEFAULT N'x' gives a default,
		// with is_system_named 0, and EXEC sp_rename N'[dbo].[df_t_code]',
		// N'df_t_code2', N'OBJECT' renames it.
		Columns: descriptor.Columns{
			AlterColumnKeepsRest: true, SerialNotNull: true, NamedDefaults: true,
			// Measured on SQL Server 2025: sys.default_constraints holds
			// (user_name()) for each of the three, and (suser_sname()) for
			// SYSTEM_USER.
			StoredDefaultFunctions: map[string]string{
				"current_user": "user_name()", "session_user": "user_name()", "user": "user_name()",
				"system_user": "suser_sname()",
			},
			// A column COLLATE is written after the type and compared with the
			// collation the catalog reports. A column that declares none takes
			// the database's default collation, which differs from one
			// database to the next, so the SQL Server preparation resolves it
			// from the read.
			Collations: true, InheritedCollationVaries: true,
			CollationNames: descriptor.CollationNames{DatabaseDefault: "DATABASE_DEFAULT"},
		},

		// Dev databases.
		DevRealm: descriptor.DevRealm{
			Identity:        "query",
			Query:           "SELECT DB_NAME()",
			ScratchDatabase: true,
		},

		// How the common model is lowered for the engine.
		GeneratedColumnDefault: "PERSISTED",
		// Measured on SQL Server 2025 (17.0.5035.5): a foreign key to a column no
		// primary or candidate key covers fails at CREATE TABLE with Msg 1776,
		// indexed or not.
		ForeignKeyReferencesCheckedAtCreate: true,
		// Measured on SQL Server 2022: ALTER COLUMN rounds decimal, money, datetime2,
		// time and datetimeoffset to the new digits, a datetime2 under smalldatetime
		// to the minute and under datetime to 1/300 of a second, and cuts a decimal
		// under an integer. CAST reads back what the ALTER stores. A temporal value
		// and its conversion are compared at seven digits in the declared type's
		// family, datetime2 for datetime and smalldatetime. A conversion removing
		// an offset is checked separately by counting non-NULL values, since
		// retaining the clock time does not retain its source offset.
		//
		// Measured on SQL Server 2025, a decimal under float or real and an
		// integer under real are stored as the nearest float, 1234567890.123456789
		// reading back 1234567890.123456717 under float, and a datetime2 under
		// date keeps its date. A round trip reads the value back in the type the
		// column holds; an integer and money are read back as a decimal wide
		// enough for the float, since a BIGINT or money cast from a float above
		// its range fails with an overflow.
		Rounding: descriptor.Rounding{
			Decimal:   "{column} <> CAST({column} AS {type})",
			Temporal:  "CAST({column} AS {domain}) <> CAST(CAST({column} AS {type}) AS {domain})",
			RoundTrip: "CAST({column} AS {held}) <> CAST(CAST({column} AS {type}) AS {held})",
			// Measured on SQL Server 2025, N'Привет Ω' under varchar(20) of
			// SQL_Latin1_General_CP1_CI_AS is stored as '?????? O' with no
			// error. The value is compared as bytes, since an accent- or
			// case-insensitive collation reads a replaced character as the
			// one it replaced, and with trailing spaces taken off, which char
			// pads with. nvarchar(max) holds any value the column holds, and
			// RTRIM refuses ntext with Msg 8116, so the value is cast first.
			// An ALTER COLUMN without COLLATE gives the column the database's
			// default collation, and its code page decides what is replaced:
			// an nvarchar column of Cyrillic_General_CI_AS holding N'Привет'
			// is stored as '??????' under a SQL_Latin1_General_CP1_CI_AS
			// database, where a cast in the column's own collation keeps every
			// character. The scan casts in the collation of the planned ALTER.
			CodePage: "CAST(RTRIM(CAST({column} AS nvarchar(max))) AS varbinary(max)) <> " +
				"CAST(RTRIM(CAST(CAST(CAST({column} AS nvarchar(max)) COLLATE {collation} AS {type}) AS nvarchar(max))) AS varbinary(max))",
			Domains: map[string]string{
				"datetime2": "datetime2(7)", "datetimeoffset": "datetimeoffset(7)", "time": "time(7)",
				"datetime": "datetime2(7)", "smalldatetime": "datetime2(7)",
				"decimal": "decimal{args}", "numeric": "numeric{args}", "money": "decimal(19,4)", "smallmoney": "decimal(10,4)",
				"tinyint": "decimal(38,0)", "smallint": "decimal(38,0)", "int": "decimal(38,0)", "bigint": "decimal(38,0)",
			},
			// Measured on SQL Server 2025, dec(8,1) stores decimal(8,1), double
			// precision float(53) and integer int.
			Synonyms: map[string]string{"dec": "decimal", "double precision": "float", "integer": "int"},
		},
		// Measured on SQL Server 2025: a key declared CONSTRAINT rich_pk
		// PRIMARY KEY is held as rich_pk, and an unnamed one under a name
		// the server makes up, PK__rich__3213E83F2B3A1E5C, which differs
		// from one database to the next. A description that names neither
		// creates the key as rich_pkey.
		Conversion: descriptor.Conversion{TinyIntUnsigned: true, PrimaryKeyNames: true, PortableTypes: sqlserverPortableTypes()},
		// Comparison: what comparing a declaration with a catalog reads.
		// A UNIQUE constraint and a unique index are separate objects, so
		// neither backs the other.
		Comparison: descriptor.Comparison{
			TypeAttributes: descriptor.TypeAttributes{Identity: true, Collation: true, Nullability: true},
			// Measured on SQL Server 2025: dbo.u (t_id int REFERENCES
			// app.t (id)) is accepted, and sys.foreign_keys reads it back
			// into app.t. A read of dbo alone holds the key and not app.t.
			ForeignKeysOutside:       true,
			TimePrecision:            descriptor.TimePrecision{Compared: true, Default: 7},
			TemporalDefaultFunctions: true,
			BareTypes:                descriptor.BareTypes{Stated: true, DecimalPrecision: 18, VariableLength: 1, FloatBits: 53, RealBits: 24},
			DeclaredSchemas:          true,
			MapsPortableTypes:        true,
			BitStoresBoolean:         true,
			// varchar holds the code page of its collation, so an nvarchar
			// value outside it is replaced without an error
			// ([descriptor.Rounding.CodePage]).
			CodePageText: true,
			// Measured on 2025, ALTER COLUMN reads a number as days since 1900
			// under datetime, storing 1.0000001 as 00:00:00.010, and under
			// smalldatetime, which rounds to the minute. It refuses the ALTER
			// of a number to datetime2, date or time, and of any time to a
			// number.
			ConvertsNumberToTime:           true,
			NumberTimeTypes:                "datetime smalldatetime",
			ColumnPrimaryKeyIsTheTablesKey: true,
			UniqueIndexStandsAlone:         true,
			// T-SQL has no RESTRICT: the renderer writes NO ACTION for it, which
			// refuses the change of a referenced key at the same point.
			RestrictIsNoAction: true,
			ExpressionProbes:   descriptor.ExpressionProbesSQLServer,
			AutoIncrementFlag:  true,
			// A computed column is PERSISTED or computed on read, and the
			// reader names the second VIRTUAL. One declared with no kind, or
			// STORED, is created PERSISTED. Its type and nullability are the
			// ones the server derives from the expression.
			DefaultGeneratedKind:        "PERSISTED",
			StoredGeneratedKind:         "PERSISTED",
			GeneratedColumnTypesDerived: true,
			// Measured on SQL Server 2022: a parameter declared integer or
			// datetime2(7) reads back as int and datetime2.
			RoutineTypeAliases: descriptor.RoutineTypeAliasesTSQL,
			// An index renamed only in case is rebuilt under the declared spelling.
			RespelledIndexReplaced: true,
			// Measured on SQL Server 2025 (17.0.5065.9): CREATE OR ALTER VIEW
			// on a view with a unique clustered and a nonclustered index
			// leaves sys.indexes with no row for the view.
			ViewChangeDropsIndexes: true,
			// Measured on SQL Server 2025: EXEC sp_rename N'[dbo].[rich_pkey]',
			// N'rich_pk', N'OBJECT' renames the key and the index that backs
			// it, and the key keeps its columns. A server-named key renamed
			// that way reads is_system_named 0.
			PrimaryKeyRenames: true,
			PrimaryKeyParts:   true,
			FixedIdentitySeed: true,
			// Measured on SQL Server 2025: EXEC sp_rename
			// N'[dbo].[CK__items__n__4AB81AF0]', N'items_n_check', N'OBJECT'
			// renames a CHECK the server named, which then reads
			// is_system_named 0 and keeps its definition.
			CheckRenames: true,
			// sys.foreign_keys.key_index_id names the index a foreign key is
			// bound to. Measured on SQL Server 2025: DROP CONSTRAINT on a
			// primary key a foreign key references fails with error 3725, and
			// a foreign key the declaration keeps over a key that moves to
			// other columns stops the move unless it leaves first.
			ForeignKeyHoldsItsKey: true,
			// sys.objects holds every one of these kinds in one namespace per
			// schema. Measured on SQL Server 2022 and 2025: CREATE TABLE beside
			// a view of that name fails with error 2714, and CREATE OR ALTER
			// PROCEDURE beside one with error 2010. Measured on SQL Server
			// 2025: CREATE VIEW beside the primary key of that name, and CREATE
			// TRIGGER beside the procedure of that name, fail with error 2714.
			SharedObjectNamespace: descriptor.ObjectNamespace{
				Tables: true, Views: true, Routines: true, Sequences: true, Constraints: true, Triggers: true,
			},
		},

		// An enum column is NVARCHAR(255) with a CHECK over the bracketed
		// column. A serial type is the integer with IDENTITY(1,1), and TEXT and
		// VARCHAR are NVARCHAR(MAX). A foreign key name is unique in its schema
		// and compared without regard to case.
		Preparation: descriptor.Preparation{
			Enums:                   descriptor.EnumCheck,
			EnumCheckType:           "NVARCHAR(255)",
			EnumCheckQuotesColumn:   true,
			SerialAutoIncrement:     true,
			TypeSubstitutions:       map[string]string{"TEXT": "NVARCHAR(MAX)", "VARCHAR": "NVARCHAR(MAX)"},
			ForeignKeyNamespace:     descriptor.NamespaceSchema,
			ForeignKeyNamesFoldCase: true,
		},

		// Lexing: what internal/dialectlexer reads. [a] is a name, and #t and
		// ##t are temporary tables, so # opens no comment. A block comment
		// holds block comments: measured on SQL Server 2025, `SELECT 1 /* a
		// /* b */ c */ AS x` answers 1, where a comment ended at the first */
		// leaves `c */ AS x` to parse.
		Lexical: descriptor.Lexical{BracketIdentifiers: true, HashNames: true, NestedComments: true},

		// Database URLs and the Atlas contract: what internal/atlasurl reads.
		URLs: descriptor.URLs{DefaultPort: 1433, OpenLineageScheme: "mssql"},
		Atlas: descriptor.Atlas{DockerDrivers: []string{"sqlserver"},
			DockerImages: []string{"sqlserver"}, DockerImageExtension: true,
			DockerDatabaseExists: "SELECT CAST(CASE WHEN DB_ID(@p1) IS NULL THEN 0 ELSE 1 END AS bit)"},

		// Grammar: how the shared DDL parser reads the engine's DDL.
		// A table body declares an index with INDEX, and reserves KEY. DROP
		// INDEX t.idx is the backward-compatible spelling of DROP INDEX idx ON
		// t, and ALTER COLUMN states a whole definition. A trigger names its
		// table before its timing. A column is an identity column through the
		// IDENTITY property, which is how `db read` describes one.
		Grammar: descriptor.Grammar{
			ReferencesPrimaryKey: true,
			TrailingTableComma:   true,
			Columns: descriptor.ColumnGrammar{
				MaxLength:               true,
				IdentityProperty:        true,
				CurrentTimestampNiladic: true,
				// Measured on SQL Server 2025: each is a default written bare,
				// stored as user_name(), suser_sname() or current_date.
				NiladicFunctions: []string{"CURRENT_DATE", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER", "USER"},
				BareWordRefusal: "SQL Server 2025 answers Msg 128, The name is not permitted in this context, " +
					"to it",
				// `db read` describes a computed column as SQL Server stores
				// it: `AS (expr)` computed on read, or `AS (expr) PERSISTED`.
				PersistedComputedColumns: true,
				// Measured on SQL Server 2025: n int CHECK (n > 0) CHECK
				// (n < 100) is Msg 8148, named or not, and n int CHECK
				// (n > 0), CHECK (n < 100) creates both.
				SecondCheckRefusal: "SQL Server accepts one CHECK on a column and answers Msg 8148, More than one " +
					"column CHECK constraint specified, to the second; write it at table level",
				// SQL Server 2022 reads a shift in a default and stores
				// 1 + 1 << 2 as (left_shift((1)+(1),(2))). The operator is
				// new in SQL Server 2022, so SQL Server 2019 refuses it when
				// the plan applies.
				DefaultPredicates: descriptor.DefaultPredicates{
					Refusal: "SQL Server takes no comparison or predicate as a default, in parentheses or without: " +
						"SQL Server 2022 answers Msg 102, Incorrect syntax near '=', at a comparison, and SQL Server 2022 " +
						"and 2025 answer Msg 156, Incorrect syntax near the keyword, at a predicate word",
					Shift: true,
				},
				// SQL Server 2022 takes NEXT VALUE FOR seq as a default, with
				// or without parentheses, and stores it with the clause in
				// upper case and each name bracketed, as written otherwise:
				// next value for dbo.Seq is (NEXT VALUE FOR [dbo].[Seq]).
				NextValueClause: "NEXT VALUE FOR",
				// sys.default_constraints holds (N'x') for DEFAULT N'x', the
				// form an NVARCHAR default takes, measured on SQL Server 2025.
				NationalStringDefaults: true,
			},
			// Measured on SQL Server 2025: ADD CONSTRAINT u_b PRIMARY KEY (k)
			// on a table that holds u_a PRIMARY KEY (id) answers error 1779,
			// "Table 'u' already has a primary key defined on it".
			Constraints: descriptor.ConstraintGrammar{PrimaryKeyDroppedFirst: true},
			Keys:        descriptor.KeyGrammar{IndexKeywords: []string{"KEY", "INDEX"}},
			// Measured on SQL Server 2025 (17.0.5065.9): CREATE UNIQUE
			// CLUSTERED INDEX i ON dbo.v (a) indexes a view created WITH
			// SCHEMABINDING, and sys.indexes reports CLUSTERED for it.
			Indexes:    descriptor.IndexGrammar{DropNamesTable: true, Nonclustered: true, Clustered: true},
			AlterTable: descriptor.AlterTableGrammar{AlterColumnDefinition: true},
			// Measured on SQL Server 2025: after USE other, CREATE VIEW t
			// creates the view in the database other, which the schema of the
			// connection's database does not hold.
			// SQL Server 2025 takes CREATE VIEW v WITH VIEW_METADATA,
			// SCHEMABINDING AS ..., and sys.sql_modules keeps the words in
			// the order written. ENCRYPTION, the third word T-SQL has there,
			// hides the body every read compares: OBJECT_DEFINITION answers
			// NULL for such a view. It is refused.
			Statements: descriptor.StatementGrammar{
				UseSwitchesDatabase: true, DatabaseNames: true, SequenceNoCacheWords: true,
				QualifiedSequenceNames: true,
				ViewAttributes:         []string{"SCHEMABINDING", "VIEW_METADATA"},
			},
			Forms: sqlServerStatementForms(),
			Routines: descriptor.RoutineGrammar{
				Body:    descriptor.RoutineTransactSQL,
				Trigger: descriptor.TriggerTransactSQL,
			},
		},

		// Clean checks: what internal/migrateclean reads. The pinned
		// community binary does not open a SQL Server URL, so a dev database
		// is refused in the shape of its other refusals.
		CleanCheck: descriptor.CleanCheck{Dev: true, Tables: sqlServerCleanTables, ResetsEverySchema: true},
		// What a schema qualifier on a planned migration, as `migrate diff
		// --qualifier` writes one, would need on SQL Server.
		QualifierRefusal: "SQL Server has schemas and Ptah renders into one (dbo by default), but the qualifier " +
			"has never been measured against a server there; enabling it needs a live round trip showing that a " +
			"rewritten plan applies and reads back under the qualified name",

		// Migrations: the engine's reading decides a migration file's
		// directives when its dialect is unknown.
		Migration: sqlServerMigration(),

		// Reach: the constructs of SQL Server that reach outside the
		// database, which a scan refuses on every engine.
		Reach: descriptor.Reach{Everywhere: sqlServerEverywhere()},

		// Transactions: what migration/seeder and internal/schemaclean read.
		Savepoint: descriptor.Savepoint{Create: "SAVE TRANSACTION", Rollback: "ROLLBACK TRANSACTION"},
		// SQL Server has no LOCK TABLE. Measured on SQL Server 2025 with
		// READ_COMMITTED_SNAPSHOT off: TABLOCK with HOLDLOCK takes a shared
		// lock on the table, held to the end of the transaction, even where
		// the SELECT reads no row; an INSERT waits (1222 under LOCK_TIMEOUT),
		// a SELECT reads, and ALTER COLUMN in the same transaction runs over
		// it. A second run takes the same shared lock, so two runs that
		// convert a column of one table each wait for the other's lock, and
		// the server ends one as a deadlock victim (1205). No table hint keeps
		// a second holder out and lets readers in: UPDLOCK or TABLOCKX with
		// TABLOCK takes an exclusive lock that keeps readers out too, and
		// UPDLOCK alone locks rows and lets an INSERT in. So the lock first
		// takes an exclusive application lock the transaction owns, which only
		// another run asks for: a second run waits there, before its shared
		// lock, until the first commits. The resource names the database, not
		// the table, so a table name needs no quoting inside a string literal.
		ScanLock: descriptor.ScanLock{Table: "DECLARE @granted int; " +
			"EXEC @granted = sys.sp_getapplock @Resource = N'ptah value scan', @LockMode = N'Exclusive', @LockOwner = N'Transaction'; " +
			"IF @granted < 0 THROW 51000, N'the value scan lock was not granted', 1; " +
			"SELECT TOP (1) 1 FROM {table} WITH (TABLOCK, HOLDLOCK)"},
	}
}

func sqlServerQuery() descriptor.Query {
	return descriptor.Query{
		OffsetFetch:      true,
		FetchOrderBy:     "(SELECT NULL)",
		WithBeforeInsert: true,
		UpsertRefusal: "SQL Server has no ON CONFLICT: it expresses an upsert as MERGE, " +
			"a different statement with its own source, join condition and match clauses",
	}
}

// sqlServerRevisionTable is how SQL Server keeps the migrator's tables. T-SQL
// has no CREATE TABLE IF NOT EXISTS, so each statement asks OBJECT_ID first,
// and no CREATE SCHEMA IF NOT EXISTS, so the schema statement asks SCHEMA_ID
// and runs CREATE SCHEMA through EXEC, which must be the only statement of its
// batch. The tables are always schema-qualified, with dbo when nothing else
// names a schema. The Atlas version column is binary-collated, so two tokens
// that differ only in case stay two revisions. The SQL Server writer runs a
// real transaction that DDL joins; no live revision-completion test drives it
// yet.
func sqlServerRevisionTable() descriptor.RevisionTable {
	return descriptor.RevisionTable{
		Create: `IF OBJECT_ID({object}, N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        version BIGINT PRIMARY KEY,
        description NVARCHAR(MAX) NOT NULL,
        applied_at DATETIME2 NOT NULL,
        state NVARCHAR(32) NOT NULL DEFAULT 'applied',
        applied INT NOT NULL DEFAULT 1,
        total INT NOT NULL DEFAULT 1,
        error NVARCHAR(MAX) NULL,
        error_stmt NVARCHAR(MAX) NULL,
        execution_time_ms BIGINT NOT NULL DEFAULT 0,
        checksum NVARCHAR(64) NOT NULL DEFAULT ''
    )
END`,
		CreateAtlas: `IF OBJECT_ID({object}, N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        version NVARCHAR(255) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,
        description NVARCHAR(MAX) NOT NULL,
        type BIGINT NOT NULL DEFAULT 2,
        applied BIGINT NOT NULL DEFAULT 0,
        total BIGINT NOT NULL DEFAULT 0,
        executed_at DATETIME2 NOT NULL,
        execution_time BIGINT NOT NULL,
        error NVARCHAR(MAX) NULL,
        error_stmt NVARCHAR(MAX) NULL,
        hash NVARCHAR(255) NOT NULL,
        partial_hashes NVARCHAR(MAX) NULL,
        operator_version NVARCHAR(255) NOT NULL
    )
END`,
		CreateTags: `IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID({object}) AND type = 'U')
BEGIN
    CREATE TABLE {table} (
        tag NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
        version BIGINT NOT NULL,
        recorded_at DATETIME2 NOT NULL
    )
END`,
		CreateLog: `IF OBJECT_ID({object}, N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        run_id NVARCHAR(64) NOT NULL,
        seq BIGINT NOT NULL,
        operation NVARCHAR(32) NOT NULL,
        version BIGINT NOT NULL,
        state NVARCHAR(32) NOT NULL,
        actor NVARCHAR(256) NULL,
        actor_source NVARCHAR(32) NOT NULL,
        checksum NVARCHAR(64) NULL,
        logged_at DATETIME2 NOT NULL,
        error NVARCHAR(MAX) NULL,
        run_reference NVARCHAR(255) NULL,
        actor_origin NVARCHAR(64) NULL,
        repeatable NVARCHAR(255) NULL,
        PRIMARY KEY (run_id, seq)
    )
END`,
		CreateApplyLog: `IF OBJECT_ID({object}, N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        run_id NVARCHAR(64) NOT NULL,
        seq BIGINT NOT NULL,
        run_reference NVARCHAR(255) NULL,
        state NVARCHAR(32) NOT NULL,
        actor NVARCHAR(256) NULL,
        actor_source NVARCHAR(32) NOT NULL,
        actor_origin NVARCHAR(64) NULL,
        plan_name NVARCHAR(255) NULL,
        plan_digest NVARCHAR(80) NULL,
        statement_count INT NOT NULL,
        error_position INT NULL,
        logged_at DATETIME2 NOT NULL,
        error NVARCHAR(MAX) NULL,
        error_stmt NVARCHAR(MAX) NULL,
        PRIMARY KEY (run_id, seq)
    )
END`,
		// The record of repeatable migrations. identity is quoted because
		// IDENTITY is reserved in T-SQL, and binary-collated, as the version
		// column is, so a row matches the file whose identity it spells byte
		// for byte: under the default case-insensitive collation an orphaned
		// row named Widget would answer the UPDATE of a new file named widget.
		// body is VARBINARY(MAX): the bytes the digest covers, of any length.
		CreateRepeatables: `IF OBJECT_ID({object}, N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        [identity] NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
        checksum NVARCHAR(64) NOT NULL DEFAULT '',
        state NVARCHAR(32) NOT NULL,
        attempt_checksum NVARCHAR(64) NOT NULL,
        attempt_order INT NOT NULL,
        transactional INT NOT NULL,
        run_id NVARCHAR(64) NOT NULL,
        attempted_at DATETIME2 NOT NULL,
        applied_at DATETIME2 NULL,
        error NVARCHAR(MAX) NULL,
        body VARBINARY(MAX) NULL
    )
END`,
		CreateSchema:       "IF SCHEMA_ID({schema_object}) IS NULL EXEC(N'CREATE SCHEMA {schema_escaped}')",
		QualifiedByDefault: true,
		AddedColumns: map[string]string{
			"state":      "NVARCHAR(32) NOT NULL DEFAULT 'applied'",
			"error":      "NVARCHAR(MAX) NULL",
			"error_stmt": "NVARCHAR(MAX) NULL",
			"checksum":   "NVARCHAR(64) NOT NULL DEFAULT ''",
			// The operation log's.
			"run_reference": "NVARCHAR(255) NULL",
			"actor_origin":  "NVARCHAR(64) NULL",
			"repeatable":    "NVARCHAR(255) NULL",
		},
		// SET NOCOUNT ON, in a migration file or through the server option
		// user options, makes every write report zero rows.
		CountedWritePrefix: "SET NOCOUNT OFF; ",
		FirstRow:           descriptor.FirstRowTop,
		RowLock:            descriptor.RowLockTableHint,
		Update:             updateRevision,
		Respell:            respellRevision(),
		TagMatch:           "tag COLLATE Latin1_General_100_BIN2 = ?",
		UpsertTag: "MERGE {table} AS target USING (SELECT ? AS tag, ? AS version, ? AS recorded_at) AS source" +
			" ON target.tag COLLATE Latin1_General_100_BIN2 = source.tag" +
			" WHEN MATCHED THEN UPDATE SET version = source.version, recorded_at = source.recorded_at" +
			" WHEN NOT MATCHED THEN INSERT (tag, version, recorded_at)" +
			" VALUES (source.tag, source.version, source.recorded_at);",
		VersionCast:    "BIGINT",
		VersionLiteral: descriptor.VersionLiteralNational,
		DerivedTableAs: " AS",
		JSONAsText:     true,
	}
}

func sqlServerSchemas() descriptor.Schemas {
	return descriptor.Schemas{
		Selection: descriptor.SchemaSelectionMode,
		MoveTable: "ALTER SCHEMA {schema} TRANSFER {table}",
		// Measured on SQL Server 2025: REFERENCES u from a table of s1,
		// written on the column or as a table constraint, references
		// dbo.u, the user's default schema, beside a table s1.u, and for
		// a user whose default schema app holds no u it references dbo.u
		// too.
		BareReferenceInSessionSchema: true,
	}
}

func sqlServerMigration() descriptor.Migration {
	return descriptor.Migration{
		DirectivesWithoutDialect: true,
		RefusedInTransaction: []descriptor.TransactionRefusal{
			{Statement: "ALTER DATABASE", StartsWith: []string{"ALTER", "DATABASE"}},
		},
	}
}
