package builtindialects

import (
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/capabilityline"
)

// mariaDB is MariaDB, in the MySQL family. The pinned community binary
// accepts the maria spelling (#3744), and the +unix spellings are its socket
// transport (#3755). Its identifier rules are MySQL's, for the reason given
// there.
func mariaDB() descriptor.Dialect {
	return descriptor.Dialect{
		DiffClauses:       descriptor.DiffClauses{AddTableIfNotExists: true, AddColumnIfNotExists: true, AddIndexIfNotExists: true, DropTableIfExists: true},
		Name:              "mariadb",
		VulnerabilityScan: "supported",
		Aliases:           []string{"maria", "mariadb+unix", "maria+unix"},
		Family:            "mysql",
		Identifiers: descriptor.Identifiers{
			ConstraintNamesPerType: true,
			// Measured on MariaDB 11.8.10: CREATE TABLE and ALTER TABLE answer
			// Error 1826 to a CHECK that has the name of a UNIQUE or a foreign
			// key of the table, and take a UNIQUE beside a foreign key.
			CheckNamesShared: true,
			IndexNamespace:   "table",
			// Measured on MariaDB 12.3: a table, a view or a sequence under a
			// name another of them holds answers Error 1050, since a sequence
			// is a table there. An index name is unique per table.
			TableNamespace: descriptor.TableNamespace{Views: true, Sequences: true},
			IndexNames:     "ascii_folded_non_ascii_unknown",
			TableNames:     "exact",
			ColumnNames:    "ascii_folded_non_ascii_unknown",
			// Measured on MariaDB 12.3 under lower_case_table_names 0: CREATE
			// TRIGGER h on u after a trigger h on t answers Error 1359, "Trigger
			// 'app.h' already exists", and a trigger G beside a trigger g on one
			// table is created, as a table T beside a table t is. CREATE
			// TRIGGER IF NOT EXISTS h on u answers Note 1359 and creates
			// nothing.
			Triggers: descriptor.TriggerNames{Namespace: "schema"},
		},
		Placeholder: descriptor.PlaceholderQuestion,

		// MariaDB names itself in its version string even over the MySQL
		// protocol, behind a "5.5.5-" replication prefix that is not the
		// version. 10.2 brought generic DROP CONSTRAINT, enforced CHECK and
		// the IF EXISTS guards, and 10.4 an instant column placed before
		// existing ones. A banner with no number still reports the
		// newest measured line.
		Capabilities: descriptor.Capabilities{
			DefaultPreset: "MariaDB1011",
			BannerTokens:  []string{"mariadb"},
			Versions: descriptor.Versions{
				Scheme: "replication-prefix",
				Floor:  "MariaDBLegacy",
				Steps: []descriptor.VersionStep{
					{Min: "10.2", Preset: "MariaDB102"},
					{Min: "10.3", Preset: "MariaDB103"},
					{Min: "10.4", Preset: "MariaDB104"},
					{Min: "10.5.2", Preset: "MariaDB1052"},
					{Min: "10.6", Preset: "MariaDB1011"},
					{Min: "12.1", Preset: "MariaDB121"},
				},
				Attribution: "measured-lines",
				Measured:    capabilityline.MariaDBMeasured(),
				Newest:      capabilityline.MariaDB12,
				Unreadable:  descriptor.UnreadableVersion{ReportNewest: true},
			},
		},
		IdentifierLimit:      descriptor.IdentifierLimit{Max: 64, Unit: "characters"},
		GrantOptionPerObject: true,
		// A REVOKE on a table takes only a grant on the table, and one of a
		// privilege the role holds there through no grant fails with Error
		// 1147: measured on 10.11.19 and 11.8.9, also under a grant on the
		// database, on *.* or to PUBLIC.
		TableRevokeTakesOnlyTableGrants: true,
		// So does a REVOKE on a routine, with Error 1403: measured on 11.8.9
		// and 12.3.3, also under a grant on the database, on *.* or on a
		// database pattern.
		RoutineRevokeTakesOnlyRoutineGrants: true,
		// lower_case_table_names decides it per server; a connection reads
		// it into catalog.ServerInfo.NameFolding.
		NamesFoldBySetting: true,
		AllPrivileges:      mariaDBAllPrivileges(),

		// How a connection reaches the server.
		Driver: "mysql",

		Query:   mysqlFamilyQuery(),
		Scripts: descriptor.Scripts{ClientDelimiters: true},

		// The grammars the planner asks for non-blocking DDL in.
		OnlineAlter: descriptor.OnlineAlterAlgorithmLock,

		// Migrations: what the migrator reads.
		DDLTransactions: "implicit_commit",
		RevisionTable:   mysqlFamilyRevisionTable("SET STATEMENT sql_mode='STRICT_ALL_TABLES' FOR INSERT"),

		Schemas: descriptor.Schemas{
			Selection:                   descriptor.SchemaSelectionDatabase,
			StoredViewBodyNamesDatabase: true,
		},
		// mysql.user is server-wide, and a read lists every role in it.
		// Measured on 11.8: DROP OWNED BY is a syntax error (1064), and DROP
		// ROLE IF EXISTS is accepted for an absent role.
		Roles: descriptor.Roles{OutOfScope: descriptor.RoleScopeNone, DropIfExists: true},
		// String literals process C-style backslash escapes by default, so a
		// backslash in a value is doubled, and a boolean is the TINYINT(1) the
		// family creates it as. Neither engine's DATETIME literal accepts an
		// offset; the wall clock round-trips in the session's time zone.
		Literals: descriptor.Literals{
			NumericBool:      true,
			BackslashEscapes: true,
			BinaryPrefix:     "X'",
			BinarySuffix:     "'",
		},
		ManagedData: descriptor.ManagedData{DateTimeWallClock: true},
		Seeds: descriptor.Seeds{
			Transactional: true,
			TablesQuery:   "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'",
		},

		// How an identifier is written, and how a column's own key is named.
		Quoting:    descriptor.Quoting{Style: descriptor.QuoteBacktick},
		ColumnKeys: descriptor.ColumnKeyAfterColumn,

		// Cleanup: what a development database cleanup reads.
		Cleanup: descriptor.Cleanup{
			ForeignKeys:    true,
			Views:          true,
			StoredObjects:  true,
			RevisionTables: true,
			RevisionProbe:  mysqlRevisionProbe,
			ForeignKeyDrop: "DROP FOREIGN KEY",
			DropsDatabases: true,
			ViewsFirst:     true,
		},

		// Lint: what migration lint reads.
		Lint: descriptor.Lint{
			Analyzed:        true,
			DynamicSQL:      descriptor.DynamicSQLPrepareFrom,
			InjectionAdvice: "prepare a literal statement with ? placeholders and pass the values through EXECUTE ... USING; an identifier that must vary has no placeholder and needs a whitelist",
			NotNullConsequence: "a row holding NULL fails the rebuild under the strict SQL mode MariaDB defaults to (Data truncated for column), " +
				"and is silently rewritten to the type's implicit default (0, '', or the zero date) when strict mode is off; " +
				"a DEFAULT in the same clause applies to new rows only",
			OnlineMeasured:       true,
			TypeRestatements:     descriptor.TypeRestatementsMySQL,
			ExtendedImplicitFill: true,
			AtlasAnalyzer:        "MY",
			// Measured on MariaDB 11.8: ALTER ONLINE TABLE, ALTER IGNORE
			// TABLE, ALTER ONLINE IGNORE TABLE, and WAIT 10 or NOWAIT after
			// the table each run the DROP COLUMN that follows.
			AlterTableWords:   []string{"ONLINE", "IGNORE"},
			AlterTableOptions: []string{"WAIT ?", "NOWAIT"},
		},

		// How a schema file's names are read, and how unnamed indexes and CHECKs are named.
		Names: descriptor.Names{Lookup: "unicode_case_insensitive"},
		// A name an index takes after a column keeps the whole column before
		// `_2` and on, where MySQL cuts it.
		IndexNaming: descriptor.IndexNaming{MaxBytes: 64, DescendingCovers: true, UniqueIsIndex: true},
		CheckNaming: descriptor.CheckNamingColumnOrConstraint,
		// Measured on 12.3.3: two tables of a database each hold a CHECK named
		// ck, and one table refuses dd beside DD. It also refuses é beside É
		// and s beside ſ, and accepts i beside İ (U+0130). Ptah folds ASCII
		// letters only, so it never refuses a pair the server accepts and
		// leaves the server to refuse the rest.
		CheckNames: descriptor.CheckNames{
			Scope: descriptor.CheckNameScopeTable, Comparison: "ascii_case_insensitive",
			Refusal: "Error 1826 (HY000): Duplicate CHECK constraint name '{name}'",
		},
		Columns: descriptor.Columns{
			GeneratedNullabilityImplicit: true,
			NationalCharAsChar:           true, NationalCharCharset: "utf8mb3",
			Collations: true, InheritedCollationVaries: true,
			// Measured on MariaDB 11.8.9 and 12.3.3: utf8_bin is stored as
			// utf8mb3_bin, uca1400_ai_ci and DEFAULT on a utf8mb4 column as
			// utf8mb4_uca1400_ai_ci, and int COLLATE utf8mb4_bin keeps no
			// collation.
			CollationNames: descriptor.CollationNames{
				CharsetAliases:  map[string]string{"utf8": "utf8mb3"},
				CharsetDefaults: mariaDBCharsetDefaults(),
				WithoutCharset:  true, CharsetDefault: "DEFAULT",
				ListedWithoutCharset: []string{"uca1400_"},
				Types: []string{
					"char", "character", "nchar", "national", "varchar", "nvarchar",
					"tinytext", "text", "mediumtext", "longtext", "enum", "set",
				},
			},
			// Measured on MariaDB 12.3: DEFAULT (upper('abc')) and
			// DEFAULT (ucase('abc')) are both reported as ucase('abc').
			FunctionAliases: map[string]string{"ucase": "upper", "lcase": "lower"},
			// Measured on MariaDB 11.8: the server stores each word as this call.
			StoredDefaultFunctions: map[string]string{
				"current_user": "current_user()", "current_role": "current_role()", "localtime": "curtime()",
				"utc_date": "utc_date()", "utc_time": "utc_time()", "utc_timestamp": "utc_timestamp()",
			},
		},

		// Dev databases. MariaDB has no server UUID; its host name, port and data
		// directory tell one server from another.
		DevRealm: descriptor.DevRealm{
			Identity:        "query",
			Query:           "SELECT DATABASE()",
			ServerQuery:     "SELECT CONCAT_WS(':', @@hostname, @@port, @@datadir)",
			ScratchDatabase: true,
		},
		SchemaIsDatabase: true,

		// How the common model is lowered for the engine.
		GeneratedTimeouts:        descriptor.GeneratedTimeouts{Lock: "3s", Statement: "30s"},
		GeneratedColumnDefault:   "VIRTUAL",
		InlineEnum:               descriptor.InlineEnum{TrailingSpacesRemoved: true},
		IndexesBeforeForeignKeys: true,
		// Measured on MariaDB 11.8.9: a foreign key to a column no index covers
		// fails at CREATE TABLE with errno 150, and one to an indexed column no
		// unique key covers is created, as the indexed-reference policy says.
		ForeignKeyReferencesCheckedAtCreate: true,
		// Measured on MariaDB 11.8 under a strict sql_mode: MODIFY COLUMN rounds a
		// decimal and a decimal under an integer, and cuts a datetime, timestamp or
		// time to the new digits.
		Rounding: mysqlFamilyRounding(),
		// Comparison: what comparing a declaration with a catalog reads.
		Comparison: mariaDBComparison(),

		// As MySQL.
		Preparation: descriptor.Preparation{
			Enums:                   descriptor.EnumColumnType,
			SerialAutoIncrement:     true,
			ForeignKeyNamespace:     descriptor.NamespaceDatabase,
			ForeignKeyNamesFoldCase: true,
			JSONHeldAsText:          true,
		},

		// A table directive's engine and comment attributes, and a field's
		// comment, are the family's platform properties, and so is a table's
		// row format, which a converted declaration keeps for the index hints
		// that need it. A primary key carries a comment of its own. An
		// embedded relation's INTEGER key column is INT, the type a SERIAL key
		// is written as here.
		Conversion: descriptor.Conversion{
			PropertyShortcuts:    true,
			SerialForeignKeyType: "INT",
			RowFormatProperty:    true,
			ConstraintComments:   true,
			PortableTypes:        mariadbPortableTypes(),
			DefaultOnUpdate:      true,
		},

		// Lexing: what internal/dialectlexer and the body scanner of
		// internal/deporder read. Measured on 11.8.9, a # comment runs to the
		// end of the line, 1--1 is a subtraction, and with the default
		// sql_mode a backslash escapes in '...' and "..." but not in a
		// backtick-quoted name: `a\` names a table whose name ends in one.
		// The catalog writes a view's strings with backslash escapes, as in
		// 'it\'s'. The rest of the family's reading is in mysqlFamilyLexical.
		Lexical: mysqlFamilyLexical(descriptor.ExecutableCommentsMBang),

		// Database URLs and the Atlas contract: what internal/atlasurl and the
		// Atlas HCL reader read. The MariaDB schemes open the MySQL driver, so
		// a URL cannot tell a MariaDB server from a MySQL one, and the pinned
		// community binary accepts any pair of the three schemes for a target
		// and its dev database (stokaro/ptah#3756).
		URLs: descriptor.URLs{DefaultPort: 3306, ComparedAs: "mysql", Grammar: descriptor.URLGrammarGoSQLDriver},
		Atlas: descriptor.Atlas{
			CatalogForm:   descriptor.MariaDBCatalogForm,
			DockerImages:  []string{"maria", "mariadb"},
			DockerDrivers: []string{"maria", "mariadb"},
			ChangeWords:   descriptor.MySQLDriverChangeWords,
			CheckSpelling: descriptor.DevCheckSpelling,
			HCL:           mysqlFamilyAtlasHCL(false),
		},

		// Grammar: how the shared DDL parser reads the engine's DDL.
		// MariaDB 11.8 takes no [NOT] ENFORCED, accepts MATCH and records
		// NONE, takes one CHECK on a column, and takes a column CONSTRAINT
		// before REFERENCES alone and before nothing in a MODIFY
		// (stokaro/ptah#3745, #3759). It spells a hidden index IGNORED, and
		// takes IF [NOT] EXISTS on a column (stokaro/ptah#3877).
		//
		// Measured on 12.3: ADD PRIMARY KEY (b), DROP PRIMARY KEY leaves the
		// key over b, and with no key to drop the answer is ERROR 1091.
		Statements: descriptor.Statements{DropViewIfExistsSkipsOtherKinds: true, ForeignKeyBlocksDropColumn: true, PrimaryKeyDropRunsFirst: true},
		Grammar: descriptor.Grammar{
			AlterTableIfExists: true,
			Columns: descriptor.ColumnGrammar{
				DefaultOperatorRefusal: "MariaDB 12.3 takes an expression default only in parentheses and answers " +
					"ERROR 1064 (42000) to an operator outside them",
				DefaultPipesRefusal: "MariaDB 11.8 to 12.3 read || as OR under their default SQL mode and store " +
					"DEFAULT ('a' || 'b') as ('a' or 'b'), which inserts 0; under PIPES_AS_CONCAT it is a " +
					"concatenation",
				SecondCheckRefusal: "MariaDB accepts one CHECK on a column and answers ERROR 1064 (42000) to the " +
					"second; write it at table level",
				Constraint:              descriptor.ColumnConstraint{Define: descriptor.ConstraintKindReferences},
				ModifyRefusesReferences: true,
				// Measured on MariaDB 11.8: DEFAULT b reads the column b, and
				// DEFAULT current_user is stored as current_user().
				BareWordExpressions: true,
			},
			Constraints: descriptor.ConstraintGrammar{
				Match: descriptor.Match{
					Clause: true,
					Refusal: "MariaDB 11.8.9 accepts the clause and records NONE, so the key it builds is MATCH " +
						"SIMPLE; declare the key without the clause",
				},
				Deferral:       descriptor.Deferral{Refusal: mysqlFamilyDeferralRefusal},
				SymbolOptional: true,
			},
			Keys: descriptor.KeyGrammar{
				IndexKeywords: []string{"KEY", "INDEX", "FULLTEXT", "SPATIAL"},
				Options:       true,
				Visibility: descriptor.KeyVisibility{
					Refused: []string{"INVISIBLE"},
					Refusal: "it is MySQL's clause, and MariaDB 11.8.9 answers ERROR 1064; MariaDB spells it IGNORED",
				},
				BareUniqueName:      true,
				ForeignKeyIndexName: true,
				// Measured on 11.8.9, `FOREIGN KEY idx_c_p (p_id) REFERENCES
				// p(id)` with no CONSTRAINT symbol holds the key idx_c_p over
				// the index idx_c_p, in CREATE TABLE and in ALTER TABLE ... ADD.
				// MySQL 8.4.11 and 26.7.0 hold the key c_ibfk_1 over the index.
				ForeignKeyIndexNameNamesKey: true,
				RefusesNullsDistinct:        true,
			},
			AlterTable: descriptor.AlterTableGrammar{
				AddIndex:           true,
				RenameIndex:        true,
				Modify:             descriptor.ModifyDefinition,
				ChecksCapabilities: true,
				ColumnGuards:       true,
			},
			Statements: mariaDBStatementGrammar(),
			Forms:      mariaDBStatementForms(),
			Routines: descriptor.RoutineGrammar{
				Body:                 descriptor.RoutineCompoundStatement,
				TriggerStatementBody: true,
				// MariaDB 11.8 puts `CREATE TRIGGER q1.t ... ON u` in q1 and
				// binds u there, and answers ERROR 1435 (HY000): Trigger in
				// wrong schema to `ON q2.u`.
				TriggerNameSchema: true,
			},
		},

		// Clean checks: what internal/migrateclean reads. MariaDB's adoption
		// is refused because it reads the same information_schema through
		// the same code path as MySQL, which is inferred rather than
		// measured. The pinned community binary refuses a dev database that
		// holds a table, measured on MariaDB 11.8 on 2026-09-26.
		CleanCheck: descriptor.CleanCheck{Adoption: true, Dev: true},
		// A database carries a character set and a collation, as on MySQL.
		SchemaAttributesQuery: mysqlSchemaAttributes,

		// Foreign key naming: as MySQL, measured on 11.8.9. From 12.1 the
		// server writes the key's number alone, `1`, which
		// internal/mysqlname reads as the same key.
		ForeignKeyNaming: descriptor.ForeignKeyNamingTableNumbered,

		// Migrations: the engine's reading decides a migration file's
		// directives when its dialect is unknown.
		Migration: descriptor.Migration{DirectivesWithoutDialect: true, SameNamedForeignKeysApart: true},

		// Reach scans share MySQL's cross-engine list. The replay guard in
		// internal/devclean/mysqlreplay also checks INSTALL SONAME, CONNECT
		// and SPIDER on MariaDB.

		// Foreign key name rules: where MariaDB keeps other names than MySQL.
		// Measured over a utf8mb4 connection on 11.8.9, CREATE TABLE answers
		// ERROR 1059 to a derived name of 64 characters, and ALTER TABLE cuts
		// a longer one to 64 without a warning. Measured on 12.1.2, 12.2.2 and
		// 12.3.3, an unnamed key is `<n>` where 12.0.2 and earlier write
		// `<table>_ibfk_<n>`.
		ForeignKeyNameRules: descriptor.ForeignKeyNameRules{CreateTableMaxChars: 63, BareNumbers: true},

		// Transactions: what migration/seeder and internal/schemaclean read.
		Savepoint: descriptor.Savepoint{Create: "SAVEPOINT", Rollback: "ROLLBACK TO SAVEPOINT", Release: "RELEASE SAVEPOINT"},
		// Measured on MySQL 26.10 and MariaDB 12.3: LOCK TABLES ... WRITE
		// makes an INSERT and a SELECT of another session wait (1205 under
		// lock_wait_timeout), ALTER TABLE of the locked table runs and the lock
		// holds after it, and the session can reach no other table (1100) until
		// UNLOCK TABLES. DDL commits implicitly, so no transaction holds a lock.
		// LOCK TABLES releases every lock the session held before it, so one
		// statement locks every table: on both, with a statement for each of
		// two tables, a writer to the first inserts at once, and with one
		// statement for both it waits (1205).
		ScanLock: descriptor.ScanLock{Table: "{table} WRITE", Tables: "LOCK TABLES {tables}", Release: "UNLOCK TABLES"},
	}
}

// mariaDBComparison is what comparing a declaration with a MariaDB catalog
// reads; see [descriptor.Comparison].
func mariaDBComparison() descriptor.Comparison {
	return descriptor.Comparison{
		DeclaredRenames:                true,
		OmitsIndexPredicates:           true,
		TypeAttributes:                 descriptor.TypeAttributes{AutoIncrement: true, CharacterSet: true, Collation: true, Nullability: true, Serial: "BIGINT UNSIGNED"},
		ColumnCheckDropByModify:        true,
		TimePrecision:                  descriptor.TimePrecision{Compared: true},
		BareTypes:                      descriptor.BareTypes{Stated: true, DecimalPrecision: 10, FloatBits: 24, RealBits: 53, LobTiers: true},
		ConvertsTimeToNumber:           true,
		ConvertsNumberToTime:           true,
		ColumnPrimaryKeyIsTheTablesKey: true,
		ForeignKeysOutside:             true,
		ForeignKeyBackingIndex:         true,
		DefaultGeneratedKind:           "VIRTUAL",
		DoubleQuotedStrings:            true,
		RestrictIsNoAction:             true,
		PrimaryKeyName:                 "PRIMARY",
		PrimaryKeyParts:                true,
		ConstraintComments:             true,
		RoutineNamesFold:               true,
		RoutineTypeAliases:             descriptor.RoutineTypeAliasesMySQL,
		RoutineCommentCharacteristic:   true,
		TriggerOrder:                   true,
		ViewPredicatesAsIntegers:       true,
		ViewJoinsParenthesized:         true,
		ViewExpressionsRewritten:       true,
		// MariaDB 12.3 stores CAST(s AS CHAR) as cast(s as char charset
		// utf8mb4 binary) on a session in utf8mb4_bin or utf8mb4_nopad_bin;
		// MySQL 26.10 names the character set alone.
		ViewCastBinaryCollation: true,
		// MariaDB 12.3 stores ROW_NUMBER() OVER (ORDER BY k) beside a AS k
		// as over ( order by `t`.`a`), the column the name k is given to.
		WindowOrderReadsSelectAliases: true,
		ViewSQLSecurity:               true,
		AutoIncrementFlag:             true,
		// MariaDB 12.3 stores the default (7 % 4 * 2) as (7 MOD 4 * 2)
		// and a column a as `a`.
		OperatorPrecedence: descriptor.OperatorPrecedenceMySQL,
		// A whole server compares its databases too.
		ServerDatabases: true,
		// MariaDB 12.3 stores DEFAULT NEXTVAL(s) in app as
		// nextval(`app`.`s`).
		QualifiedSequenceReads: true,
	}
}

// mariaDBCharsetDefaults is the descriptor's
// [descriptor.CollationNames.CharsetDefaults]: information_schema.CHARACTER_SETS
// on MariaDB 11.8 and 12.3. MariaDB 10.11 defaults the Unicode character sets
// to their _general_ci collations.
func mariaDBCharsetDefaults() map[string]string {
	return map[string]string{
		"armscii8": "armscii8_general_ci", "ascii": "ascii_general_ci",
		"big5": "big5_chinese_ci", "binary": "binary", "cp1250": "cp1250_general_ci",
		"cp1251": "cp1251_general_ci", "cp1256": "cp1256_general_ci",
		"cp1257": "cp1257_general_ci", "cp850": "cp850_general_ci", "cp852": "cp852_general_ci",
		"cp866": "cp866_general_ci", "cp932": "cp932_japanese_ci", "dec8": "dec8_swedish_ci",
		"eucjpms": "eucjpms_japanese_ci", "euckr": "euckr_korean_ci",
		"gb2312": "gb2312_chinese_ci", "gbk": "gbk_chinese_ci", "geostd8": "geostd8_general_ci",
		"greek": "greek_general_ci", "hebrew": "hebrew_general_ci", "hp8": "hp8_english_ci",
		"keybcs2": "keybcs2_general_ci", "koi8r": "koi8r_general_ci",
		"koi8u": "koi8u_general_ci", "latin1": "latin1_swedish_ci",
		"latin2": "latin2_general_ci", "latin5": "latin5_turkish_ci",
		"latin7": "latin7_general_ci", "macce": "macce_general_ci",
		"macroman": "macroman_general_ci", "sjis": "sjis_japanese_ci",
		"swe7": "swe7_swedish_ci", "tis620": "tis620_thai_ci", "ucs2": "ucs2_uca1400_ai_ci",
		"ujis": "ujis_japanese_ci", "utf16": "utf16_uca1400_ai_ci",
		"utf16le": "utf16le_general_ci", "utf32": "utf32_uca1400_ai_ci",
		"utf8mb3": "utf8mb3_uca1400_ai_ci", "utf8mb4": "utf8mb4_uca1400_ai_ci",
	}
}

// mariaDBAllPrivileges is what GRANT ALL grants on a MariaDB table,
// database and routine: MySQL's lists and DELETE HISTORY, measured on MariaDB
// 10.11.19, 11.4.13, 11.8.9 and 12.3.3. A database grant gains SHOW CREATE
// ROUTINE on 11.4 and later, and 10.11 has none. A routine takes MySQL's list.
func mariaDBAllPrivileges() descriptor.AllPrivileges {
	mysql := mysqlAllPrivileges()
	database := descriptor.AllPrivilegeList{
		Privileges: append(mysql.Kinds["SCHEMA"].Privileges, "DELETE HISTORY", "SHOW CREATE ROUTINE"),
		Optional:   []string{"SHOW CREATE ROUTINE"},
	}
	return descriptor.AllPrivileges{Kinds: map[string]descriptor.AllPrivilegeList{
		"TABLE":    {Privileges: append(mysql.Kinds["TABLE"].Privileges, "DELETE HISTORY")},
		"SCHEMA":   database,
		"DATABASE": {Privileges: append([]string(nil), database.Privileges...), Optional: append([]string(nil), database.Optional...)},
		"FUNCTION": mysql.Kinds["FUNCTION"], "PROCEDURE": mysql.Kinds["PROCEDURE"],
	}}
}

func mariaDBStatementGrammar() descriptor.StatementGrammar {
	statements := mysqlStatementGrammar()
	statements.QualifiedSequenceNames = true
	statements.SequenceNoCache = true
	statements.SequenceJoinedNegatives = true
	return statements
}
