package builtindialects

import (
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/capabilityline"
)

// oracle is Oracle Database.
//
// Names compare case-insensitively because the renderer writes a plain name
// bare and Oracle folds it to upper case: a declared `view_count` is stored as
// VIEW_COUNT, and comparing exactly would report a difference on every run
// against a catalog Ptah itself wrote. Measured -- user_tables reports
// PTAH_FOLD for a bare CREATE and ptah_fold for a quoted one, and the two
// coexist as separate tables.
//
// UnquotedFold states that fold, and it is what keeps the second table apart.
// A catalog name such as ptah_fold is not what an unquoted name folds to, so
// it was created quoted: it compares exactly, the renderer writes it quoted,
// and a declared `ptah_fold`, which means PTAH_FOLD, does not reach it
// (stokaro/ptah#6243). BareChars holds the characters Oracle accepts in
// an unquoted name besides letters, digits and the underscore, so a$b is
// written bare and stored as A$B, and a catalog name a$b was created quoted.
// LetterFirst holds the other half of that rule: an unquoted name starts with
// a letter, so _a, $a, #a and 1a are written quoted.
//
// Index names are schema-scoped, not table-scoped: `DROP INDEX <name>` is the
// whole statement here, with no ON clause naming a table, so two tables in one
// schema cannot both carry an index called `idx_name` (stokaro/ptah#1875).
//
// Measured on 23.26: an INSERT bound with :1 is accepted, while ? and $1 both
// answer ORA-00911, invalid character.
func oracle() descriptor.Dialect {
	return descriptor.Dialect{
		DiffClauses: descriptor.DiffClauses{AddTableIfNotExists: true, AddIndexIfNotExists: true, DropTableIfExists: true, VersionedGuards: true},
		Name:        "oracle",
		Aliases:     []string{"oracledb"},
		Atlas: descriptor.Atlas{
			HCL: descriptor.AtlasHCL{IdentityDefaultsToAlways: true},
		},
		Identifiers: descriptor.Identifiers{
			IndexNamespace: "schema",
			// Measured on Oracle Free 23.26: a table, a view, a materialized
			// view or a sequence under a name another of them holds answers
			// ORA-00955. An index keeps a namespace of its own.
			TableNamespace: descriptor.TableNamespace{Views: true, MaterializedViews: true, Sequences: true},
			IndexNames:     "ascii_case_insensitive",
			TableNames:     "ascii_case_insensitive",
			ColumnNames:    "ascii_case_insensitive",
			UnquotedFold:   "upper",
			BareChars:      "$#",
			LetterFirst:    true,
			// Measured on Oracle Free 23.26: CREATE TRIGGER h on u after a
			// trigger h on t answers ORA-04081, a trigger "h" beside it and a
			// trigger t beside a table t are created.
			Triggers: descriptor.TriggerNames{Namespace: "schema"},
		},
		Placeholder: descriptor.PlaceholderColon,
		// Measured on 23.26 with the AL32UTF8 character set: a table named
		// with 128 bytes is created, and 129 ASCII characters or 65 two-byte
		// characters (130 bytes) answer ORA-00972, so the limit counts bytes
		// and the server refuses a longer name rather than cutting it.
		IdentifierLimit: descriptor.IdentifierLimit{Max: 128, Unit: "bytes"},
		// CREATE OR REPLACE keeps a same-kind routine's object privileges on
		// both supported lines, including a user's WITH GRANT OPTION. The
		// routine renderer writes this form for a changed declaration.
		ReplaceRoutineWithoutDrop: true,
		// A REVOKE on a table takes only a grant on the table, and one of a
		// privilege the role holds there through no grant fails with
		// ORA-01927: measured on 23.26.3, also under SELECT ANY TABLE.
		// RoutineRevokeTakesOnlyRoutineGrants stays false: the renderer
		// refuses a grant or a revoke on a routine, and a declared revoke
		// on one has to reach that refusal.
		TableRevokeTakesOnlyTableGrants: true,
		// Oracle has no statement that takes only the grant option: `REVOKE
		// GRANT OPTION FOR SELECT ON t FROM u` answers ORA-00990, and `REVOKE
		// SELECT ON t FROM u` also takes SELECT from a user u granted it to.
		// Measured on 23.26.3 and 21.3.
		GrantOptionRevokedWithPrivilege: true,
		AllPrivileges:                   oracleAllPrivileges(),
		// GRANT names a sequence as it names a table, with no object kind,
		// and ALL_TAB_PRIVS reports the grant on an object of type SEQUENCE,
		// measured on 23.26.3.
		Conversion: descriptor.Conversion{
			PrimaryKeyNames:      true,
			SequenceGrantsByName: true,
			PortableTypes:        oraclePortableTypes(),
			CurrentTimeWords:     []string{"CURRENT_TIMESTAMP", "SYSDATE", "SYSTIMESTAMP"},
		},
		// Roles stays the zero value: Oracle has no DROP OWNED BY, and DROP
		// ROLE takes no IF EXISTS, answering ORA-01919 for an absent role
		// (measured on 23.26.2.0.0).

		// An Oracle banner carries two numbers, and the first is not the
		// version: "Oracle AI Database 26ai Free Release 23.26.2.0.0". The
		// version is read after "Release". The native JSON type arrived with
		// the 21 line and the IF [NOT] EXISTS guards with the 23 line, and each
		// step is the whole major: no release between the measured lines was
		// measured. A server older than 19c falls to the floor.
		Capabilities: descriptor.Capabilities{
			DefaultPreset: "Oracle23",
			BannerTokens:  []string{"oracle"},
			Versions: descriptor.Versions{
				Scheme: "after-release",
				Floor:  "Oracle19",
				Steps: []descriptor.VersionStep{
					{Min: "21", Preset: "Oracle21"},
					{Min: "23", Preset: "Oracle23"},
				},
				Attribution: "measured-lines",
				Measured:    capabilityline.OracleMeasured(),
				Newest:      capabilityline.Oracle23,
			},
		},

		// How a connection reaches the server.
		Driver: "oracle",
		URLs:   descriptor.URLs{DefaultPort: 1521},

		// Measured on 23.26: LIMIT answers ORA-03049, while `OFFSET n ROWS
		// FETCH NEXT m ROWS ONLY` is accepted without an ORDER BY, so Oracle
		// gets no ORDER BY sentinel and runs on every line Ptah targets.
		Query: descriptor.Query{
			OffsetFetch:    true,
			ModuloFunction: true,
			// Oracle 19c and 21c do not accept a list of VALUES rows.
			InsertRowsFromDual: true,
		},
		// SQL*Plus and SQLcl run the statement before a line holding only /,
		// which ends a PL/SQL block there and is sent to no server.
		Scripts: descriptor.Scripts{ClientDelimiters: true, Bodies: descriptor.BodiesPLSQL, TerminatorLine: "/"},

		// Migrations: what the migrator reads.
		DDLTransactions: "no_transaction",
		RevisionTable:   oracleRevisionTable(),

		// A boolean is 1 or 0 because the type map creates BOOLEAN as
		// NUMBER(1): 21.3 has no BOOLEAN type, and internal/oracledata pins
		// this value against the map. A bare string is read through
		// NLS_TIMESTAMP_FORMAT and refused with ORA-01843, so a moment is a
		// typed TIMESTAMP literal with its offset; measured on 23.26, DATE,
		// TIMESTAMP and TIMESTAMP WITH TIME ZONE columns all accept it. Text
		// declared for a column that holds a moment is the owner's literal,
		// because which columns hold one is the type map's answer. GENERATED
		// ALWAYS refuses an explicit value with ORA-32795.
		Literals: descriptor.Literals{
			NumericBool:     true,
			BinaryPrefix:    "HEXTORAW('",
			BinarySuffix:    "')",
			TimestampPrefix: "TIMESTAMP ",
			TimestampOffset: true,
			ByOwner:         true,
		},
		ManagedData: descriptor.ManagedData{
			DateIncludesTime:      true,
			DecimalFloat:          true,
			IdentityRefusesInsert: descriptor.IdentityInsertGeneratedAlways,
		},
		// Oracle accepts CREATE TABLE IF NOT EXISTS on 23 and refuses it on 21
		// with ORA-00922, so the tracker is created from a PL/SQL block that
		// ignores ORA-00955, name already used; one statement for both lines
		// means a 23 server measures what a 21 server is sent. RELEASE
		// SAVEPOINT answers ORA-00900 (stokaro/ptah#3330).
		Seeds: descriptor.Seeds{
			Tracker: `BEGIN
    EXECUTE IMMEDIATE 'CREATE TABLE ` + descriptor.TrackerTableText + ` (
        seed_path VARCHAR(512) PRIMARY KEY,
        env VARCHAR(128) NOT NULL,
        checksum CHAR(64) NOT NULL,
        applied_at TIMESTAMP NOT NULL
    )';
EXCEPTION
    WHEN OTHERS THEN
        IF SQLCODE != -955 THEN
            RAISE;
        END IF;
END;`,
			Transactional: true,
			TablesQuery:   oracleSeedTables,
		},
		// How an identifier is written, and how a column's own key is named.
		Quoting: descriptor.Quoting{Style: descriptor.QuoteDouble, Bare: descriptor.BareEverywhere, Keywords: oracleKeywords()},

		// Cleanup: what a development database cleanup reads.
		// The writer lists what it drops, with each statement, in its drop
		// order, and the listing carries the revision tables the reader hides.
		Cleanup: descriptor.Cleanup{WriterListing: true},

		Lint: descriptor.Lint{
			Analyzed: true, ModifyAttributes: true,
			NotNullConsequence: "a row holding NULL prevents the change",
		},

		// How a schema file's names are read, and how unnamed indexes and CHECKs are named.
		Names: descriptor.Names{Lookup: "ascii_case_insensitive"},
		// Measured on Oracle Free 23.26: a CHECK named ck on one table and ck
		// or CK on another of the schema is refused, and "ck" and "Ck" are two
		// names beside CK. The model keeps the quotes of a name only its quoted
		// spelling reaches, and the identifier rules keep such a name apart.
		CheckNames: descriptor.CheckNames{
			Scope: descriptor.CheckNameScopeSchema, Comparison: "ascii_case_insensitive",
			Refusal: "ORA-02264: name already used by an existing constraint",
		},
		// Measured on Oracle Free 23.26: UNIQUE (a) beside a primary key or
		// another UNIQUE over (a) is refused, in CREATE TABLE and in ALTER
		// TABLE ADD, and UNIQUE (b, a) beside UNIQUE (a, b) is taken.
		SecondKeyRefusal: "ORA-02261: The unique or primary key already exists in the table.",
		// Measured on Oracle Free 23.26: CREATE VIEW v AS SELECT COUNT(*) FROM
		// t answers the first, and SELECT a, b a FROM t the second. CREATE
		// MATERIALIZED VIEW names the column of the first "COUNT(*)".
		ViewColumnNames: descriptor.ViewColumnNames{
			Unnamed:     "ORA-00998: must name this expression with a column alias",
			Repeated:    "ORA-00957: duplicate column name",
			Expressions: []string{"LEVEL", "NULL", "ROWID", "ROWNUM", "SYSDATE", "UID", "USER"},
			// ALL_VIEWS holds the query, and ALL_TAB_COLUMNS the names.
			ListedApart: true,
		},
		// Measured on Oracle Free 23.26: an identity column reads back NOT
		// NULL, declared so or not, and an auto-increment flag and a serial
		// type are each written as one. Compared as declared, the plan writes
		// MODIFY (id ... NULL), which Oracle answers with ORA-01451 on every
		// apply.
		Columns: descriptor.Columns{
			// Measured on Oracle Free 23.26: with an index over UPPER(b),
			// MODIFY (b VARCHAR2(40)) answers ORA-30556: Either functional or
			// bitmap join index is defined on the column to be modified.
			IndexExpressionHoldsType: true,
			AutoIncrementNotNull:     true, SerialNotNull: true,
			// A column COLLATE is written after the type and compared with the
			// collation the catalog reports. A column that declares none takes
			// its table's DEFAULT COLLATION, or USING_NLS_COMP, so only a
			// declared collation is compared (MAX_STRING_SIZE=EXTENDED).
			Collations: true, InheritedCollation: "USING_NLS_COMP", InheritedCollationVaries: true,
		},

		// How the common model is lowered for the engine.
		// No rounding condition: measured on Oracle 23.26, ALTER TABLE MODIFY refuses
		// a lower NUMBER scale (ORA-01440) and a lower TIMESTAMP or INTERVAL precision
		// (ORA-30082) while the column holds a row, whatever the value.
		// Comparison: what comparing a declaration with a catalog reads.
		// Oracle stores a generated column's expression in a form of its own
		// (stokaro/ptah#1915).
		Comparison: descriptor.Comparison{
			ForeignKeyRequiresConstraint: true, ForeignKeyTypeComparison: "oracle",

			// Measured on Oracle Free 23.26: an account granted REFERENCES on
			// another account's table creates a foreign key into it, and the
			// read reports the key with that account's name.
			ForeignKeysOutside: true,
			// Measured on Oracle Free 23.26: dropping a UNIQUE a foreign key
			// references answers ORA-02273, so the foreign key leaves first
			// and comes back once the key that replaces it is there.
			ForeignKeyHoldsItsKey: true,
			// Oracle has no word for RESTRICT (ORA-02000) and reports the rule
			// of a key without a clause as NO ACTION, which is what a declared
			// RESTRICT renders as.
			RestrictIsNoAction: true,
			// ALTER TABLE RENAME CONSTRAINT renames a key a foreign key
			// references too, measured on Oracle Free 23.26.
			PrimaryKeyRenames:            true,
			TimePrecision:                descriptor.TimePrecision{Compared: true, Default: 6},
			BareTypes:                    descriptor.BareTypes{Stated: true, FloatBits: 126, FloatKeepsPrecision: true, IntervalLeading: 2},
			RewritesGeneratedExpressions: true,
			// Measured on Oracle Free 23.26: MODIFY (id NUMBER(10)) leaves a
			// column's key as it was, so a column that gains, loses or passes on
			// the primary key needs the table's ADD and DROP of the key.
			ColumnPrimaryKeyIsTheTablesKey: true,
			// The reader drops the key Oracle named for a column and keeps its
			// fact on the column (withoutGeneratedKeys).
			GeneratedKeyIsColumnFlag: true,
			// Measured on Oracle Free 23.26.3: `id NUMBER PRIMARY KEY` and
			// `ALTER TABLE c ADD PRIMARY KEY (id)` each hold the key alone
			// and leave ID not nullable, where `id NUMBER NOT NULL PRIMARY
			// KEY` holds a server-named `"ID" IS NOT NULL` check beside it.
			KeyOwnsNotNull:        true,
			RoutineNamesFold:      true,
			ArgumentModeAfterName: true,
			MapsDeclaredTypes:     true,
			// ALL_SEQUENCES keeps no START WITH; the reader reports
			// LAST_NUMBER, which a used sequence has moved past it.
			SequenceStartIsNextValue: true,
			// Measured on Oracle 23.26.4 and 21.3: CREATE TABLE, CREATE VIEW,
			// CREATE MATERIALIZED VIEW, CREATE SEQUENCE, CREATE FUNCTION and
			// CREATE PROCEDURE each answer ORA-00955 beside an object of
			// another of these kinds of the same name. Constraints and
			// triggers keep namespaces of their own.
			SharedObjectNamespace: descriptor.ObjectNamespace{
				Tables: true, Views: true, MaterializedViews: true, Sequences: true, Routines: true, RoutinesDroppedFirst: true,
			},
			// Measured on Oracle Free 23.26: MODIFY (id GENERATED ALWAYS AS
			// IDENTITY) changes the generation of an identity column, and
			// the reverse too, and the counter goes on from where it was.
			// MODIFY (id DROP IDENTITY) leaves the column nullable unless it
			// is a primary key column. An existing column takes no identity:
			// ORA-30673, column to be modified is not an identity column.
			IdentityOptionsOracle: true,
			AutoIncrementIdentity: true,
		},

		// An enum column is VARCHAR2(255) with a CHECK. Oracle refuses a CHECK
		// whose spelling of the column disagrees with the column, so the CHECK
		// names it as every other Oracle statement does.
		Preparation: descriptor.Preparation{
			ForeignKeyNamespace:   descriptor.NamespaceSchema,
			Enums:                 descriptor.EnumCheck,
			EnumCheckType:         "VARCHAR2(255)",
			EnumCheckQuotesColumn: true,
		},

		// Lexing and reach: what the shared lexer and internal/sqlreach read.
		// A q'[...]' literal is one string, and a scan refuses one. Oracle
		// has no dollar quotes: PL/SQL's $IF and its inquiry directives, such
		// as $$PLSQL_UNIT, are words.
		Lexical: descriptor.Lexical{AlternativeQuoting: true, DollarNames: true},
		// Measured on Oracle Free 23: ALTER TABLE "PTAH"."copie" RENAME TO
		// "COPIE" keeps the table's rows, and RENAME COLUMN "prénom" TO
		// "PRÉNOM" keeps the column's values; an unquoted copie and prénom
		// reach both afterward. A reference without a schema, measured on 23.26
		// as PTAH: CREATE TABLE app.orders with REFERENCES users, and ALTER
		// TABLE app.orders2 with the same, reference PTAH.USERS beside an
		// APP.USERS, and CREATE TABLE app.node with REFERENCES node answers
		// ORA-00942. With CURRENT_SCHEMA set to APP the reference is APP.USERS.
		Schemas: descriptor.Schemas{
			BareReferenceInSessionSchema: true,
			RenameTable:                  "ALTER TABLE {table} RENAME TO {name}",
			RenameColumn:                 "ALTER TABLE {table} RENAME COLUMN {column} TO {name}",
		},
		Reach: oracleReach(),

		// Grammar: how the shared DDL parser reads the engine's DDL.
		// Oracle reserves INDEX in a table body (ORA-03050), has domains, and
		// has a MODIFY that changes only the attributes it states. Oracle Free
		// 23.26 takes each niladic function below as a default, written bare;
		// it answers ORA-00904 to SESSIONTIMESTAMP, ROWID and ORA_ROWSCN, and
		// ORA-00976 to ROWNUM and LEVEL. With an empty argument list it
		// answers ORA-03077 to SYSDATE, CURRENT_DATE, USER, UID,
		// ORA_INVOKING_USER and ORA_INVOKING_USERID, ORA-30088 to
		// SYSTIMESTAMP, LOCALTIMESTAMP and CURRENT_TIMESTAMP, and ORA-04044
		// to DBTIMEZONE, and calls SESSIONTIMEZONE(). Inside a parenthesized
		// default, (SYSDATE()) and (USER()) answer ORA-00920 and
		// (CURRENT_DATE()) ORA-00907.
		Grammar: descriptor.Grammar{
			ReferencesPrimaryKey: true,
			Columns: descriptor.ColumnGrammar{
				TimestampLocalTimeZone: true,
				CurrentTimeKeywords:    true,
				NiladicFunctions: []string{
					"SYSDATE", "SYSTIMESTAMP", "USER", "UID", "SESSIONTIMEZONE", "DBTIMEZONE",
					"ORA_INVOKING_USER", "ORA_INVOKING_USERID",
				},
				// Oracle Free 23.26 answers ORA-00904 to CURRENT_USER,
				// SESSION_USER, CURRENT_SCHEMA and any other word it does not
				// call, and ORA-00984 to the name of a column.
				BareWordRefusal: "Oracle Free 23.26 reads it as a column name and answers ORA-00904 or ORA-00984",
				EmptyCallFunctions: []string{
					"SYSDATE", "CURRENT_DATE", "USER", "UID", "ORA_INVOKING_USER", "ORA_INVOKING_USERID",
					"SYSTIMESTAMP", "LOCALTIMESTAMP", "CURRENT_TIMESTAMP", "DBTIMEZONE",
				},
				EmptyCallRefusal: "Oracle Free 23.26 calls it without parentheses and answers ORA-03077, " +
					"ORA-30088 or ORA-04044 to an empty argument list, and ORA-00920 or ORA-00907 to one " +
					"inside a parenthesized default",
				// Oracle Free 23.26 takes seq.NEXTVAL and seq.CURRVAL as a
				// default, and stores an unqualified one qualified and quoted,
				// "APP"."SEQ"."NEXTVAL"; a qualified one is stored as written.
				SequencePseudocolumns: []string{"NEXTVAL", "CURRVAL"},
				// Oracle Free 23.26 reads every other form without
				// parentheses: DEFAULT 1 = 1 OR 1 = 2, NOT 1 = 2, 1 IS NOT
				// NULL, 1 NOT BETWEEN 0 AND 3, 1 NOT IN (1, 2) and 'a' NOT
				// LIKE 'b' each create a BOOLEAN column.
				DefaultPredicates: descriptor.DefaultPredicates{
					Refusal: "Oracle Free 23.26 reads no IS [NOT] DISTINCT FROM and answers ORA-00908, " +
						"Unexpected token DISTINCT after IS or IS NOT, in a default and in a query; it has no == and no " +
						"shift, and answers ORA-00936, missing expression, to == and >>, and ORA-03099, unexpected item << " +
						"in a column definition, to <<",
					Comparison: true,
					Is:         true,
					Logical:    true,
					Between:    true,
					In:         true,
					Like:       true,
				},
			},
			// Oracle Free 23.26 creates `CHECK (n > 0) DEFERRABLE INITIALLY
			// DEFERRED` deferrable and reports it so in USER_CONSTRAINTS.
			// ENABLE VALIDATE CONSTRAINT over a row the CHECK refuses
			// answers ORA-02293 and leaves the constraint DISABLED. Each
			// statement commits apart, so a CHECK dropped before a refused
			// ADD is gone; ADD under another name, DROP and RENAME
			// CONSTRAINT keep one CHECK in place at every step.
			Constraints: descriptor.ConstraintGrammar{
				Deferral:        descriptor.Deferral{Checks: true},
				EnableValidate:  true,
				CheckAddedFirst: true,
				// Measured on Oracle Free 23.26: ADD PRIMARY KEY on a table
				// that holds a key answers ORA-02260, whatever either key is
				// named.
				PrimaryKeyDroppedFirst: true,
				// ORA-02275 refuses a second foreign key over the same
				// columns and reference, so a replacement drops first.
				OneForeignKeyPerReference: true,
			},
			Keys: descriptor.KeyGrammar{IndexKeywords: []string{"INDEX"}},
			// Oracle Free 23.26 takes UPPER(b) DESC and a + b DESC as keys,
			// reads (a) as the column a, and answers ORA-00907 to a word after
			// a column and to NULLS LAST after DESC.
			Indexes: descriptor.IndexGrammar{BareExpressions: true},
			// ADD takes a parenthesized list of columns and constraints,
			// mixed and in any order. Measured on Oracle Free 23.26.4:
			// ADD (c NUMBER), ADD (d NUMBER, e VARCHAR2(10) NOT NULL) and
			// ADD (f NUMBER, CONSTRAINT ck CHECK (f > 0)) run; ADD (m NUMBER,)
			// and ADD () answer ORA-00931, ADD COLUMN (o NUMBER) ORA-03050,
			// and ADD k NUMBER, l NUMBER ORA-01735. ADD clauses follow one
			// another with no comma: ADD (i NUMBER) ADD (j NUMBER) runs, and
			// ADD (k NUMBER), ADD (l NUMBER) answers ORA-01735.
			AlterTable: descriptor.AlterTableGrammar{Modify: descriptor.ModifyOther, AddList: true, AddSequence: true},
			// Oracle Free 23.26 takes CREATE VIEW IF NOT EXISTS, and skips it
			// over a table or a sequence. Oracle 21 has no such guard; that
			// line is best effort.
			Statements: descriptor.StatementGrammar{
				UserTypes: true, SequenceNoCache: true, SequenceJoinedNegatives: true, SequenceNoOrder: true, ViewIfNotExists: true, TriggerIfNotExists: true,
				// Measured on Oracle 23.26.4: user_tables lists a global
				// temporary table with TEMPORARY 'Y' and DURATION SYS$SESSION
				// or SYS$TRANSACTION.
				PersistentGlobalTemporaryTables: true,
				SelectIntoVariables:             true,
			},
			// A routine is PL/SQL: the body follows IS or AS, and the
			// semicolon after its END ends the statement.
			Routines: descriptor.RoutineGrammar{Body: descriptor.RoutinePLSQL},
			Forms: descriptor.StatementForms{
				Carriers: []string{descriptor.CarrierPLSQLBlock},
				// The object privileges of more than one word on a table, a
				// view and a sequence, as TABLE_PRIVILEGE_MAP lists them on
				// Oracle 23.26.3. Every line takes KEEP SEQUENCE, and the map
				// names it only from 23, which
				// capability.CatalogKeepSequenceGrants records.
				MultiWordPrivileges: []string{"KEEP SEQUENCE", "MERGE VIEW", "ON COMMIT REFRESH", "QUERY REWRITE"},
			},
		},

		// A service alias can reach the same PDB. Identify the container and
		// connected account on the server. Refuse an altered current schema.
		DevRealm:   descriptor.DevRealm{Identity: "query", AccountSchema: true, Query: OracleAccountIdentity},
		CleanCheck: descriptor.CleanCheck{Dev: true, ResetListing: true},

		// Migrations: the engine's reading takes no part in deciding the
		// directives of a migration file whose dialect is unknown. The shared
		// lexer does not read Oracle's q'...' strings, so it cannot read a
		// file as Oracle does, and every other rule it reads for Oracle is a
		// standard one SQLite's reading applies already.

		// Transactions: what migration/seeder and internal/schemaclean read.
		Savepoint: descriptor.Savepoint{Create: "SAVEPOINT", Rollback: "ROLLBACK TO SAVEPOINT"},
	}
}

// oracleRevisionTable is how Oracle keeps the migrator's tables.
//
// Oracle has neither BIGINT nor TEXT and takes DEFAULT only before NOT NULL.
// Measured on Oracle Free 23.26.3.0.0, one column at a time:
//
//	version BIGINT                                ORA-00902: invalid datatype
//	description TEXT                              ORA-00902: invalid datatype
//	state VARCHAR(32) NOT NULL DEFAULT 'applied'  ORA-03076: unexpected item DEFAULT
//
// Every text column Ptah can write as an empty string is nullable, because
// Oracle stores ” as NULL: a NOT NULL description would refuse a migration
// that has none, and the migrator reads the NULL back as ”. The revision text
// is a CLOB, which refuses COALESCE with ” (ORA-00932). partial_hashes is a
// CLOB as well, so its JSON document is bound as text: a CLOB takes bytes and
// stores their hexadecimal digits, which no reader decodes.
//
// Oracle 21 has no IF NOT EXISTS, so each CREATE TABLE runs inside a PL/SQL
// block that ignores ORA-00955, "name is already used by an existing object";
// running it twice is accepted and changes nothing, measured on Oracle Free
// 23.26.3.0.0. The statement travels as a string literal, so its quotes are
// doubled. A schema is a user, and a migrator does not create accounts.
//
// Oracle commits the transaction in progress before every schema statement --
// measured on 23.26.2.0.0 and 21.3.0.0.0, a CREATE TABLE inside an explicit
// transaction survives the ROLLBACK (stokaro/ptah#1875) -- so its writer opens
// no transaction at all and every statement commits on its own;
// TestOracleMigratorKeepsEveryStatementItRanLive measures it. Its driver
// refuses a serializable isolation level by name and takes SET TRANSACTION
// instead. It has no LIMIT (`LIMIT 1` answers ORA-03049), no AS before a
// derived table's alias (ORA-03048), and Oracle 21 takes no SELECT without
// FROM.
func oracleRevisionTable() descriptor.RevisionTable {
	return descriptor.RevisionTable{
		Create: `DECLARE
    already_exists EXCEPTION;
    PRAGMA EXCEPTION_INIT(already_exists, -955);
BEGIN
    EXECUTE IMMEDIATE 'CREATE TABLE {table_escaped} (
    version NUMBER(19) PRIMARY KEY,
    description CLOB NULL,
    applied_at TIMESTAMP NOT NULL,
    state VARCHAR2(32) DEFAULT ''applied'' NOT NULL,
    applied NUMBER(10) DEFAULT 1 NOT NULL,
    total NUMBER(10) DEFAULT 1 NOT NULL,
    error CLOB NULL,
    error_stmt CLOB NULL,
    execution_time_ms NUMBER(19) DEFAULT 0 NOT NULL,
    checksum VARCHAR2(64) NULL
)';
EXCEPTION
    WHEN already_exists THEN NULL;
END;`,
		CreateAtlas: `DECLARE
    already_exists EXCEPTION;
    PRAGMA EXCEPTION_INIT(already_exists, -955);
BEGIN
    EXECUTE IMMEDIATE 'CREATE TABLE {table_escaped} (
    version VARCHAR2(255) PRIMARY KEY,
    description CLOB NULL,
    type NUMBER(19) DEFAULT 2 NOT NULL,
    applied NUMBER(19) DEFAULT 0 NOT NULL,
    total NUMBER(19) DEFAULT 0 NOT NULL,
    executed_at TIMESTAMP NOT NULL,
    execution_time NUMBER(19) NOT NULL,
    error CLOB NULL,
    error_stmt CLOB NULL,
    hash VARCHAR2(255) NULL,
    partial_hashes CLOB NULL,
    operator_version VARCHAR2(255) NULL
)';
EXCEPTION
    WHEN already_exists THEN NULL;
END;`,
		CreateTags: `DECLARE
    already_exists EXCEPTION;
    PRAGMA EXCEPTION_INIT(already_exists, -955);
BEGIN
    EXECUTE IMMEDIATE 'CREATE TABLE {table_escaped} (
    tag VARCHAR2(255) NOT NULL PRIMARY KEY,
    version NUMBER(19) NOT NULL,
    recorded_at TIMESTAMP NOT NULL
)';
EXCEPTION
    WHEN already_exists THEN NULL;
END;`,
		CreateLog: `DECLARE
    already_exists EXCEPTION;
    PRAGMA EXCEPTION_INIT(already_exists, -955);
BEGIN
    EXECUTE IMMEDIATE 'CREATE TABLE {table_escaped} (
    run_id VARCHAR2(64) NOT NULL,
    seq NUMBER(19) NOT NULL,
    operation VARCHAR2(32) NOT NULL,
    version NUMBER(19) NOT NULL,
    state VARCHAR2(32) NOT NULL,
    actor VARCHAR2(256) NULL,
    actor_source VARCHAR2(32) NOT NULL,
    checksum VARCHAR2(64) NULL,
    logged_at TIMESTAMP NOT NULL,
    error CLOB NULL,
    run_reference VARCHAR2(255) NULL,
    actor_origin VARCHAR2(64) NULL,
    repeatable VARCHAR2(255) NULL,
    PRIMARY KEY (run_id, seq)
)';
EXCEPTION
    WHEN already_exists THEN NULL;
END;`,
		CreateApplyLog: `DECLARE
    already_exists EXCEPTION;
    PRAGMA EXCEPTION_INIT(already_exists, -955);
BEGIN
    EXECUTE IMMEDIATE 'CREATE TABLE {table_escaped} (
    run_id VARCHAR2(64) NOT NULL,
    seq NUMBER(19) NOT NULL,
    run_reference VARCHAR2(255) NULL,
    state VARCHAR2(32) NOT NULL,
    actor VARCHAR2(256) NULL,
    actor_source VARCHAR2(32) NOT NULL,
    actor_origin VARCHAR2(64) NULL,
    plan_name VARCHAR2(255) NULL,
    plan_digest VARCHAR2(80) NULL,
    statement_count NUMBER(10) NOT NULL,
    error_position NUMBER(10) NULL,
    logged_at TIMESTAMP NOT NULL,
    error CLOB NULL,
    error_stmt CLOB NULL,
    PRIMARY KEY (run_id, seq)
)';
EXCEPTION
    WHEN already_exists THEN NULL;
END;`,
		// The record of repeatable migrations. checksum is nullable because
		// Oracle stores the empty digest of a record nothing applied yet as
		// NULL. body is a BLOB, which a bound empty value leaves NULL, so an
		// empty file is stored as EMPTY_BLOB().
		CreateRepeatables: `DECLARE
    already_exists EXCEPTION;
    PRAGMA EXCEPTION_INIT(already_exists, -955);
BEGIN
    EXECUTE IMMEDIATE 'CREATE TABLE {table_escaped} (
    identity VARCHAR2(255 CHAR) NOT NULL PRIMARY KEY,
    checksum VARCHAR2(64) NULL,
    state VARCHAR2(32) NOT NULL,
    attempt_checksum VARCHAR2(64) NOT NULL,
    attempt_order NUMBER(10) NOT NULL,
    transactional NUMBER(10) NOT NULL,
    run_id VARCHAR2(64) NOT NULL,
    attempted_at TIMESTAMP NOT NULL,
    applied_at TIMESTAMP NULL,
    error CLOB NULL,
    body BLOB NULL
)';
EXCEPTION
    WHEN already_exists THEN NULL;
END;`,
		EmptyBinary: "EMPTY_BLOB()",
		AddedColumns: map[string]string{
			"run_reference": "VARCHAR2(255) NULL",
			"actor_origin":  "VARCHAR2(64) NULL",
			"repeatable":    "VARCHAR2(255) NULL",
		},
		FirstRow:          descriptor.FirstRowFetch,
		EmptyStringIsNull: true,
		JSONAsText:        true,
		Update:            updateRevision,
		Respell:           respellRevision(),
		UpsertTag: `MERGE INTO {table} target
USING (SELECT ? tag, ? version, ? recorded_at FROM dual) source
ON (target.tag = source.tag)
WHEN MATCHED THEN UPDATE SET target.version = source.version, target.recorded_at = source.recorded_at
WHEN NOT MATCHED THEN INSERT (tag, version, recorded_at)
VALUES (source.tag, source.version, source.recorded_at)`,
		// Oracle has no BIGINT: `CAST('12' AS BIGINT)` answers ORA-00902.
		VersionCast:       "NUMBER(19)",
		VersionLiteral:    descriptor.VersionLiteralStandard,
		LiteralRowSource:  " FROM dual",
		SerializableInSQL: true,
	}
}

// oracleKeywords are the words Oracle refuses as a bare identifier.
//
// The list is the server's own, and the predicate matters: `reserved = 'Y'`
// alone is NOT the set Oracle refuses as an identifier. v$reserved_words has
// 3082 rows and four flags, and the words below are spread across two of them --
// SIZE and RESOURCE answer reserved='Y', while COMMENT, LEVEL, SESSION and USER
// answer reserved='N' with res_semi='Y'. Measured on 23.26, the server refuses
// every one of them the same way:
//
//	CREATE TABLE t (comment CLOB)  ->  ORA-03050: invalid identifier: "COMMENT" is a reserved word
//	CREATE TABLE t (user CLOB)     ->  ORA-03050: invalid identifier: "USER" is a reserved word
//	CREATE TABLE t (description CLOB)  ->  created  (control)
//
// So the list is every word-shaped keyword any of the four flags marks:
//
//	SELECT keyword FROM v$reserved_words
//	 WHERE reserved = 'Y' OR res_type = 'Y' OR res_attr = 'Y' OR res_semi = 'Y'
//
// which answers 111 word-shaped rows on 23.26 and the identical 111 on 21.3, so
// one list serves both measured lines. Narrowing it to `reserved='Y'` alone
// answers 81 and drops `user`, `comment`, `level` and `session`, which are
// ordinary column names (stokaro/ptah#1875).
//
// It matters more here than it does for SQLite, because the Oracle renderer
// writes a plain name WITHOUT quotes -- see escapeIdentifier there for why -- so
// a column named "size" or "comment" would otherwise reach the server as
// syntax.
func oracleKeywords() []string {
	return []string{
		"access", "add", "all", "alter", "and", "any", "as", "asc", "audit", "between", "by", "char",
		"check", "cluster", "column", "column_value", "comment", "compress", "connect", "create",
		"current", "date", "decimal", "default", "delete", "desc", "distinct", "drop", "else",
		"except", "exclusive", "exists", "file", "float", "for", "from", "grant", "group", "having",
		"identified", "immediate", "in", "increment", "index", "initial", "insert", "integer",
		"intersect", "into", "is", "level", "like", "lock", "long", "maxextents", "minus",
		"mlslabel", "mode", "modify", "nested_table_id", "noaudit", "nocompress", "not", "nowait",
		"null", "number", "of", "offline", "on", "online", "option", "or", "order", "pctfree",
		"prior", "public", "raw", "rename", "resource", "revoke", "row", "rowid", "rownum", "rows",
		"select", "session", "set", "share", "size", "smallint", "start", "successful", "synonym",
		"sysdate", "table", "then", "to", "trigger", "uid", "union", "unique", "update", "user",
		"validate", "values", "varchar", "varchar2", "view", "whenever", "where", "with",
	}
}

// oracleAllPrivileges is what GRANT ALL grants to a role, one row each in
// ALL_TAB_PRIVS, measured on 21.3 and 23.26.3. The reader reads a view as a
// TABLE, and ALL grants ALTER on a table and MERGE VIEW on a view, so neither
// is required. Granted to a user, ALL also grants INDEX and REFERENCES, and
// ASSERTION REFERENCES on 23, which a role does not receive.
//
// A grant on a function or a procedure is the same statement, and the reader
// reads it under TABLE as well. ALL grants DEBUG and EXECUTE on either,
// measured on 21.3 and 23.26.3.
func oracleAllPrivileges() descriptor.AllPrivileges {
	return descriptor.AllPrivileges{
		Kinds: map[string]descriptor.AllPrivilegeList{
			"TABLE": {
				Privileges: []string{
					"ALTER", "DEBUG", "DELETE", "FLASHBACK", "INSERT", "MERGE VIEW",
					"ON COMMIT REFRESH", "QUERY REWRITE", "READ", "SELECT", "UPDATE",
				},
				Optional: []string{"ALTER", "MERGE VIEW"},
			},
			"SEQUENCE":  {Privileges: []string{"ALTER", "SELECT"}},
			"PROCEDURE": {Privileges: []string{"DEBUG", "EXECUTE"}},
			"FUNCTION":  {Privileges: []string{"DEBUG", "EXECUTE"}},
		},
		RoutinesByName: true,
	}
}

// OracleAccountIdentity names the account whose USER_OBJECTS a reset reads.
// A session that writes elsewhere cannot use that reset.
const OracleAccountIdentity = `SELECT CASE WHEN SYS_CONTEXT('USERENV','CURRENT_SCHEMA') = USER
 AND SYS_CONTEXT('USERENV','SESSION_USER') = USER THEN
 SYS_CONTEXT('USERENV','DB_UNIQUE_NAME') || ':' || SYS_CONTEXT('USERENV','CON_ID') || ':' || USER
 END FROM dual`
