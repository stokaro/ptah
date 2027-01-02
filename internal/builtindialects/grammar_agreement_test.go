package builtindialects_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/builtindialects"
)

// oldParserSwitches is what the dialect switches of the shared DDL parser,
// internal/parser, answered for each engine before the descriptors carried
// the grammar, written out here as they stood:
//
//   - takesOneEnforcement, takesEnforced and takesNotValid: PostgreSQL took one
//     [NOT] ENFORCED after a CHECK or a foreign key, MySQL any number after a
//     CHECK, and PostgreSQL, CockroachDB and YugabyteDB took NOT VALID.
//   - takesMatch and refuseMatchType: the PostgreSQL family, MySQL, MariaDB
//     and SQLite took MATCH; MySQL built PARTIAL, MariaDB and
//     SQLite refused FULL and PARTIAL with their own sentences, and the rest
//     refused PARTIAL.
//   - parseDeferral, parseInitially, applyToKey and refuseOnCheck: MySQL and
//     MariaDB refused every deferral clause with one sentence and CockroachDB
//     with another; SQLite refused one after a key or a CHECK, and an
//     INITIALLY with no DEFERRABLE before it.
//   - admitSymbolLessTableConstraint, handleColumnCheck, refuseColumnReferences
//     and mysqlColumnConstraintKinds: the MySQL family took CONSTRAINT without
//     a name; MariaDB refused a second column CHECK, MySQL a column-level
//     REFERENCES; a column CONSTRAINT preceded CHECK alone on MySQL, in a
//     MODIFY too, and REFERENCES alone on MariaDB, nothing in a MODIFY, and
//     neither took REFERENCES in a MODIFY.
//   - handleDefaultKeyword and refuseTableElementTypo: the PostgreSQL family
//     kept the current-time keywords bare, and ClickHouse's type arguments were
//     exempt from the typo refusal.
//   - tableBodyReadsKeywordAsIndex: the MySQL family read all four index words
//     as an index; SQLite and Oracle INDEX; SQL Server INDEX and KEY;
//     CockroachDB INDEX before a column list; PostgreSQL, YugabyteDB and
//     ClickHouse none.
//   - readsKeyOptions, readKeyVisibility, the bare UNIQUE name, the FOREIGN KEY
//     index name and parseNullsDistinctClause read the MySQL family; MySQL
//     refused IGNORED and NOT IGNORED, MariaDB INVISIBLE; parseFunctionalKeyPart
//     read MySQL alone; foreignKeyBackingIndex, through
//     mysqlname.ClauseIndexNamesKey, read the FOREIGN KEY index name as the
//     key's own on MariaDB alone.
//   - routineParser read the MySQL family's routines, SQL Server's and the
//     PostgreSQL family's, and isPostgresRoutineDialect read the PostgreSQL
//     family's DO blocks, routine bodies, string defaults, and trigger WHEN
//     and REFERENCING; collectTriggerBody took the MySQL family's one-statement
//     trigger body; CREATE OR ALTER was SQL Server's. parsePostgresDoBlockSQL
//     gave a DO block that writes no LANGUAGE the language plpgsql on every
//     dialect whose DO blocks it read.
//   - parseUse, CREATE ROLE IF NOT EXISTS, ADD KEY or INDEX, RENAME INDEX,
//     MODIFY, refuseDropCheck and refuseAlterGuard read the MySQL family, the
//     column guard MariaDB alone; refuseModify called Oracle's and ClickHouse's
//     MODIFY not MySQL's; ALTER COLUMN stated a definition on SQL Server.
//   - refuseCreateExtension and GRANT target lists read the PostgreSQL family,
//     refuseUserType the family and Oracle.
//   - ALTER INDEX renamed on PostgreSQL and changed visibility on CockroachDB,
//     whose indexes alone end with a visibility; SQL Server alone read DROP
//     INDEX t.idx as table.index. YugabyteDB, which no switch read, takes
//     PostgreSQL's ALTER INDEX, measured on 2026.1.2.
//   - No switch answered SQL Server's trigger grammar, the T-SQL header with
//     the table before the timing, or its IDENTITY column property; the
//     descriptor is the one statement of each.
//   - a key USING INDEX in ALTER TABLE ... ADD reads PostgreSQL alone, the one
//     engine measured to take it.
//   - a column's COLLATE read as a name or a schema and a name, folded unless
//     quoted, on PostgreSQL alone.
//   - MATERIALIZED, ALIAS and EPHEMERAL give a column its value on ClickHouse
//     alone, where no switch read them.
//
// YDB's documents never reach the shared grammar, which refuses the YQL
// lexer before any of the switches is asked, so it states no grammar.
// noOldSwitch leaves out the fields no switch answered: the parser refused those
// statements on every engine, or, for the operator default fields, read them on
// every engine. internal/parser/default_operator_test.go pins what each engine
// states for those, internal/parser/bare_check_test.go what BareCheck reads,
// internal/parser/engine_arguments_test.go what EngineArguments reads,
// internal/parser/array_default_test.go what ArrayDefaults and
// ArrayConstructors read,
// internal/parser/element_access_default_test.go what ElementAccess reads,
// internal/parser/default_column_option_test.go what UnreadClauses refuses,
// internal/parser/bare_default_expression_test.go what CaseDefaults,
// IntervalDefaults and WordCasts read,
// internal/parser/grouped_tuple_default_test.go what GroupedTupleRefusal refuses,
// internal/parser/bare_word_default_test.go what BareWordRefusal,
// BareWordExpressions and QuotedNameStrings read,
// internal/sqlschema/sequence_nocache_test.go what the negative sequence
// options select, migration/planner/removed_sequence_test.go how
// QualifiedSequenceNames keeps a dotted name apart from its schema,
// internal/parser/column_clause_test.go how MaxLength, RejectNullConflict
// and NotNullWins apply, internal/parser/prefixed_literal_test.go how
// LiteralCasts, BitStringDefaults and HexStringDefaults apply,
// internal/sqlschema/declaration_fidelity_test.go how TriggerDefaultsBefore
// and ArrayTypeKeyword apply,
// internal/sqlschema/search_path_test.go what SearchPath and BindsBody read,
// internal/sqlschema/view_if_not_exists_test.go what ViewIfNotExists selects,
// internal/parser/indexed_view_test.go what ViewAttributes and Clustered read,
// internal/parser/trigger_if_not_exists_test.go what TriggerIfNotExists selects,
// internal/parser/scoped_temporary_test.go what PersistentGlobalTemporaryTables
// selects, internal/parser/database_names_test.go what DatabaseNames reads,
// internal/parser/like_element_test.go what LikeNamesColumn reads,
// internal/sqlschema/clickhouse_schema_forms_test.go what Assume,
// DatabaseEngine and TableStructureCopy read, and
// internal/indexkey/indexkey_test.go what KeyClauses, KeySharding and
// BareExpressions read.
var noOldSwitch = cmp.Options{
	cmpopts.IgnoreFields(descriptor.Grammar{}, "Forms"),
	cmpopts.IgnoreFields(descriptor.ColumnGrammar{}, "MaxLength", "RejectNullConflict", "NotNullWins",
		"ArrayTypeKeyword", "LiteralCasts", "BitStringDefaults", "HexStringDefaults", "EmptyCallFunctions", "EmptyCallRefusal",
		"DefaultOperatorRefusal", "DefaultPredicates", "DefaultPipesRefusal",
		"RelativeTimeLiterals", "ArrayDefaults", "ArrayConstructors", "ElementAccess",
		"CaseDefaults", "IntervalDefaults", "WordCasts", "UnreadClauses", "GroupedTupleRefusal", "LikeNamesColumn",
		"BareWordRefusal", "BareWordExpressions", "QuotedNameStrings"),
	cmpopts.IgnoreFields(descriptor.IndexGrammar{}, "Storing", "Nonclustered", "Clustered", "KeyClauses", "KeySharding", "BareExpressions"),
	cmpopts.IgnoreFields(descriptor.ConstraintGrammar{}, "TableNotNull", "BareCheck", "Assume"),
	cmpopts.IgnoreFields(descriptor.StatementGrammar{}, "DatabaseWildcards", "RoutineGrantsByName", "SequenceNoCache",
		"QualifiedSequenceNames", "SequenceNoCacheWords", "SequenceJoinedNegatives", "SequenceNoOrder", "EngineArguments",
		"GrantOptionPrivilege", "UseSwitchesDatabase", "SearchPath", "ViewIfNotExists", "ViewAttributes",
		"TriggerDefaultsBefore", "TriggerIfNotExists", "PersistentGlobalTemporaryTables", "DatabaseNames",
		"SelectIntoVariables", "TableQueryWithoutAs", "DatabaseEngine", "TableStructureCopy"),
	cmpopts.IgnoreFields(descriptor.RoutineGrammar{}, "BindsBody"),
}

var oldParserSwitches = map[string]descriptor.Grammar{
	platform.Postgres: {
		ReferencesPrimaryKey: true, AlterTableIfExists: true,
		Columns: descriptor.ColumnGrammar{
			CurrentTimeKeywords: true, StoredStringDefaults: true, QualifiedCollations: true, DropStoredExpression: true,
			// No switch read a niladic function beside the current-time ones.
			NiladicFunctions: []string{
				"CURRENT_CATALOG", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_USER", "SESSION_USER",
				"SYSTEM_USER", "USER",
			},
		},
		Constraints: descriptor.ConstraintGrammar{
			Enforcement: descriptor.Enforcement{Checks: true, ForeignKeys: true, Once: true},
			NotValid:    true,
			Match:       descriptor.Match{Clause: true},
		},
		Indexes:    descriptor.IndexGrammar{Alter: descriptor.AlterIndexRename},
		AlterTable: descriptor.AlterTableGrammar{KeyUsingIndex: true, AddNotNull: true},
		Statements: descriptor.StatementGrammar{Extensions: true, UserTypes: true, GrantTargetLists: true},
		Routines: descriptor.RoutineGrammar{
			Body: descriptor.RoutineQuotedBody, TriggerConditions: true, StatementTriggerByDefault: true, DefaultDoBlockLanguage: "plpgsql",
		},
	},
	platform.MySQL: {
		Columns: descriptor.ColumnGrammar{
			ReferencesRefusal: "MySQL 8.4 builds nothing from the clause, while MySQL 9.7 and 26.7 build a foreign " +
				"key and its index, and the SQL file is read without the server version, so Ptah refuses the " +
				"clause rather than guess which schema it declares; write a table-level FOREIGN KEY clause, " +
				"which every MySQL line builds",
			Constraint:              descriptor.ColumnConstraint{Define: "CHECK", Modify: "CHECK"},
			ModifyRefusesReferences: true,
			NiladicFunctions:        []string{"LOCALTIME", "LOCALTIMESTAMP"},
		},
		Constraints: descriptor.ConstraintGrammar{
			Enforcement: descriptor.Enforcement{Checks: true},
			Match:       descriptor.Match{Clause: true, Partial: true},
			Deferral: descriptor.Deferral{Refusal: "MySQL and MariaDB have no deferrable constraints, and MySQL 8.4 " +
				"and MariaDB 11.8 answer ERROR 1064 to the clause"},
			SymbolOptional: true,
		},
		Keys: descriptor.KeyGrammar{
			IndexKeywords: []string{"KEY", "INDEX", "FULLTEXT", "SPATIAL"},
			Options:       true,
			Visibility: descriptor.KeyVisibility{
				Refused: []string{"IGNORED", "NOT IGNORED"},
				Refusal: "it is MariaDB's clause, and MySQL 8.4 answers ERROR 1064",
			},
			BareUniqueName:       true,
			ForeignKeyIndexName:  true,
			FunctionalParts:      true,
			RefusesNullsDistinct: true,
		},
		AlterTable: descriptor.AlterTableGrammar{
			AddIndex: true, RenameIndex: true, Modify: descriptor.ModifyDefinition, ChecksCapabilities: true,
		},
		Statements: descriptor.StatementGrammar{UseSelectsDatabase: true, RoleIfNotExists: true},
		Routines: descriptor.RoutineGrammar{
			Body: descriptor.RoutineCompoundStatement, TriggerStatementBody: true, TriggerNameSchema: true,
			ExternalLanguages: []string{"javascript"},
		},
	},
	platform.MariaDB: {
		AlterTableIfExists: true,
		Columns: descriptor.ColumnGrammar{
			SecondCheckRefusal: "MariaDB accepts one CHECK on a column and answers ERROR 1064 (42000) to the " +
				"second; write it at table level",
			Constraint:              descriptor.ColumnConstraint{Define: "REFERENCES"},
			ModifyRefusesReferences: true,
		},
		Constraints: descriptor.ConstraintGrammar{
			Match: descriptor.Match{Clause: true, Refusal: "MariaDB 11.8.9 accepts the clause and records NONE, " +
				"so the key it builds is MATCH SIMPLE; declare the key without the clause"},
			Deferral: descriptor.Deferral{Refusal: "MySQL and MariaDB have no deferrable constraints, and MySQL 8.4 " +
				"and MariaDB 11.8 answer ERROR 1064 to the clause"},
			SymbolOptional: true,
		},
		Keys: descriptor.KeyGrammar{
			IndexKeywords: []string{"KEY", "INDEX", "FULLTEXT", "SPATIAL"},
			Options:       true,
			Visibility: descriptor.KeyVisibility{
				Refused: []string{"INVISIBLE"},
				Refusal: "it is MySQL's clause, and MariaDB 11.8.9 answers ERROR 1064; MariaDB spells it IGNORED",
			},
			BareUniqueName:              true,
			ForeignKeyIndexName:         true,
			ForeignKeyIndexNameNamesKey: true,
			RefusesNullsDistinct:        true,
		},
		AlterTable: descriptor.AlterTableGrammar{
			AddIndex: true, RenameIndex: true, Modify: descriptor.ModifyDefinition, ChecksCapabilities: true, ColumnGuards: true,
		},
		Statements: descriptor.StatementGrammar{UseSelectsDatabase: true, RoleIfNotExists: true},
		Routines: descriptor.RoutineGrammar{
			Body: descriptor.RoutineCompoundStatement, TriggerStatementBody: true, TriggerNameSchema: true,
		},
	},
	platform.ClickHouse: {
		// SQL lambda functions have a distinct grammar without typed parameters.
		Routines:           descriptor.RoutineGrammar{Lambda: true},
		AlterTableIfExists: true, TrailingTableComma: true,
		Columns: descriptor.ColumnGrammar{
			TypeArgumentsAreTypes: true, StoredStringDefaults: true, StoredStringEscapes: true,
			ComputedKinds: []descriptor.ComputedKind{
				{Keyword: "MATERIALIZED"}, {Keyword: "ALIAS"}, {Keyword: "EPHEMERAL", ExpressionOptional: true},
			},
		},
		AlterTable: descriptor.AlterTableGrammar{Modify: descriptor.ModifyOther},
		// The switches read ClickHouse's USE as nothing; the descriptor
		// selects the database with it, as internal/sqlschema/use_test.go
		// pins.
		Statements: descriptor.StatementGrammar{UseSelectsDatabase: true, RoleIfNotExists: true},
	},
	platform.SQLite: {
		ReferencesPrimaryKey: true,
		Constraints: descriptor.ConstraintGrammar{
			Match: descriptor.Match{Clause: true, Refusal: "SQLite 3.51 accepts the clause and records NONE, so " +
				"the key it builds is MATCH SIMPLE; declare the key without the clause"},
			Deferral: descriptor.Deferral{
				KeyRefusal:           "SQLite takes one only after a foreign key",
				LoneInitiallyRefusal: "SQLite takes it only after [NOT] DEFERRABLE",
			},
		},
		Keys:     descriptor.KeyGrammar{IndexKeywords: []string{"INDEX"}},
		Columns:  descriptor.ColumnGrammar{CurrentTimeKeywords: true},
		Routines: descriptor.RoutineGrammar{TriggerNameSchema: true},
		Indexes:  descriptor.IndexGrammar{NameSchema: true, KeyCalls: true},
	},
	platform.SQLServer: {
		ReferencesPrimaryKey: true, TrailingTableComma: true,
		Columns: descriptor.ColumnGrammar{
			IdentityProperty: true, CurrentTimestampNiladic: true, NextValueClause: "NEXT VALUE FOR",
			NiladicFunctions:         []string{"CURRENT_DATE", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER", "USER"},
			PersistedComputedColumns: true, NationalStringDefaults: true,
			SecondCheckRefusal: "SQL Server accepts one CHECK on a column and answers Msg 8148, More than one " +
				"column CHECK constraint specified, to the second; write it at table level",
		},
		Constraints: descriptor.ConstraintGrammar{PrimaryKeyDroppedFirst: true},
		Keys:        descriptor.KeyGrammar{IndexKeywords: []string{"KEY", "INDEX"}},
		Indexes:     descriptor.IndexGrammar{DropNamesTable: true},
		AlterTable:  descriptor.AlterTableGrammar{AlterColumnDefinition: true},
		Routines:    descriptor.RoutineGrammar{Body: descriptor.RoutineTransactSQL, Trigger: descriptor.TriggerTransactSQL},
	},
	platform.CockroachDB: {
		ReferencesPrimaryKey: true, AlterTableIfExists: true,
		Columns: descriptor.ColumnGrammar{
			CurrentTimeKeywords: true, StoredStringDefaults: true,
			NiladicFunctions: []string{
				"CURRENT_CATALOG", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_USER", "SESSION_USER", "USER",
			},
		},
		Constraints: descriptor.ConstraintGrammar{
			NotValid: true,
			Match:    descriptor.Match{Clause: true},
			Deferral: descriptor.Deferral{Refusal: "CockroachDB has no deferrable constraints, and v26.3.2 refuses " +
				"the clause, NOT DEFERRABLE included"},
		},
		Keys:       descriptor.KeyGrammar{IndexKeywords: []string{"INDEX"}, IndexKeywordsNeedColumns: true},
		Indexes:    descriptor.IndexGrammar{TrailingVisibility: true, Alter: descriptor.AlterIndexVisibility},
		Statements: descriptor.StatementGrammar{Extensions: true, UserTypes: true, GrantTargetLists: true},
		Routines: descriptor.RoutineGrammar{
			Body: descriptor.RoutineQuotedBody, TriggerConditions: true, DefaultDoBlockLanguage: "plpgsql",
		},
	},
	platform.YugabyteDB: {
		ReferencesPrimaryKey: true, AlterTableIfExists: true,
		Columns: descriptor.ColumnGrammar{
			CurrentTimeKeywords: true, StoredStringDefaults: true,
			NiladicFunctions: []string{
				"CURRENT_CATALOG", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_USER", "SESSION_USER", "USER",
			},
		},
		Constraints: descriptor.ConstraintGrammar{
			NotValid: true,
			Match:    descriptor.Match{Clause: true},
		},
		Indexes:    descriptor.IndexGrammar{Alter: descriptor.AlterIndexRename},
		Statements: descriptor.StatementGrammar{Extensions: true, UserTypes: true, GrantTargetLists: true},
		Routines: descriptor.RoutineGrammar{
			Body: descriptor.RoutineQuotedBody, TriggerConditions: true, StatementTriggerByDefault: true, DefaultDoBlockLanguage: "plpgsql",
		},
	},
	platform.Oracle: {
		ReferencesPrimaryKey: true,
		Columns: descriptor.ColumnGrammar{
			TimestampLocalTimeZone: true,
			CurrentTimeKeywords:    true,
			NiladicFunctions: []string{
				"SYSDATE", "SYSTIMESTAMP", "USER", "UID", "SESSIONTIMEZONE", "DBTIMEZONE",
				"ORA_INVOKING_USER", "ORA_INVOKING_USERID",
			},
			SequencePseudocolumns: []string{"NEXTVAL", "CURRVAL"},
		},
		Constraints: descriptor.ConstraintGrammar{
			Deferral:                  descriptor.Deferral{Checks: true},
			EnableValidate:            true,
			CheckAddedFirst:           true,
			PrimaryKeyDroppedFirst:    true,
			OneForeignKeyPerReference: true,
		},
		Keys: descriptor.KeyGrammar{IndexKeywords: []string{"INDEX"}},
		// No switch read ADD (element, ...) or ADD clauses without a comma;
		// internal/parser/add_list_test.go pins what AddList reads, and
		// internal/sqlschema/oracle_add_sequence_test.go what AddSequence reads.
		AlterTable: descriptor.AlterTableGrammar{Modify: descriptor.ModifyOther, AddList: true, AddSequence: true},
		Statements: descriptor.StatementGrammar{UserTypes: true},
		Routines:   descriptor.RoutineGrammar{Body: descriptor.RoutinePLSQL},
	},
}

// TestDescriptors_GrammarAgreesWithTheParserSwitches pins every built-in
// descriptor's grammar, through every spelling that selects it, to the
// migrated parser switches and subsequent grammar additions.
func TestDescriptors_GrammarAgreesWithTheParserSwitches(t *testing.T) {
	c := qt.New(t)
	c.Assert(builtindialects.Descriptors(), qt.HasLen, len(oldParserSwitches))
	for _, spelling := range platform.DialectSpellings() {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)

			got, found := platform.Lookup(spelling)

			c.Assert(found, qt.IsTrue)
			want, pinned := oldParserSwitches[got.Name]
			c.Assert(pinned, qt.IsTrue)
			c.Assert(got.Grammar, qt.CmpEquals(cmpopts.EquateEmpty(), noOldSwitch), want)
		})
	}
}

// TestDescriptors_ParserReadsTheFactsTheSwitchesShared pins the facts the
// parser reads from other sections, which stated them before the grammar did:
// ClickHouse alone keeps nullability in the type, MySQL alone refuses a column
// CHECK naming another column, and a routine of PostgreSQL's grammar is read
// with the lexer of the family's head, PostgreSQL.
func TestDescriptors_ParserReadsTheFactsTheSwitchesShared(t *testing.T) {
	for _, described := range builtindialects.Descriptors() {
		t.Run(described.Name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(described.Comparison.NullableTypes, qt.Equals, described.Name == platform.ClickHouse)
			c.Assert(described.Columns.CheckOwnColumnOnly, qt.Equals, described.Name == platform.MySQL)
			c.Assert(described.Family == platform.Postgres, qt.Equals,
				described.Grammar.Routines.Body == descriptor.RoutineQuotedBody)
		})
	}
}
