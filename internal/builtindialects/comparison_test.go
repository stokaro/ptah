package builtindialects_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/builtindialects"
)

// TestComparison_AgreesWithTheSwitchesItReplaced pins each built-in
// descriptor's comparison facts to what the dialect switches in
// migration/schemadiff, internal/indexbacking, internal/foreignkeyscope,
// internal/dbexprprobe and internal/tableidentity answered, and the
// two TestComparison_ServerDatabasesAndRespelledIndexes_AgreeWithTheSwitchesTheyReplaced
// pins for every spelling.
func TestComparison_AgreesWithTheSwitchesItReplaced(t *testing.T) {
	mysqlFamily := descriptor.Comparison{
		DeclaredRenames:                true,
		OmitsIndexPredicates:           true,
		ConvertsTimeToNumber:           true,
		ConvertsNumberToTime:           true,
		TimePrecision:                  descriptor.TimePrecision{Compared: true},
		BareTypes:                      descriptor.BareTypes{Stated: true, DecimalPrecision: 10, FloatBits: 24, RealBits: 53, LobTiers: true},
		ColumnPrimaryKeyIsTheTablesKey: true,
		ForeignKeysOutside:             true,
		ForeignKeyBackingIndex:         true,
		DoubleQuotedStrings:            true,
		RestrictIsNoAction:             true,
		PrimaryKeyName:                 "PRIMARY",
		PrimaryKeyParts:                true,
		ConstraintComments:             true,
		RoutineNamesFold:               true,
		RoutineTypeAliases:             "mysqlroutine",
		RoutineCommentCharacteristic:   true,
		TriggerOrder:                   true,
		OperatorPrecedence:             "mysql-operators",
		ViewPredicatesAsIntegers:       true,
		ViewJoinsParenthesized:         true,
		ViewExpressionsRewritten:       true,
		ViewSQLSecurity:                true,
		AutoIncrementFlag:              true,
		DefaultGeneratedKind:           "VIRTUAL",
		ServerDatabases:                true,
		QualifiedSequenceReads:         true,
		TypeAttributes:                 descriptor.TypeAttributes{AutoIncrement: true, CharacterSet: true, Collation: true, Nullability: true, Serial: "BIGINT UNSIGNED"},
	}
	mariaDB := mysqlFamily
	mariaDB.ColumnCheckDropByModify = true
	mariaDB.WindowOrderReadsSelectAliases = true
	mariaDB.ViewCastBinaryCollation = true
	postgresFloats := descriptor.BareTypes{Stated: true, FloatBits: 53, RealBits: 24}
	postgresMoney := descriptor.BareTypes{Stated: true, FloatBits: 53, RealBits: 24, MoneyScale: 2}
	want := map[string]descriptor.Comparison{
		"postgres": {
			ForeignKeyChecksSetNullAtWrite: true, ForeignKeyRequiresImmediateKey: true, ForeignKeyTypeComparison: "postgres",

			DeclaredRenames:                true,
			QuotedNamesKeepCase:            true,
			OperatorPrecedence:             "postgres-operators",
			AggregateNamesColumn:           true,
			DeclaredSchemas:                true,
			TimePrecision:                  descriptor.TimePrecision{Compared: true, Default: 6},
			BareTypes:                      postgresMoney,
			SerialOwnsSequence:             true,
			SerialSequenceType:             true,
			ForeignKeysOutside:             true,
			ForeignKeyMatchesKeyInAnyOrder: true,
			ForeignKeyHoldsItsKey:          true,
			ColumnPrimaryKeyIsTheTablesKey: true,
			PrimaryKeyRenames:              true,
			IdentityColumns:                true,
			IdentitySequenceOptions:        true,
			ExpressionProbes:               "pg-catalog",
			BatchExpressionProbes:          true,
			RolePasswords:                  true,
			RoutineTypeAliases:             "pg-aliases",
			RoutineOverloads:               true,
			QualifiedTypeNames:             true,
			DefaultGeneratedKind:           "STORED",
			ProbesSQLStandardBodies:        true,
			TypeAttributes:                 descriptor.TypeAttributes{GeneratedIdentity: true, Collation: true, Nullability: true},
		},
		"cockroachdb": {
			ForeignKeyTypeComparison: "integer-width",

			TypeAttributes:                 descriptor.TypeAttributes{GeneratedIdentity: true, Nullability: true},
			QuotedNamesKeepCase:            true,
			OperatorPrecedence:             "postgres-operators",
			AggregateNamesColumn:           true,
			DeclaredSchemas:                true,
			TimePrecision:                  descriptor.TimePrecision{Compared: true, Default: 6},
			BareTypes:                      postgresFloats,
			PrimaryKeyRenames:              true,
			IdentityColumns:                true,
			IdentitySequenceOptions:        true,
			SerialDefault:                  "unique_rowid()",
			ForeignKeysOutside:             true,
			ForeignKeyMatchesKeyInAnyOrder: true,
			ColumnPrimaryKeyIsTheTablesKey: true,
			ExpressionProbes:               "pg-catalog",
			ProbeViewsInSchema:             true,
			TemporaryTablesSetting:         "experimental_enable_temp_tables",
			RewritesRoutineBodies:          true,
			StoredBodyNamesDatabase:        true,
			RolePasswords:                  true,
			RoutineTypeAliases:             "pg-aliases",
			RoutineOverloads:               true,
			QualifiedTypeNames:             true,
			QualifiedRoutineCalls:          true,
			CatalogTypeNames:               true,
			PrimaryKeyStoresColumns:        true,
			DefaultGeneratedKind:           "STORED",
		},
		"yugabytedb": {
			ForeignKeyTypeComparison: "integer-width",

			TypeAttributes:          descriptor.TypeAttributes{Nullability: true},
			QuotedNamesKeepCase:     true,
			OperatorPrecedence:      "postgres-operators",
			AggregateNamesColumn:    true,
			DeclaredSchemas:         true,
			PrimaryKeyRenames:       true,
			IdentityColumns:         true,
			IdentitySequenceOptions: true,
			IdentityCacheFloor:      100,
			TimePrecision:           descriptor.TimePrecision{Compared: true, Default: 6},
			BareTypes:               postgresMoney,
			ExpressionProbes:        "pg-catalog",
			RolePasswords:           true,
			RoutineTypeAliases:      "pg-aliases",
			RoutineOverloads:        true,
			QualifiedTypeNames:      true,
			DefaultGeneratedKind:    "STORED",
		},
		"mysql":   mysqlFamily,
		"mariadb": mariaDB,
		"sqlite": {
			ForeignKeyChecksSetNullAtWrite: true,

			DeclaredRenames:                true,
			ConstraintChangesRebuild:       true,
			TypeAttributes:                 descriptor.TypeAttributes{Collation: true, Nullability: true},
			ForeignKeyMatchesKeyInAnyOrder: true,
			VerbatimTableNames:             true,
			InternalIndexPrefix:            "sqlite_autoindex_",
			AutoIncrementFlag:              true,
			PrimaryKeyNullable:             true,
			RowidTables:                    true,
			TypeAffinity:                   true,
			DefaultGeneratedKind:           "VIRTUAL",
			NoTableComments:                true,
			ViewChangeDropsTriggers:        true,
			CollatedKeysRespelled:          true,
		},
		"sqlserver": {
			TypeAttributes:                 descriptor.TypeAttributes{Identity: true, Collation: true, Nullability: true},
			ForeignKeysOutside:             true,
			TimePrecision:                  descriptor.TimePrecision{Compared: true, Default: 7},
			TemporalDefaultFunctions:       true,
			BareTypes:                      descriptor.BareTypes{Stated: true, DecimalPrecision: 18, VariableLength: 1, FloatBits: 53, RealBits: 24},
			DeclaredSchemas:                true,
			MapsPortableTypes:              true,
			BitStoresBoolean:               true,
			CodePageText:                   true,
			ConvertsNumberToTime:           true,
			NumberTimeTypes:                "datetime smalldatetime",
			ColumnPrimaryKeyIsTheTablesKey: true,
			UniqueIndexStandsAlone:         true,
			RestrictIsNoAction:             true,
			ExpressionProbes:               "sys-catalog",
			AutoIncrementFlag:              true,
			DefaultGeneratedKind:           "PERSISTED",
			StoredGeneratedKind:            "PERSISTED",
			GeneratedColumnTypesDerived:    true,
			RoutineTypeAliases:             "tsqlsignature",
			RespelledIndexReplaced:         true,
			ViewChangeDropsIndexes:         true,
			PrimaryKeyRenames:              true,
			PrimaryKeyParts:                true,
			FixedIdentitySeed:              true,
			CheckRenames:                   true,
			ForeignKeyHoldsItsKey:          true,
			SharedObjectNamespace: descriptor.ObjectNamespace{
				Tables: true, Views: true, Routines: true, Sequences: true, Constraints: true, Triggers: true,
			},
		},
		"clickhouse": {
			ServerDatabases: true, KeepUndeclaredDatabases: true,
			OmitsIndexPredicates:        true,
			NullableTypes:               true,
			ConvertsTimeToNumber:        true,
			ConvertsNumberToTime:        true,
			LossyJSON:                   true,
			SplitsNestedColumns:         true,
			PrimaryKeyNullable:          true,
			PrimaryKeyUnnamed:           true,
			OperatorPrecedence:          "clickhouse-operators",
			DefaultGeneratedKind:        "MATERIALIZED",
			StoredGeneratedKind:         "MATERIALIZED",
			VirtualGeneratedKind:        "ALIAS",
			GeneratedColumnsBecomePlain: true,
		},
		"oracle": {
			ForeignKeyRequiresConstraint: true, ForeignKeyTypeComparison: "oracle",

			ForeignKeysOutside:           true,
			ForeignKeyHoldsItsKey:        true,
			PrimaryKeyRenames:            true,
			TimePrecision:                descriptor.TimePrecision{Compared: true, Default: 6},
			BareTypes:                    descriptor.BareTypes{Stated: true, FloatBits: 126, FloatKeepsPrecision: true, IntervalLeading: 2},
			RewritesGeneratedExpressions: true,
			// Oracle declares both: a column's key is the table's key, and the
			// read carries the key the server named only on the column.
			ColumnPrimaryKeyIsTheTablesKey: true,
			SharedObjectNamespace: descriptor.ObjectNamespace{
				Tables: true, Views: true, MaterializedViews: true, Sequences: true, Routines: true, RoutinesDroppedFirst: true,
			},
			RestrictIsNoAction:       true,
			GeneratedKeyIsColumnFlag: true,
			KeyOwnsNotNull:           true,
			RoutineNamesFold:         true,
			ArgumentModeAfterName:    true,
			MapsDeclaredTypes:        true,
			SequenceStartIsNextValue: true,
			AutoIncrementIdentity:    true,
			IdentityOptionsOracle:    true,
		},
	}
	described := builtindialects.Descriptors()
	c := qt.New(t)
	c.Assert(described, qt.HasLen, len(want))
	for _, dialect := range described {
		t.Run(dialect.Name, func(t *testing.T) {
			c := qt.New(t)
			expected, found := want[dialect.Name]
			c.Assert(found, qt.IsTrue)
			c.Assert(dialect.Comparison, qt.Equals, expected)
		})
	}
}

// TestComparison_ServerDatabasesAndRespelledIndexes_AgreeWithTheSwitchesTheyReplaced
// pins the two facts migration/schemadiff read from a dialect switch, for
// every spelling the registry accepts: a whole-server comparison compared the
// databases of MySQL and MariaDB (isMySQLFamilyComparison), and SQL Server
// rebuilt an index whose name differed from the declaration only in spelling
// (indexReplacementRequired).
func TestComparison_ServerDatabasesAndRespelledIndexes_AgreeWithTheSwitchesTheyReplaced(t *testing.T) {
	serverDatabases := map[string]bool{platform.MySQL: true, platform.MariaDB: true, platform.ClickHouse: true}
	respelledIndexReplaced := map[string]bool{platform.SQLServer: true}
	spellings := platform.DialectSpellings()
	c := qt.New(t)
	c.Assert(len(spellings) > len(builtindialects.Descriptors()), qt.IsTrue,
		qt.Commentf("the spellings include the aliases, not only the canonical names"))
	for _, spelling := range spellings {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			canonical := platform.NormalizeDialect(spelling)
			described, found := platform.Lookup(spelling)
			c.Assert(found, qt.IsTrue)
			c.Assert(described.Comparison.ServerDatabases, qt.Equals, serverDatabases[canonical])
			c.Assert(described.Comparison.RespelledIndexReplaced, qt.Equals, respelledIndexReplaced[canonical])
		})
	}
}

// TestComparison_CollatedKeysRespelled_ForEverySpelling pins the fact that
// lets internal/collatedkey respell a column key under a COLLATE: SQLite and
// every alias of it, libsql among them, and no other engine. MySQL reads
// `("code" COLLATE x)` as a string under a collation, so a respelling there
// changes what the key means.
func TestComparison_CollatedKeysRespelled_ForEverySpelling(t *testing.T) {
	respelled := map[string]bool{platform.SQLite: true}
	spellings := platform.DialectSpellings()
	c := qt.New(t)
	c.Assert(spellings, qt.Contains, "libsql")
	for _, spelling := range spellings {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			described, found := platform.Lookup(spelling)
			c.Assert(found, qt.IsTrue)
			c.Assert(described.Comparison.CollatedKeysRespelled, qt.Equals, respelled[platform.NormalizeDialect(spelling)])
		})
	}
}
