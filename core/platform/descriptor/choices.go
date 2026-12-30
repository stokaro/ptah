package descriptor

import (
	"fmt"
	"slices"
)

const (
	// RowLockForUpdate appends FOR UPDATE to a revision read.
	RowLockForUpdate = "for-update"
	// RowLockTableHint locks the revision table with UPDLOCK and HOLDLOCK.
	RowLockTableHint = "table-hint"
	// FirstRowLimit appends LIMIT 1.
	FirstRowLimit = "limit"
	// FirstRowFetch appends FETCH FIRST 1 ROWS ONLY.
	FirstRowFetch = "fetch"
	// FirstRowTop starts a read with SELECT TOP (1).
	FirstRowTop = "top"
	// VersionLiteralStandard doubles quotes in a revision version.
	VersionLiteralStandard = "standard"
	// VersionLiteralDollar uses dollar quoting for a version with backslashes.
	VersionLiteralDollar = "dollar"
	// VersionLiteralHex writes the version as a hexadecimal literal.
	VersionLiteralHex = "hex"
	// VersionLiteralBackslash doubles backslashes as well as quotes.
	VersionLiteralBackslash = "backslash"
	// VersionLiteralNational prefixes a quoted version with N.
	VersionLiteralNational = "national"
	// AtlasSchemaDatabase selects the Atlas revision schema when the URL names no database.
	AtlasSchemaDatabase = "database"
	// AtlasSchemaSearchPath selects it when the URL sets no search path.
	AtlasSchemaSearchPath = "search-path"
)

const (
	// DynamicSQLExecute recognizes EXECUTE followed by an expression.
	DynamicSQLExecute = "execute"
	// DynamicSQLPrepareFrom recognizes PREPARE name FROM expression.
	DynamicSQLPrepareFrom = "prepare-from"
	// DynamicSQLExec recognizes EXEC and sp_executesql.
	DynamicSQLExec = "exec"
	// TypeRestatementsPostgres compares PostgreSQL type clauses.
	TypeRestatementsPostgres = "pgtype"
	// TypeRestatementsMySQL compares MySQL type clauses.
	TypeRestatementsMySQL = "mytype"
	// TypeRestatementsAsWritten compares an ALTER COLUMN type as written.
	TypeRestatementsAsWritten = "restated"
)

const (
	// RoutineTypeAliasesMySQL compares MySQL routine signatures.
	RoutineTypeAliasesMySQL = "mysqlroutine"
	// RoutineTypeAliasesPostgres resolves PostgreSQL type aliases.
	RoutineTypeAliasesPostgres = "pg-aliases"
	// RoutineTypeAliasesTSQL compares Transact-SQL routine signatures.
	RoutineTypeAliasesTSQL = "tsqlsignature"
	// ExpressionProbesPostgres asks the PostgreSQL catalog for stored expressions.
	ExpressionProbesPostgres = "pg-catalog"
	// ExpressionProbesSQLServer asks the SQL Server catalog for stored expressions.
	ExpressionProbesSQLServer = "sys-catalog"
	// OperatorPrecedenceMySQL groups operators as MySQL and MariaDB do.
	OperatorPrecedenceMySQL = "mysql-operators"
	// OperatorPrecedenceClickHouse groups operators as ClickHouse does.
	OperatorPrecedenceClickHouse = "clickhouse-operators"
	// OperatorPrecedencePostgres groups operators as PostgreSQL does.
	OperatorPrecedencePostgres = "postgres-operators"
)

// validateChoices rejects misspellings before a reader can mistake one for
// the zero value and silently omit an operation.
func (d Dialect) validateChoices() error {
	for _, choice := range []struct {
		field, value string
		allowed      []string
	}{
		{"revision_table.row_lock", d.RevisionTable.RowLock, []string{RowLockForUpdate, RowLockTableHint}},
		{"revision_table.first_row", d.RevisionTable.FirstRow, []string{FirstRowLimit, FirstRowFetch, FirstRowTop}},
		{"revision_table.version_literal", d.RevisionTable.VersionLiteral, []string{VersionLiteralStandard, VersionLiteralDollar, VersionLiteralHex, VersionLiteralBackslash, VersionLiteralNational}},
		{"revision_table.atlas_schema", d.RevisionTable.AtlasSchema, []string{AtlasSchemaDatabase, AtlasSchemaSearchPath}},
		{"lint.dynamic_sql", d.Lint.DynamicSQL, []string{DynamicSQLExecute, DynamicSQLPrepareFrom, DynamicSQLExec}},
		{"lint.type_restatements", d.Lint.TypeRestatements, []string{TypeRestatementsPostgres, TypeRestatementsMySQL, TypeRestatementsAsWritten}},
		{"comparison.routine_type_aliases", d.Comparison.RoutineTypeAliases, []string{RoutineTypeAliasesMySQL, RoutineTypeAliasesPostgres, RoutineTypeAliasesTSQL}},
		{"comparison.expression_probes", d.Comparison.ExpressionProbes, []string{ExpressionProbesPostgres, ExpressionProbesSQLServer}},
		{"comparison.operator_precedence", d.Comparison.OperatorPrecedence, []string{OperatorPrecedenceMySQL, OperatorPrecedenceClickHouse, OperatorPrecedencePostgres}},
		{"preparation.enums", string(d.Preparation.Enums), []string{string(EnumColumnType), string(EnumNumbered), string(EnumCheck)}},
		{"preparation.foreign_key_namespace", string(d.Preparation.ForeignKeyNamespace), []string{string(NamespaceDatabase), string(NamespaceSchema)}},
		{"online_alter", string(d.OnlineAlter), []string{string(OnlineAlterAlgorithmLock), string(OnlineAlterNotValid)}},
		{"managed_data.identity_refuses_insert", string(d.ManagedData.IdentityRefusesInsert), []string{string(IdentityInsertAutoIncrement), string(IdentityInsertGeneratedAlways)}},
	} {
		if choice.value != "" && !slices.Contains(choice.allowed, choice.value) {
			return fmt.Errorf("%w: dialect %q: %s %q must be empty or one of %q", ErrInvalidDescriptor, d.Name, choice.field, choice.value, choice.allowed)
		}
	}
	for _, choice := range []struct {
		field   string
		value   int
		allowed []int
	}{
		{"atlas.catalog_form", int(d.Atlas.CatalogForm), []int{int(NoCatalogForm), int(PostgresCatalogForm), int(MySQLCatalogForm), int(MariaDBCatalogForm), int(SQLiteCatalogForm)}},
		{"atlas.change_words", int(d.Atlas.ChangeWords), []int{int(PostgresDriverChangeWords), int(MySQLDriverChangeWords), int(SQLiteDriverChangeWords)}},
		{"atlas.check_spelling", int(d.Atlas.CheckSpelling), []int{int(DeclaredCheckSpelling), int(DevCheckSpelling), int(DevCheckSpellingUnwrapped)}},
	} {
		if !slices.Contains(choice.allowed, choice.value) {
			return fmt.Errorf("%w: dialect %q: %s %d must be one of %v", ErrInvalidDescriptor, d.Name, choice.field, choice.value, choice.allowed)
		}
	}
	return nil
}
