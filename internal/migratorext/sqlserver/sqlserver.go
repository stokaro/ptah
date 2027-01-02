// Package sqlserver gives migration/migrator what SQL Server does differently
// from what its descriptor states: the catalog queries about the migrator's
// own tables, the statement grammar a no-transaction run reads, what it
// adds to proving a check assertion read-only, and the check that a
// constraint a migration drops and adds back came back to its table.
package sqlserver

import (
	"context"
	"errors"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
)

// Services returns SQL Server's services.
func Services() migratorext.Services {
	return migratorext.Services{
		Dialects: []string{platform.SQLServer},
		Catalog:  catalog{},
		Checks:   checks{},
		Refusals: refusals{},
		// DDL rolls back with the file's transaction, unless a procedure or a
		// trigger ends that transaction.
		RollbackSurvivors: survivors{},
		TransactionMark:   transactionMark{},
		// T-SQL's BEGIN and END delimit a block; BEGIN TRAN opens a
		// transaction.
		BlockBegin:     true,
		SetOptionLists: true,
		// A name that begins with # is a temporary table.
		HashTemporaryNames: true,
		// DDL rolls back with the transaction, and a database DDL trigger can
		// replace the table an add-back names.
		AddedBack: addedBackGuard{},
	}
}

type catalog struct{}

// PresenceQuery asks sys.tables whether one table exists.
func (catalog) PresenceQuery(table migratorext.Table) (string, []any, error) {
	return `SELECT COUNT(*)
FROM sys.tables AS t
JOIN sys.schemas AS s ON s.schema_id = t.schema_id
WHERE s.name = ? AND t.name = ?`, []any{table.ConfiguredOrConnectionSchema(), table.Name}, nil
}

// ColumnExists asks INFORMATION_SCHEMA in the catalog's own casing. Under
// Turkish collations, lowercase information_schema does not resolve to
// INFORMATION_SCHEMA even when the catalog is case-insensitive.
func (catalog) ColumnExists(ctx context.Context, q migratorext.Queryer, table migratorext.Table, column string) (bool, error) {
	query := sqlutil.Rebind(`
SELECT COUNT(*)
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?`, platform.SQLServer)
	return migratorext.InformationSchemaColumnExists(ctx, q, query, table.ConfiguredSchema, table, column)
}

type checks struct{}

// Validate refuses an assertion that advances a sequence, which no
// transaction rolls back.
func (checks) Validate(assertion, _ string) error {
	if linkedServer(assertion) {
		return errors.New("check assertion must not name a linked server in a four-part SQL Server name")
	}
	if migratorext.ContainsIdentifierSequence(assertion, dialectlexer.Options(platform.SQLServer), "NEXT", "VALUE", "FOR") {
		return errors.New("check assertion must not advance a SQL Server sequence with NEXT VALUE FOR")
	}
	return nil
}

// linkedServer counts separators between identifiers, including an omitted
// schema. A period inside a bracketed name is part of that identifier.
func linkedServer(sql string) bool {
	lex := lexer.NewLexerWithOptions(sql, dialectlexer.Options(platform.SQLServer))
	parts := 0
	needName := true
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return false
		case lexer.TokenComment, lexer.TokenWhitespace:
			continue
		case lexer.TokenIdentifier:
			if !needName || parts == 0 {
				parts = 1
			}
			if parts >= 4 {
				return true
			}
			needName = false
		default:
			if parts > 0 && token.MatchOperatorValue(".") {
				parts++
				needName = true
			} else {
				parts = 0
				needName = true
			}
		}
	}
}
