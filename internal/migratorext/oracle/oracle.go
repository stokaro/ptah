// Package oracle gives migration/migrator what Oracle does differently from
// what its descriptor states: the catalog queries about the migrator's own
// tables, which Oracle answers from its ALL_ views because it has no
// information_schema, the owner check, what it adds to proving a check
// assertion read-only, and what its own statements leave in a session.
package oracle

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/plsqllabel"
)

// Services returns Oracle's services. A check runs in a read-only session:
// dbschema.WithIsolatedQuerySession turns the request into SET TRANSACTION
// READ ONLY, which binds DML.
func Services() migratorext.Services {
	return migratorext.Services{
		Dialects:       []string{platform.Oracle},
		Catalog:        catalog{},
		Owners:         catalog{},
		Checks:         checks{},
		SessionEffects: sessionEffects{},
		// A procedure holds a COMMIT of its own, or runs a schema statement,
		// before which the server commits.
		ProcedureCommits: true,
		Refusals:         refusals{},
		ReadOnlyChecks:   true,
		// Measured on Oracle 23.26: the guarded CREATE of an existing table
		// in another account's schema answers ORA-01031 to an account
		// without CREATE ANY TABLE, not the ORA-00955 the guard ignores.
		CreateChecksPrivilegeFirst: true,
	}
}

type sessionEffects struct{}

// stateless are the first words of Oracle's own statements that leave nothing
// in the session.
var stateless = []string{
	"RENAME", "PURGE", "AUDIT", "NOAUDIT", "FLASHBACK", "ASSOCIATE", "DISASSOCIATE", "SELECT", "WITH", "EXPLAIN",
}

// blockSessionState matches, anywhere in a block's text and the literals it
// runs included, what sets session state that a COMMIT does not take back. A
// false match refuses a resume that would have been safe, which is the
// direction to err in.
var blockSessionState = regexp.MustCompile(
	`(?i)\b(ALTER\s+SESSION|SET\s+ROLE|DBMS_SESSION|DBMS_APPLICATION_INFO|PRIVATE\s+TEMPORARY)\b`)

// SessionEffect reads ALTER SESSION, which the shared words read as a schema
// change, the table a CREATE GLOBAL TEMPORARY TABLE leaves in the schema for
// every session, and an anonymous block or a CALL. A routine that a block calls
// is not read, so one that sets such state itself, or leaves a value in a
// package variable, is not restored.
func (sessionEffects) SessionEffect(statement string, tokens []lexer.Token) migratorext.SessionEffect {
	if labeled := plsqllabel.Skip(tokens); len(labeled) > 0 {
		tokens = labeled
	}
	second := lexer.Token{}
	if len(tokens) > 1 {
		second = tokens[1]
	}
	switch first := tokens[0]; {
	case slices.ContainsFunc(stateless, first.MatchIdentifierValue):
		return migratorext.SessionEffectNone
	case first.MatchIdentifierValue("ALTER") && second.MatchIdentifierValue("SESSION"):
		return migratorext.SessionEffectOnly
	case first.MatchIdentifierValue("CREATE") && second.MatchIdentifierValue("GLOBAL"):
		return migratorext.SessionEffectNone
	case slices.ContainsFunc([]string{"BEGIN", "DECLARE", "CALL"}, first.MatchIdentifierValue):
		if blockSessionState.MatchString(statement) {
			return migratorext.SessionEffectMixed
		}
		return migratorext.SessionEffectNone
	}
	return migratorext.SessionEffectShared
}

type catalog struct{}

// PresenceQuery asks ALL_TABLES. A schema is a user, so the owner is the
// configured schema or the connected account. The name is compared exactly:
// Ptah quotes the revision table's name, so the catalog keeps the case it was
// given.
func (catalog) PresenceQuery(table migratorext.Table) (string, []any, error) {
	return `SELECT COUNT(*)
FROM all_tables
WHERE owner = ? AND table_name = ?`, []any{table.ConfiguredOrConnectionSchema(), table.Name}, nil
}

// ColumnExists asks ALL_TAB_COLUMNS. The revision table's columns are created
// unquoted, so the catalog holds their upper-case fold; the table name is
// quoted and kept as given.
func (catalog) ColumnExists(ctx context.Context, q migratorext.Queryer, table migratorext.Table, column string) (bool, error) {
	query := sqlutil.Rebind(`SELECT COUNT(*)
FROM all_tab_columns
WHERE owner = ? AND table_name = ? AND column_name = ?`, platform.Oracle)
	var count int
	if err := q.QueryRowContext(
		ctx,
		query,
		table.ConfiguredOrConnectionSchema(),
		table.Name,
		strings.ToUpper(column),
	).Scan(&count); err != nil {
		return false, fmt.Errorf("failed to inspect migrations metadata column %s: %w", column, err)
	}
	return count > 0, nil
}

// OwnerQuery reads ALL_OBJECTS, where a schema is a user, so the owner column
// is the answer. There is no membership to follow: an object in another
// account's schema is that account's, and reaching it at all is a deliberate
// cross-schema arrangement. Oracle needs a name: the connected account is the
// one an unqualified CREATE TABLE lands in.
//
// ALL_OBJECTS rather than ALL_TABLES: a view holding the name collides with
// CREATE TABLE the same way a table does, and the PL/SQL block that creates
// the revision table suppresses ORA-00955 for the collision, so a lookup that
// saw only tables would report the name free and hand a crafted view with an
// INSTEAD OF trigger the adoption this refuses.
//
// No object-type filter either. An object type in its own namespace -- an
// index, a trigger -- cannot collide, but one standing in this account's own
// schema answers that the account owns it, so filtering would remove nothing
// but the sentence explaining the filter.
func (catalog) OwnerQuery(table migratorext.Table) (string, []any) {
	return `SELECT
  o.owner,
  SYS_CONTEXT('USERENV', 'CURRENT_USER'),
  CASE WHEN o.owner = SYS_CONTEXT('USERENV', 'CURRENT_USER') THEN 1 ELSE 0 END
FROM all_objects o
WHERE o.owner = ? AND o.object_name = ?
FETCH FIRST 1 ROWS ONLY`, []any{table.ConfiguredOrConnectionSchema(), table.Name}
}

// SchemaOwnerQuery reads ALL_USERS, which lists every account to every
// account. A schema is an account on Oracle, and everything in it belongs to
// that account, so a table CREATE ANY TABLE puts in another account's schema
// is that account's from the moment it exists. The answer about a table not
// yet created is therefore the same as the one OwnerQuery gives once it is.
func (catalog) SchemaOwnerQuery(table migratorext.Table) (string, []any) {
	return `SELECT
  u.username,
  SYS_CONTEXT('USERENV', 'CURRENT_USER'),
  CASE WHEN u.username = SYS_CONTEXT('USERENV', 'CURRENT_USER') THEN 1 ELSE 0 END
FROM all_users u
WHERE u.username = ?`, []any{table.ConfiguredOrConnectionSchema()}
}

type checks struct{}

// Validate refuses an assertion that takes a NEXTVAL, which no transaction
// rolls back anywhere, so the text is the only place it can be refused.
func (checks) Validate(assertion, _ string) error {
	lex := lexer.NewLexerWithOptions(assertion, dialectlexer.Options(platform.Oracle))
	for {
		token := lex.NextToken()
		if token.Type == lexer.TokenEOF {
			break
		}
		if token.MatchOperatorValue("@") {
			return errors.New("check assertion must not use an Oracle database link")
		}
	}
	if migratorext.ContainsIdentifierSequence(assertion, dialectlexer.Options(platform.Oracle), "NEXTVAL") {
		return errors.New("check assertion must not advance an Oracle sequence with NEXTVAL")
	}
	return nil
}
