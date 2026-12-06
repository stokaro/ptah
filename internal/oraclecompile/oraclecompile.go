// Package oraclecompile finds out whether an Oracle statement that creates a
// stored PL/SQL unit left that unit uncompiled, and turns that state into an
// error. The Oracle writer calls it after each statement it executes, so
// `schema apply` and `migrations up` both fail where a unit does not compile.
//
// Oracle accepts CREATE OR REPLACE FUNCTION for a body that does not compile.
// It stores the unit INVALID and answers success with compilation errors, which
// SQL*Plus prints as a warning and go-ora does not report at all: measured on
// Oracle 23.26.3, the call returns no error, USER_OBJECTS lists the function
// INVALID, and USER_ERRORS holds the PLS- errors. The catalog is the only place
// the failure can be read, so this package reads it.
package oraclecompile

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Unit is a stored unit a statement creates, named as the catalog stores it.
type Unit struct {
	// Kind is the unit's type as ALL_ERRORS.TYPE spells it: FUNCTION,
	// PROCEDURE, PACKAGE, PACKAGE BODY, TYPE, TYPE BODY, TRIGGER or VIEW.
	Kind string
	// Schema is the owner the statement names, as stored, or empty when the
	// statement does not qualify the name. An unqualified unit is created in
	// the session's current schema.
	Schema string
	// Name is the unit's name as stored: an unquoted name upper-cased, a quoted
	// name as written.
	Name string
}

// String names the unit the way an error message names it: its kind, then
// its name, qualified when the statement qualified it.
func (u Unit) String() string {
	if u.Schema == "" {
		return u.Kind + " " + u.Name
	}
	return u.Kind + " " + u.Schema + "." + u.Name
}

// unitKinds are the object words after CREATE whose unit Oracle may store
// with compilation errors. A view is among them because CREATE FORCE VIEW
// stores a view that does not compile, with its errors in ALL_ERRORS. A
// synonym, a table or an index either succeeds or fails outright.
var unitKinds = map[string]bool{
	"FUNCTION":  true,
	"PROCEDURE": true,
	"PACKAGE":   true,
	"TYPE":      true,
	"TRIGGER":   true,
	"VIEW":      true,
}

// headerWords may stand between CREATE and the object word.
var headerWords = map[string]bool{
	"OR":             true,
	"REPLACE":        true,
	"EDITIONABLE":    true,
	"NONEDITIONABLE": true,
	"EDITIONING":     true,
	"FORCE":          true,
	"NO":             true,
}

// Created reports the stored unit statement creates, read from its header:
// CREATE, the optional OR REPLACE, EDITIONABLE, NONEDITIONABLE, EDITIONING and
// [NO] FORCE words, the object word, an optional IF NOT EXISTS, and the name.
// It reports false for any other statement, including an anonymous block that
// runs a CREATE through EXECUTE IMMEDIATE: the server raises ORA-24344 there
// as an exception, so such a failure is already an error.
func Created(statement string) (Unit, bool) {
	words := headerTokens(statement, 12)
	if len(words) < 3 || !words[0].MatchIdentifierValue("CREATE") {
		return Unit{}, false
	}
	index := 1
	for index < len(words) && words[index].Type == lexer.TokenIdentifier && headerWords[strings.ToUpper(words[index].Value)] {
		index++
	}
	if index >= len(words) || words[index].Type != lexer.TokenIdentifier {
		return Unit{}, false
	}
	kind := strings.ToUpper(words[index].Value)
	if !unitKinds[kind] {
		return Unit{}, false
	}
	index++
	if (kind == "PACKAGE" || kind == "TYPE") && bodyWord(words, index) {
		kind += " BODY"
		index++
	}
	if index+2 < len(words) && words[index].MatchIdentifierValue("IF") &&
		words[index+1].MatchIdentifierValue("NOT") && words[index+2].MatchIdentifierValue("EXISTS") {
		index += 3
	}
	schema, name, ok := qualifiedName(words[index:])
	if !ok {
		return Unit{}, false
	}
	return Unit{Kind: kind, Schema: schema, Name: name}, true
}

// bodyWord reports that the word at index is the BODY of PACKAGE BODY or TYPE
// BODY rather than a unit named BODY: a name follows it.
func bodyWord(words []lexer.Token, index int) bool {
	if index+1 >= len(words) || !words[index].MatchIdentifierValue("BODY") {
		return false
	}
	next := words[index+1]
	if next.Type != lexer.TokenIdentifier && !quoted(next.Value) {
		return false
	}
	switch strings.ToUpper(next.Value) {
	case "AS", "IS", "UNDER", "FORCE", "OID", "AUTHID", "SHARING", "ACCESSIBLE", "DEFAULT":
		return false
	}
	return true
}

// qualifiedName reads a name or a schema-qualified name from the start of
// words.
func qualifiedName(words []lexer.Token) (schema, name string, ok bool) {
	if len(words) == 0 {
		return "", "", false
	}
	first, ok := storedName(words[0])
	if !ok {
		return "", "", false
	}
	if len(words) < 3 || words[1].Type != lexer.TokenOperator || words[1].Value != "." {
		return "", first, true
	}
	second, ok := storedName(words[2])
	if !ok {
		return "", "", false
	}
	return first, second, true
}

// storedName is the name the catalog stores for one written identifier:
// a quoted name without its quotes and with a doubled quote read as one, an
// unquoted name upper-cased.
func storedName(token lexer.Token) (string, bool) {
	if quoted(token.Value) {
		return strings.ReplaceAll(token.Value[1:len(token.Value)-1], `""`, `"`), true
	}
	if token.Type != lexer.TokenIdentifier || token.Value == "" {
		return "", false
	}
	return strings.ToUpper(token.Value), true
}

// quoted reports a double-quoted name.
func quoted(value string) bool {
	return len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"'
}

// headerTokens returns up to limit leading tokens of statement, skipping
// whitespace and comments, read the way Oracle reads them.
func headerTokens(statement string, limit int) []lexer.Token {
	scanner := lexer.NewLexerWithOptions(statement, dialectlexer.Options(platform.Oracle))
	var words []lexer.Token
	for len(words) < limit {
		token := scanner.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return words
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		}
		words = append(words, token)
	}
	return words
}

// reportedErrors is how many of a unit's errors [Check] reads. The first
// error is usually the cause and the rest follow from it; a handful is enough
// to act on and keeps a unit with hundreds of errors from flooding the output.
const reportedErrors = 5

// ErrorsQuery returns the query that reads the first compilation errors the
// server recorded for unit, with its arguments. It reads ALL_ERRORS rather
// than USER_ERRORS, because a statement may create a unit in another schema.
// An unqualified unit is looked up in the session's current schema, which is
// where the server created it. Warnings are left out: a unit with only
// warnings is VALID.
//
// The placeholders appear in the order of the arguments, because the driver
// binds them by position rather than by their numbers.
func ErrorsQuery(unit Unit) (string, []any) {
	owner, args := "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')", []any{unit.Name, unit.Kind}
	if unit.Schema != "" {
		owner, args = ":3", append(args, unit.Schema)
	}
	return fmt.Sprintf(`SELECT line, position, text
FROM all_errors
WHERE name = :1 AND type = :2 AND owner = %s AND attribute = 'ERROR'
ORDER BY sequence
FETCH FIRST %d ROWS ONLY`, owner, reportedErrors), args
}

// Queryer is the part of a database session [Check] uses.
type Queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// CompileError is one error the server recorded for a unit.
type CompileError struct {
	Line     int
	Position int
	Text     string
}

// UnitError reports a unit the server stored with compilation errors. The
// unit exists and is INVALID: Oracle commits DDL, so the statement that
// created it cannot be undone.
type UnitError struct {
	Unit   Unit
	Errors []CompileError
}

func (e *UnitError) Error() string {
	var message strings.Builder
	fmt.Fprintf(&message, "%s was created with compilation errors and is INVALID", e.Unit)
	for _, compileError := range e.Errors {
		fmt.Fprintf(&message, "\n  line %d, column %d: %s",
			compileError.Line, compileError.Position, strings.TrimSpace(compileError.Text))
	}
	return message.String()
}

// Check reads the compilation errors the server recorded for the unit
// statement creates, and returns a [*UnitError] when there are any. A
// statement that creates no unit is not read and returns nil.
func Check(ctx context.Context, db Queryer, statement string) error {
	unit, ok := Created(statement)
	if !ok {
		return nil
	}
	query, args := ErrorsQuery(unit)
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("read the compilation errors of %s: %w", unit, err)
	}
	defer rows.Close()
	var found []CompileError
	for rows.Next() {
		var compileError CompileError
		if err := rows.Scan(&compileError.Line, &compileError.Position, &compileError.Text); err != nil {
			return fmt.Errorf("read the compilation errors of %s: %w", unit, err)
		}
		found = append(found, compileError)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the compilation errors of %s: %w", unit, err)
	}
	if len(found) == 0 {
		return nil
	}
	return &UnitError{Unit: unit, Errors: found}
}
