package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
)

// partialWrites reads the INSERT statements of ClickHouse, which writes rows
// block by block and keeps the blocks before the one that failed. A view over
// the table runs after a block is written, so a failure of the view keeps that
// block too.
//
// Measured on 26.11: an INSERT ... SELECT in blocks of one row that broke a
// constraint (469) kept the rows before it, and an INSERT into a table whose
// view joins a dropped table (60), or reads a dropped column (47), kept its
// rows. The same codes about the statement's own names came before any row.
type partialWrites struct{}

// refusedNames are the codes with which the server refuses a statement for
// what it names, before it writes a row: 16 (NO_SUCH_COLUMN_IN_TABLE), 20
// (NUMBER_OF_COLUMNS_DOESNT_MATCH), 42 (NUMBER_OF_ARGUMENTS_DOESNT_MATCH), 46
// (UNKNOWN_FUNCTION), 47 (UNKNOWN_IDENTIFIER), 60 (UNKNOWN_TABLE), 62
// (SYNTAX_ERROR), 81 (UNKNOWN_DATABASE), 115 (UNKNOWN_SETTING), 215
// (NOT_AN_AGGREGATE) and 497 (ACCESS_DENIED).
var refusedNames = []int32{16, 20, 42, 46, 47, 60, 62, 81, 115, 215, 497}

// refusedValues are the codes with which the server refuses a value while it
// reads or converts a block, before it writes that block: 6
// (CANNOT_PARSE_TEXT), 27 (CANNOT_PARSE_INPUT_ASSERTION_FAILED), 38
// (CANNOT_PARSE_DATE), 41 (CANNOT_PARSE_DATETIME), 43
// (ILLEGAL_TYPE_OF_ARGUMENT), 53 (TYPE_MISMATCH), 69 (ARGUMENT_OUT_OF_BOUND),
// 70 (CANNOT_CONVERT_TYPE), 72 (CANNOT_PARSE_NUMBER), 131
// (TOO_LARGE_STRING_SIZE), 153 (ILLEGAL_DIVISION), 321
// (VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE), 349
// (CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN), 407 (DECIMAL_OVERFLOW), 469
// (VIOLATED_CONSTRAINT) and 691 (UNKNOWN_ELEMENT_OF_ENUM).
var refusedValues = []int32{6, 27, 38, 41, 43, 53, 69, 70, 72, 131, 153, 321, 349, 407, 469, 691}

// The codes that decide on their own.
const (
	unknownTable    = 60
	syntaxError     = 62
	unknownDatabase = 81
)

// insertTargetQuery reads what decides whether an INSERT into a table can have
// written rows before it failed: the table's engine, whether a view runs over
// it, and how many rows the session puts into one block. A temporary table has
// no database.
const insertTargetQuery = `SELECT engine, toInt64(notEmpty(dependencies_table)),
       (SELECT toInt64(value) FROM system.settings WHERE name = 'max_insert_block_size')
FROM system.tables
WHERE name = ? AND (is_temporary OR database = if(? = '', currentDatabase(), ?))
ORDER BY is_temporary DESC
LIMIT 1`

// MayHaveKeptRows answers for an INSERT. No other statement of ClickHouse adds
// rows to a table that existed before it.
//
// An INSERT wrote nothing when the server refused its text, or when its table
// does not exist. For a table that stores its own rows and has no view, it also
// wrote nothing when the server refused a name, or refused a value of a VALUES
// list that fits into one block.
func (partialWrites) MayHaveKeptRows(
	ctx context.Context, q migratorext.Queryer, tokens []lexer.Token, size int, failure error,
) bool {
	insert, ok := readInsert(tokens)
	if !ok {
		return false
	}
	answer, ok := errors.AsType[*clickhousedriver.Exception](failure)
	if !ok {
		return false
	}
	// The error of another server came while the statement ran. These words
	// stand in front of its text.
	if strings.Contains(answer.Message, "Received from ") {
		return true
	}
	if answer.Code == syntaxError && !insert.values {
		return false
	}
	if insert.table == "" {
		return true
	}
	var engine string
	var views, blockRows int64
	err := q.QueryRowContext(ctx, insertTargetQuery, insert.table, insert.database, insert.database).
		Scan(&engine, &views, &blockRows)
	if errors.Is(err, sql.ErrNoRows) {
		return answer.Code != unknownTable && answer.Code != unknownDatabase
	}
	if err != nil || views > 0 || !storesItsRows(engine) {
		return true
	}
	if !insert.values {
		return !slices.Contains(refusedNames, answer.Code)
	}
	// Each row of the list takes more than one byte of the text.
	oneBlock := !insert.settings && int64(size) <= blockRows
	return !oneBlock || !slices.Contains(refusedNames, answer.Code) && !slices.Contains(refusedValues, answer.Code)
}

// storesItsRows reports whether a table of engine keeps its rows in its own
// server. Others, such as Distributed and Buffer, pass them on.
func storesItsRows(engine string) bool {
	return strings.HasSuffix(engine, "MergeTree") || engine == "Memory"
}

// insertStatement is what the text of an INSERT says about its rows.
type insertStatement struct {
	// database and table name the table. table is empty when the text does not
	// say, as for INSERT INTO FUNCTION, or writes the name with an escape.
	database, table string
	// values is set for a VALUES list, whose rows the server reads from the
	// text.
	values bool
	// settings is set for a SETTINGS clause, which can make the blocks
	// smaller.
	settings bool
}

// readInsert reads tokens as an INSERT, or as a WITH that ends in one. ok is
// false for any other statement.
func readInsert(tokens []lexer.Token) (insert insertStatement, ok bool) {
	at := 0
	if tokens[0].MatchIdentifierValue("WITH") {
		at = topLevel(tokens, "INSERT")
	}
	if at < 0 || !tokens[at].MatchIdentifierValue("INSERT") {
		return insertStatement{}, false
	}
	tokens = tokens[at+1:]
	insert.values = topLevel(tokens, "VALUES") >= 0 && topLevel(tokens, "SELECT") < 0
	insert.settings = topLevel(tokens, "SETTINGS") >= 0
	for _, word := range []string{"INTO", "TABLE"} {
		if len(tokens) > 0 && tokens[0].MatchIdentifierValue(word) {
			tokens = tokens[1:]
		}
	}
	name, read := plainName(tokens)
	if !read || tokens[0].MatchIdentifierValue("FUNCTION") {
		return insert, true
	}
	if len(tokens) < 2 || !tokens[1].MatchOperatorValue(".") {
		insert.table = name
		return insert, true
	}
	if table, read := plainName(tokens[2:]); read {
		insert.database, insert.table = name, table
	}
	return insert, true
}

// topLevel returns the index of the first word outside parentheses, or -1.
func topLevel(tokens []lexer.Token, word string) int {
	depth := 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0 && token.MatchIdentifierValue(word):
			return i
		}
	}
	return -1
}

// plainName returns the name that starts tokens without its quotes. A name
// written with an escape or a doubled quote is not read.
func plainName(tokens []lexer.Token) (string, bool) {
	if len(tokens) == 0 || tokens[0].Type != lexer.TokenIdentifier && tokens[0].Type != lexer.TokenString {
		return "", false
	}
	name := tokens[0].Value
	for _, quote := range []string{"`", `"`} {
		if len(name) > 1 && strings.HasPrefix(name, quote) && strings.HasSuffix(name, quote) {
			name = name[1 : len(name)-1]
			break
		}
	}
	return name, name != "" && !strings.ContainsAny(name, "\\`\"'")
}
