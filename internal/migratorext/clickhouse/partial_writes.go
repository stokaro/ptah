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

// partialWrites reads the statements of ClickHouse that can keep a part of
// their work. An INSERT writes rows block by block and keeps the blocks before
// the one that failed. A view over the table runs after a block is written, so a
// failure of the view keeps that block too.
//
// Measured on 26.12: an INSERT ... SELECT in blocks of one row that broke a
// constraint (469) kept the rows before it, and an INSERT into a table whose
// view joins a dropped table (60), or reads a dropped column (47), kept its
// rows. So did an INSERT whose later rows load a dictionary with one of these
// mistakes in its source. The same codes about the statement's own names came
// before any row.
type partialWrites struct{}

// refusedNames are the codes with which the server refuses a statement for
// what it names, before it runs a function of it: 16
// (NO_SUCH_COLUMN_IN_TABLE), 20 (NUMBER_OF_COLUMNS_DOESNT_MATCH), 42
// (NUMBER_OF_ARGUMENTS_DOESNT_MATCH), 46 (UNKNOWN_FUNCTION), 47 (UNKNOWN_IDENTIFIER), 50 (UNKNOWN_TYPE), 60
// (UNKNOWN_TABLE), 62 (SYNTAX_ERROR), 81 (UNKNOWN_DATABASE), 115
// (UNKNOWN_SETTING), 184 (ILLEGAL_AGGREGATION), 215 (NOT_AN_AGGREGATE) and 497
// (ACCESS_DENIED).
var refusedNames = []int32{16, 20, 42, 46, 47, 50, 60, 62, 81, 115, 184, 215, 497}

// refusedQueries are more codes with which the server refuses the query of an
// INSERT while it analyzes it: 36 (BAD_ARGUMENTS), 44 (ILLEGAL_COLUMN), 48
// (NOT_IMPLEMENTED), 59 (ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER), 107
// (FILE_DOESNT_EXIST), 125 (INCORRECT_RESULT_OF_SCALAR_SUBQUERY), 141
// (SAMPLING_NOT_SUPPORTED), 179 (MULTIPLE_EXPRESSIONS_FOR_ALIAS), 181
// (ILLEGAL_FINAL), 258 (UNION_ALL_RESULT_STRUCTURES_MISMATCH), 386
// (NO_COMMON_TYPE) and 403 (INVALID_JOIN_ON_EXPRESSION).
var refusedQueries = []int32{36, 44, 48, 59, 107, 125, 141, 179, 181, 258, 386, 403}

// refusedConversions are the codes of a value that does not fit its type, which
// can come from the analysis as well as from a row: 6 (CANNOT_PARSE_TEXT), 43
// (ILLEGAL_TYPE_OF_ARGUMENT) and 691 (UNKNOWN_ELEMENT_OF_ENUM). The text of an
// error of the analysis names the scope, or the column it converts.
var refusedConversions = []int32{6, 43, 691}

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
	tableExists        = 57
	unknownTable       = 60
	syntaxError        = 62
	unknownDatabase    = 81
	unknownSetting     = 115
	differentStructure = 122
	accessDenied       = 497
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

// KeepsPart names the statements that can keep a part of their work and repeat
// it on a second run: an INSERT, an ALTER that updates or attaches rows
// ([readAlter]), a CREATE that fills what it creates ([readFilledTable]), and a
// RESTORE into tables that have rows. EXECUTE AS can stand before any of them.
func (partialWrites) KeepsPart(tokens []lexer.Token) bool {
	tokens = withoutImpersonation(tokens)
	if len(tokens) == 0 {
		return false
	}
	_, insert := readInsert(tokens)
	_, alter := readAlter(tokens)
	_, created := readFilledTable(tokens)
	return insert || alter || created || restoresIntoRows(tokens)
}

// restoresIntoRows reports a RESTORE that adds rows to tables that have some.
func restoresIntoRows(tokens []lexer.Token) bool {
	return startsWith(tokens, "RESTORE") &&
		slices.ContainsFunc(tokens, func(token lexer.Token) bool { return token.MatchIdentifierValue("ALLOW_NON_EMPTY_TABLES") })
}

// MayHaveKeptRows answers for the statements that [partialWrites.KeepsPart]
// names.
//
// An INSERT wrote nothing when the server refused its text, or when its table
// does not exist. For a table that stores its own rows and has no view, it also
// wrote nothing when the server refused a name or the query, or refused a value
// of a list in the text that fits into one block.
func (p partialWrites) MayHaveKeptRows(
	ctx context.Context, q migratorext.Queryer, tokens []lexer.Token, size int, failure error,
) bool {
	answer, ok := errors.AsType[*clickhousedriver.Exception](failure)
	if !ok {
		return false
	}
	tokens = withoutImpersonation(tokens)
	if len(tokens) == 0 {
		return false
	}
	if insert, ok := readInsert(tokens); ok {
		return p.insertKeptRows(ctx, q, insert, size, answer)
	}
	if alter, ok := readAlter(tokens); ok {
		return p.alterKeptPart(ctx, q, alter, answer)
	}
	if created, ok := readFilledTable(tokens); ok {
		return p.leftTable(ctx, q, created, answer)
	}
	return restoresIntoRows(tokens) && answer.Code != syntaxError
}

// insertKeptRows answers for an INSERT whose text has size bytes.
func (partialWrites) insertKeptRows(
	ctx context.Context, q migratorext.Queryer, insert insertStatement, size int, answer *clickhousedriver.Exception,
) bool {
	if fromAnotherServer(answer) {
		return true
	}
	if answer.Code == syntaxError && !insert.inline {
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
	if !insert.inline {
		return !refusedByAnalysis(answer)
	}
	// Each row of the list takes at least one byte of the text.
	oneBlock := !insert.settings && int64(size) <= blockRows
	return !oneBlock || !slices.Contains(refusedNames, answer.Code) && !slices.Contains(refusedValues, answer.Code)
}

// alterKeptPart answers for an ALTER that must not run twice. The server runs
// the commands of one in an order of its own, and an error about a later one,
// also about a name in it, can follow the change of an earlier one. So several
// commands kept nothing only where the server refused the whole statement: for
// its text, a setting or a privilege.
//
// Measured on 26.12 and 24.10: ATTACH PARTITION 1 FROM src, ATTACH PARTITION 2
// FROM a missing table (60) attached partition 1, UPDATE v = v + 1 with the same
// second command changed the rows, and a missing privilege on the second table
// (497) attached nothing.
func (partialWrites) alterKeptPart(
	ctx context.Context, q migratorext.Queryer, alter alterStatement, answer *clickhousedriver.Exception,
) bool {
	if !fromAnotherServer(answer) && alter.refusedBy(answer.Code) {
		return false
	}
	exists, known := tableIsThere(ctx, q, alter.database, alter.table)
	return exists || !known
}

// refusedBy reports a code that the server gives before the first change.
func (a alterStatement) refusedBy(code int32) bool {
	if a.commands > 1 {
		return code == syntaxError || code == unknownSetting || code == accessDenied
	}
	// ATTACH PARTITION ALL reads the names and compares the tables before it
	// attaches the first partition.
	return code == differentStructure || slices.Contains(refusedNames, code)
}

// leftTable answers for a CREATE that fills the table it creates. Where the
// server does not take the table away after a failure, IF NOT EXISTS makes a
// second run skip the statement, although the table holds a part of the rows or
// none. A table that was there before gives 57 before any other error of the
// query, so after another one the table is the statement's own.
//
// Measured on 24.10, and on 26.12 in a database of the Memory engine: after a
// failure in the middle of the rows the table stays, and on 24.10 also after 20
// (NUMBER_OF_COLUMNS_DOESNT_MATCH) and after a missing INSERT privilege (497).
func (partialWrites) leftTable(
	ctx context.Context, q migratorext.Queryer, created filledTable, answer *clickhousedriver.Exception,
) bool {
	if answer.Code == tableExists || answer.Code == syntaxError || answer.Code == unknownSetting {
		return false
	}
	exists, known := tableIsThere(ctx, q, created.database, created.table)
	return exists || !known
}

// tableIsThere reports whether the server has the table. known is false where
// the statement's name could not be read or the server does not answer.
func tableIsThere(ctx context.Context, q migratorext.Queryer, database, table string) (exists, known bool) {
	if table == "" {
		return false, false
	}
	var engine string
	var views, blockRows int64
	err := q.QueryRowContext(ctx, insertTargetQuery, table, database, database).Scan(&engine, &views, &blockRows)
	if errors.Is(err, sql.ErrNoRows) {
		return false, true
	}
	return err == nil, err == nil
}

// fromAnotherServer reports an error that a server got from another one, which
// it can only get while the statement runs. These words stand in front of the
// other server's text.
func fromAnotherServer(answer *clickhousedriver.Exception) bool {
	return strings.Contains(answer.Message, "Received from ")
}

// refusedByAnalysis reports an error the server found in the query of an INSERT
// before it ran the query.
//
// A function can give each of these codes for a row too: a dictionary reads its
// source when the first row asks for a key, and the server analyzes the query
// of the source then. The text of such an error says "while executing" and
// what.
//
// Measured on 26.12 and 24.10 with an INSERT of 10010 rows in blocks of 1000,
// whose last ten asked a dictionary with a mistake in its source for a key in
// the SELECT list, in WHERE, in a CONSTRAINT or in a TTL: codes 47, 60, 141,
// 181, 258 and 403 came with these words and up to 9000 rows stayed, and so did
// 179 on 26.12. Without a dictionary, and for a dictionary that a JOIN or a
// table function reads, the same codes came without the words and before the
// first row. A broken constraint (469) of the table has no such words, so they
// decide only for codes that are known to come from the analysis.
func refusedByAnalysis(answer *clickhousedriver.Exception) bool {
	message := strings.ToLower(answer.Message)
	if strings.Contains(message, "while executing") {
		return false
	}
	return slices.Contains(refusedNames, answer.Code) || slices.Contains(refusedQueries, answer.Code) ||
		slices.Contains(refusedConversions, answer.Code) &&
			(strings.Contains(message, "in scope ") || strings.Contains(message, "while converting source column"))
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
	// inline is set for rows that stand in the text: a VALUES list, or data
	// after a FORMAT.
	inline bool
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
	insert.inline = (topLevel(tokens, "VALUES") >= 0 || topLevel(tokens, "FORMAT") >= 0) && topLevel(tokens, "SELECT") < 0
	insert.settings = topLevel(tokens, "SETTINGS") >= 0
	for _, word := range []string{"INTO", "TABLE"} {
		if len(tokens) > 0 && tokens[0].MatchIdentifierValue(word) {
			tokens = tokens[1:]
		}
	}
	if len(tokens) > 0 && !tokens[0].MatchIdentifierValue("FUNCTION") {
		insert.database, insert.table, _ = tableName(tokens)
	}
	return insert, true
}

// tableName reads the name that starts tokens and returns the tokens after it.
// table is empty when the name is not read; see [plainName].
func tableName(tokens []lexer.Token) (database, table string, rest []lexer.Token) {
	name, read := plainName(tokens)
	if !read {
		return "", "", nil
	}
	if len(tokens) < 2 || !tokens[1].MatchOperatorValue(".") {
		return "", name, tokens[1:]
	}
	if table, read = plainName(tokens[2:]); !read {
		return "", "", nil
	}
	return name, table, tokens[3:]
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

// withoutImpersonation returns the statement after an EXECUTE AS <user>, and no
// tokens where the clause is the whole statement.
func withoutImpersonation(tokens []lexer.Token) []lexer.Token {
	if len(tokens) < 3 || !tokens[0].MatchIdentifierValue("EXECUTE") || !tokens[1].MatchIdentifierValue("AS") {
		return tokens
	}
	if rest := tokens[3:]; len(rest) > 0 && rest[0].Type != lexer.TokenSemicolon {
		return rest
	}
	return nil
}

// alterStatement is an ALTER TABLE a second run of which can repeat a change.
type alterStatement struct {
	// database and table name the table. table is empty when the text writes the
	// name with an escape.
	database, table string
	// commands is how many commands the statement has.
	commands int
}

// readAlter reads tokens as an ALTER TABLE that updates rows or attaches a
// partition of another table beside another command, or attaches ALL partitions.
// ok is false for any other statement: one partition is attached as a whole, an
// UPDATE that fails on a row answers with 341 (UNFINISHED), which is unknown on
// its own, and the other commands can run twice.
func readAlter(tokens []lexer.Token) (alter alterStatement, ok bool) {
	if len(tokens) < 3 || !tokens[0].MatchIdentifierValue("ALTER") || !tokens[1].MatchIdentifierValue("TABLE") {
		return alterStatement{}, false
	}
	var rest []lexer.Token
	alter.database, alter.table, rest = tableName(tokens[2:])
	if alter.table == "" {
		rest = tokens[3:]
	}
	repeats, all, assigns := false, false, false
	for _, command := range splitCommands(rest) {
		if !assigns {
			alter.commands++
		}
		switch {
		case assigns:
		case startsWith(command, "UPDATE"):
			repeats, assigns = true, true
		case startsWith(command, "ATTACH") && topLevel(command, "FROM") > 0:
			repeats = true
			all = all || startsWith(command[1:], "PARTITION") && startsWith(command[2:], "ALL")
		}
		// The commas before WHERE separate the assignments of an UPDATE.
		assigns = assigns && topLevel(command, "WHERE") < 0
	}
	return alter, repeats && (alter.commands > 1 || all)
}

// splitCommands splits the text after the table of an ALTER at the commas
// outside parentheses. A command can stand in parentheses, and the first one can
// follow an ON CLUSTER clause.
func splitCommands(tokens []lexer.Token) [][]lexer.Token {
	if startsWith(tokens, "ON") && len(tokens) > 3 {
		tokens = tokens[3:]
	}
	var commands [][]lexer.Token
	depth, start := 0, 0
	for i := 0; i <= len(tokens); i++ {
		switch {
		case i == len(tokens), depth == 0 && tokens[i].MatchOperatorValue(","):
			command := tokens[start:i]
			if len(command) > 1 && command[0].MatchOperatorValue("(") {
				command = command[1 : len(command)-1]
			}
			commands = append(commands, command)
			start = i + 1
		case tokens[i].MatchOperatorValue("("):
			depth++
		case tokens[i].MatchOperatorValue(")"):
			depth--
		}
	}
	return commands
}

func startsWith(tokens []lexer.Token, word string) bool {
	return len(tokens) > 0 && tokens[0].MatchIdentifierValue(word)
}

// filledTable names the table that a CREATE creates and fills. table is empty
// when the text writes the name with an escape.
type filledTable struct {
	database, table string
}

// readFilledTable reads tokens as a CREATE TABLE ... AS SELECT, a CREATE TABLE
// ... CLONE AS or a CREATE MATERIALIZED VIEW ... POPULATE. ok is false for any
// other statement. CREATE OR REPLACE is one of them, because a second run
// replaces the table.
func readFilledTable(tokens []lexer.Token) (created filledTable, ok bool) {
	if !startsWith(tokens, "CREATE") {
		return filledTable{}, false
	}
	rest := tokens[1:]
	if startsWith(rest, "TEMPORARY") {
		rest = rest[1:]
	}
	fills := false
	switch {
	case startsWith(rest, "TABLE"):
		rest = rest[1:]
		fills = topLevel(rest, "SELECT") > 0 || topLevel(rest, "CLONE") > 0 || topLevel(rest, "WITH") > 0 || selectsInParentheses(rest)
	case startsWith(rest, "MATERIALIZED") && startsWith(rest[1:], "VIEW"):
		rest = rest[2:]
		fills = topLevel(rest, "POPULATE") > 0
	}
	if !fills {
		return filledTable{}, false
	}
	if startsWith(rest, "IF") && len(rest) > 3 {
		rest = rest[3:]
	}
	created.database, created.table, _ = tableName(rest)
	return created, true
}

// selectsInParentheses reports an AS (SELECT ...).
func selectsInParentheses(tokens []lexer.Token) bool {
	as := topLevel(tokens, "AS")
	return as > 0 && len(tokens) > as+2 && tokens[as+1].MatchOperatorValue("(") &&
		(startsWith(tokens[as+2:], "SELECT") || startsWith(tokens[as+2:], "WITH"))
}
