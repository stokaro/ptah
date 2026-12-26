// Package chengine splits the storage clause of a ClickHouse table, the text
// after `ENGINE =`, into the engine and the clauses that follow it. A table
// states its storage in system.tables.engine_full, and a materialized view
// states the storage of the table it keeps its rows in the same way, in its
// CREATE statement. The reader splits what the server stored ([Stored]) and
// the SQL source what an author wrote ([Written]).
package chengine

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Clauses is one storage clause, split into the engine with its arguments and
// the body of each clause after it. A clause the text does not hold is empty.
type Clauses struct {
	Engine      string
	PartitionBy string
	PrimaryKey  string
	OrderBy     string
	SampleBy    string
	TTL         string
	Settings    string
}

// clause is one clause header: the words that introduce it and where its body
// goes.
type clause struct {
	words  []string
	assign func(*Clauses, string)
}

// clauses is the order the server writes the clauses in.
//
// Measured on ClickHouse 26.7.5.10, a table declaring all six reports
//
//	MergeTree PARTITION BY toYYYYMM(d) PRIMARY KEY (id) ORDER BY (id, s)
//	SAMPLE BY id TTL d + toIntervalDay(30) SETTINGS index_granularity = 4096
//
// and measured on 26.12 and 24.10, the stored statement of a materialized view
// writes them in the same order.
var clauses = []clause{
	{words: []string{"PARTITION", "BY"}, assign: func(c *Clauses, body string) { c.PartitionBy = body }},
	{words: []string{"PRIMARY", "KEY"}, assign: func(c *Clauses, body string) { c.PrimaryKey = body }},
	{words: []string{"ORDER", "BY"}, assign: func(c *Clauses, body string) { c.OrderBy = body }},
	{words: []string{"SAMPLE", "BY"}, assign: func(c *Clauses, body string) { c.SampleBy = body }},
	{words: []string{"TTL"}, assign: func(c *Clauses, body string) { c.TTL = body }},
	{words: []string{"SETTINGS"}, assign: func(c *Clauses, body string) { c.Settings = body }},
}

// The positions of the clauses [Written] treats on their own.
const (
	ttlClause      = 4
	settingsClause = 5
)

// Stored splits a storage clause as the server writes it.
//
// It reads tokens rather than searching for keywords in the text, because a
// clause keyword is also a legal column name and the two are only told apart by
// where they stand. Measured on ClickHouse 26.7.5.10:
//
//	CREATE TABLE t (id Int64, settings Int64) ENGINE = MergeTree ORDER BY settings
//	-> engine_full: MergeTree ORDER BY settings SETTINGS index_granularity = 8192
//
// A search for `SETTINGS` finds the column, and a description then replays
// `SETTINGS SETTINGS index_granularity = 8192`, which no server accepts. With
// `PARTITION BY settings ORDER BY id` the search stops at the column, and the
// settings clause comes back empty (stokaro/ptah#2198).
//
// What separates the two is that a clause keyword never stands where an operand
// is expected. `ORDER BY` is followed by an expression, so the identifier right
// after it is a column however it is spelled; the next word that is *not* part
// of that expression opens the next clause. A word operator expects an operand
// as a sign does ([operandWords]): `TTL d DELETE WHERE settings = 1` compares a
// column. Nesting is tracked for the same reason: `toYYYYMM(ttl)` holds no
// clause.
//
// The server writes the clauses in one order, so a clause is only looked for
// once the ones before it have been passed, and a word that could open an
// earlier clause cannot reopen it from inside a later one.
func Stored(text string) Clauses {
	result, _ := split(text, func(tokens []lexer.Token, open int) (int, int) {
		return matchClause(tokens, func(index int) bool { return index > open })
	}, nil)
	return result
}

// operandWords are the words of an expression or a TTL rule that expect an
// operand after them, as an operator sign does.
var operandWords = []string{
	"AND", "OR", "LIKE", "ILIKE", "REGEXP", "IN", "BETWEEN", "DIV", "MOD", "FROM", "AS",
	"WHERE", "BY", "SET", "WHEN", "THEN", "ELSE",
}

// followingWords are the other words that may follow an operand and belong to
// the clause it stands in: the order of a key, the rest of a comparison, the
// unit of an interval and what a TTL rule does.
var followingWords = append([]string{
	"ASC", "ASCENDING", "DESC", "DESCENDING", "NULLS", "FIRST", "LAST", "COLLATE",
	"NOT", "GLOBAL", "IS", "NULL", "DISTINCT", "END",
	"DELETE", "GROUP", "RECOMPRESS", "CODEC", "TO", "DISK", "VOLUME", "IF", "EXISTS",
}, intervalUnits...)

// intervalUnits are the units an interval is written in.
var intervalUnits = []string{
	"NANOSECOND", "NANOSECONDS", "MICROSECOND", "MICROSECONDS", "MILLISECOND", "MILLISECONDS",
	"SECOND", "SECONDS", "MINUTE", "MINUTES", "HOUR", "HOURS", "DAY", "DAYS", "WEEK", "WEEKS",
	"MONTH", "MONTHS", "QUARTER", "QUARTERS", "YEAR", "YEARS",
}

// literalWords are the words a string follows directly.
var literalWords = []string{"DATE", "TIMESTAMP", "INTERVAL", "COLLATE", "DISK", "VOLUME", "EXISTS"}

func isWord(token lexer.Token, words []string) bool {
	return slices.ContainsFunc(words, token.MatchIdentifierValue)
}

// opensOperand reports whether the word tokens begin with, where an operand is
// expected, stands in front of the operand rather than being it: NOT, CASE and
// INTERVAL. The last two are also legal column names, so CASE needs a WHEN
// after it, and INTERVAL a value: a word that is no unit and opens no clause.
func opensOperand(tokens []lexer.Token) bool {
	switch first := tokens[0]; {
	case first.MatchIdentifierValue("NOT"):
		return true
	case first.MatchIdentifierValue("CASE"):
		return slices.ContainsFunc(tokens[1:], func(token lexer.Token) bool { return token.MatchIdentifierValue("WHEN") })
	case first.MatchIdentifierValue("INTERVAL"):
		if len(tokens) > 2 && isWord(tokens[2], intervalUnits) {
			return true
		}
		clause, _ := matchClause(tokens[1:], func(int) bool { return true })
		return len(tokens) > 1 && clause < 0
	}
	return false
}

// ErrWritten reports a storage clause [Written] cannot split.
var ErrWritten = errors.New("ClickHouse storage clause")

// Written splits a storage clause as an author writes it. Text that is no part
// of the clause, a clause without a body and an engine that is more than a
// name with arguments are errors that wrap [ErrWritten], so nothing an author
// wrote is left out in silence. That includes a second operand where the
// expression has ended, as in `ORDER BY id REFRESH EVERY 1 HOUR`, and a
// parenthesis without its pair.
//
// The author may write the clauses before SETTINGS in any order, each once,
// and nothing but settings after SETTINGS: measured on 26.12 and 24.10,
// `ORDER BY (c, d) PRIMARY KEY c PARTITION BY toYYYYMM(d) TTL ...` is stored
// with its clauses in the server's order, and `SETTINGS index_granularity =
// 4096 ORDER BY c` is a syntax error. So a clause written twice or after
// SETTINGS is no part of the storage, and neither are the clauses a statement
// can hold after it: a comment, a definer, TO, POPULATE and EMPTY.
//
// Clauses come back in the spelling of the author, without line comments, and
// an engine with an empty argument list comes back as the server stores it,
// without the parentheses.
func Written(text string) (Clauses, error) {
	var seen [settingsClause + 1]bool
	written, rest := split(text, func(tokens []lexer.Token, open int) (int, int) {
		if open == settingsClause {
			return -1, 0
		}
		index, consumed := matchClause(tokens, func(index int) bool { return !seen[index] })
		if index >= 0 {
			seen[index] = true
		}
		return index, consumed
	}, afterStorage)
	if rest != "" {
		return Clauses{}, fmt.Errorf("%w: %q does not belong after it: state each clause once, SETTINGS last, and nothing else", ErrWritten, rest)
	}
	engine, err := writtenEngine(written.Engine)
	if err != nil {
		return Clauses{}, err
	}
	written.Engine = engine
	bodies := []string{written.PartitionBy, written.PrimaryKey, written.OrderBy, written.SampleBy, written.TTL, written.Settings}
	for index, stated := range seen {
		if stated && bodies[index] == "" {
			return Clauses{}, fmt.Errorf("%w: %s states nothing", ErrWritten, strings.Join(clauses[index].words, " "))
		}
	}
	return written, nil
}

// writtenEngine checks that text is an engine's name, alone or with one list
// of arguments, and drops a list that is empty.
func writtenEngine(text string) (string, error) {
	tokens := Tokens(text)
	if len(tokens) == 0 || tokens[0].Type != lexer.TokenIdentifier {
		return "", fmt.Errorf("%w: it names no engine", ErrWritten)
	}
	if len(tokens) == 1 {
		return text, nil
	}
	depth := 0
	if !tokens[1].MatchOperatorValue("(") {
		return "", fmt.Errorf("%w: %q is not an engine and its arguments", ErrWritten, text)
	}
	for i, token := range tokens[1:] {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		}
		if last := i == len(tokens)-2; depth == 0 != last {
			return "", fmt.Errorf("%w: %q is not an engine and its arguments", ErrWritten, text)
		}
	}
	if len(tokens) == 3 {
		return tokens[0].Value, nil
	}
	return text, nil
}

// afterStorage reports whether tokens, which stand where an operand has
// ended, open something that follows a storage clause rather than belong to the
// clause open: a clause that is stated already or that stands after SETTINGS,
// another clause of the statement, or text no clause takes. TO inside a TTL
// rule names the disk or volume the rule moves rows to.
func afterStorage(tokens []lexer.Token, open int) bool {
	if index, _ := matchClause(tokens, func(int) bool { return true }); index >= 0 {
		return true
	}
	next := func(match func(lexer.Token) bool) bool { return len(tokens) > 1 && match(tokens[1]) }
	switch first := tokens[0]; {
	case first.MatchIdentifierValue("POPULATE"), first.MatchIdentifierValue("EMPTY"):
		return true
	case first.MatchIdentifierValue("TO"):
		return open != ttlClause
	case first.MatchIdentifierValue("COMMENT"):
		return next(func(token lexer.Token) bool { return token.Type == lexer.TokenString })
	}
	return opensSecurity(tokens)
}

// opensSecurity reports whether tokens, which stand where an operand has ended,
// open the clause that says whose rights a view runs with: `DEFINER [=]
// <account>` or `SQL SECURITY <mode>`.
func opensSecurity(tokens []lexer.Token) bool {
	if len(tokens) < 2 {
		return false
	}
	following := tokens[1]
	switch first := tokens[0]; {
	case first.MatchIdentifierValue("DEFINER"):
		return following.MatchOperatorValue("=") || following.Type == lexer.TokenIdentifier || following.Type == lexer.TokenString
	case first.MatchIdentifierValue("SQL"):
		return following.MatchIdentifierValue("SECURITY")
	}
	return false
}

// Security returns the position of the token that opens the clause that says
// whose rights a view runs with, among tokens, which are those of the view's
// CREATE statement or of a part of it. It returns -1 for a statement without
// the clause, which is one that reaches the AS in front of the query first.
//
// A column, a table and a view may be called definer, sql and as, and the
// server stores such a name without quotes: `ENGINE = MergeTree ORDER BY
// definer DEFINER = bob`. So a word opens the clause, or the query, only where
// an operand has ended, as a clause of the storage does ([Stored]), and only
// where no dot follows it.
func Security(tokens []lexer.Token) int {
	var parentheses nesting
	operandExpected := false
	for i, token := range tokens {
		if token.Type == lexer.TokenOperator {
			operandExpected = !parentheses.read(token)
			continue
		}
		if operandExpected {
			operandExpected = opensOperand(tokens[i:])
			continue
		}
		operandExpected = isWord(token, operandWords)
		if parentheses.depth != 0 || i+1 < len(tokens) && tokens[i+1].MatchOperatorValue(".") {
			continue
		}
		if token.MatchIdentifierValue("AS") {
			return -1
		}
		if opensSecurity(tokens[i:]) {
			return i
		}
	}
	return -1
}

// strayOperand reports whether token is an operand that follows previous, the
// end of another one, with nothing between them that joins the two. A token
// written against the one before it, such as the index of a tuple in `t.1`, is
// part of it.
func strayOperand(previous, token lexer.Token) bool {
	switch {
	case token.Start == previous.End:
		return false
	case token.Type == lexer.TokenString:
		return !isWord(previous, literalWords)
	}
	return !isWord(token, operandWords) && !isWord(token, followingWords)
}

// nesting counts the parentheses and brackets open at a token, and holds where
// the outermost one opened. depth is negative past one without its pair.
type nesting struct {
	depth, opened int
}

// read follows an operator token, and reports whether it closes a parenthesis
// or a bracket.
func (n *nesting) read(token lexer.Token) bool {
	switch token.Value {
	case "(", "[":
		if n.depth == 0 {
			n.opened = token.Start
		}
		n.depth++
	case ")", "]":
		n.depth--
		return true
	}
	return false
}

// split reads text as an engine and the clauses open finds, up to the token
// ends reports the end of the storage at. open is handed the tokens from a
// place a clause can start at and the position of the clause being read, -1
// for the engine, and returns the position of the clause the tokens open and
// how many tokens its header takes, or -1. ends may be nil, for text the server
// stored, which is taken to hold nothing but the storage. Otherwise the storage
// also ends at an operand no operator joins to the one before it, and at a
// parenthesis without its pair.
func split(text string, open func(tokens []lexer.Token, current int) (int, int), ends func(tokens []lexer.Token, current int) bool) (Clauses, string) {
	tokens := Tokens(text)
	var out Clauses
	current, bodyStart := -1, 0
	closeCurrent := func(end int) {
		body := sourceText(text[bodyStart:end])
		if current < 0 {
			out.Engine = body
			return
		}
		clauses[current].assign(&out, body)
	}
	var parentheses nesting
	operandExpected := true
	for i := 0; i < len(tokens); i++ {
		token := tokens[i]
		if token.Type == lexer.TokenOperator {
			// A closing parenthesis or bracket ends an operand; every other
			// operator, including the comma between key expressions, opens one.
			// `ORDER BY a[1] TTL d + toIntervalDay(1)` has a TTL.
			operandExpected = !parentheses.read(token)
			if parentheses.depth < 0 && ends != nil {
				closeCurrent(token.Start)
				return out, strings.TrimSpace(text[token.Start:])
			}
			continue
		}
		if parentheses.depth == 0 && !operandExpected {
			if index, consumed := open(tokens[i:], current); index >= 0 {
				closeCurrent(token.Start)
				current, bodyStart = index, tokens[i+consumed-1].End
				i += consumed - 1
				operandExpected = true
				continue
			}
			if ends != nil && (ends(tokens[i:], current) || strayOperand(tokens[i-1], token)) {
				closeCurrent(token.Start)
				return out, strings.TrimSpace(text[token.Start:])
			}
		}
		if operandExpected {
			operandExpected = opensOperand(tokens[i:])
			continue
		}
		operandExpected = isWord(token, operandWords)
	}
	closeCurrent(len(text))
	if parentheses.depth > 0 && ends != nil {
		return out, strings.TrimSpace(text[parentheses.opened:])
	}
	return out, ""
}

// matchClause returns the position of the clause tokens open, of those allowed
// accepts, and how many tokens its header takes, or -1.
func matchClause(tokens []lexer.Token, allowed func(index int) bool) (index, consumed int) {
	for index, candidate := range clauses {
		if !allowed(index) || len(tokens) < len(candidate.words) {
			continue
		}
		matched := true
		for offset, word := range candidate.words {
			matched = matched && tokens[offset].MatchIdentifierValue(word)
		}
		if matched {
			return index, len(candidate.words)
		}
	}
	return -1, 0
}

// sourceText is text without the space around it and the line comments inside
// it ([lexer.SourceText]): a clause written back as `ORDER BY c -- key` would
// comment out what follows it.
func sourceText(text string) string {
	lex := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.ClickHouse))
	var tokens []lexer.Token
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		tokens = append(tokens, token)
	}
	return lexer.SourceText(tokens)
}

// engines are the table engines of 24.10 and 26.12, as system.table_engines
// lists them on both lines.
var engines = strings.Fields(`
AggregatingMergeTree Alias ArrowFlight AzureBlobStorage AzureQueue BigQuery Buffer COSN CoalescingMergeTree
CollapsingMergeTree DeltaLake DeltaLakeAzure DeltaLakeLocal DeltaLakeS3 Dictionary Distributed Elasticsearch
EmbeddedRocksDB Executable ExecutablePool ExternalDistributed File FileLog FuzzJSON FuzzQuery GCS GenerateRandom
GraphiteMergeTree HDFS Hive Hudi Iceberg IcebergAzure IcebergHDFS IcebergLocal IcebergS3 JDBC Join Kafka KeeperMap
LiveView Log Loop MSSQL MaterializedPostgreSQL MaterializedView Memory Merge MergeTree MongoDB MySQL NATS Null ODBC OSS
Obfuscate Oracle Paimon PaimonAzure PaimonHDFS PaimonLocal PaimonS3 PostgreSQL Pulsar QueryRunner RabbitMQ Redis Remote
RemoteSecure ReplacingMergeTree ReplicatedAggregatingMergeTree ReplicatedCoalescingMergeTree
ReplicatedCollapsingMergeTree ReplicatedGraphiteMergeTree ReplicatedMergeTree ReplicatedReplacingMergeTree
ReplicatedSummingMergeTree ReplicatedVersionedCollapsingMergeTree S3 S3Queue SQLite Set StripeLog SummingMergeTree
TimeSeries TinyLog URL VersionedCollapsingMergeTree View WindowView YTsaurus
`)

// IsEngine reports the name of a table engine of ClickHouse, in any letter case.
// Memory, Merge and S3 are engines of MySQL or MariaDB as well.
func IsEngine(name string) bool {
	return slices.ContainsFunc(engines, func(engine string) bool { return strings.EqualFold(engine, name) })
}

// Tokens lexes ClickHouse SQL, dropping the tokens that carry no structure.
//
// The options are ClickHouse's: it doubles a quote to escape it inside a
// literal and also honors a backslash escape, so a settings value holding a
// quote does not run the lexer into the rest of the statement.
func Tokens(text string) []lexer.Token {
	lex := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.ClickHouse))

	var tokens []lexer.Token
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return tokens
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		}
		tokens = append(tokens, token)
	}
}
