package lintscan

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlserverbatch"
)

// Carried is what a statement runs beside its own words: the statements an
// anonymous block holds, the one an EXPLAIN ANALYZE explains, the text of an
// EXECUTE IMMEDIATE. The server runs them as part of the migration, unlike the
// body of a routine, which it stores.
type Carried struct {
	// Statements are the SQL statements the carrier runs, in the order it
	// writes them, whether or not a condition lets each run. The branches of
	// each are numbered from 1; [Carried.Within] numbers them in a file.
	Statements []CarriedStatement
	// Unread says what of the carrier the reader does not read, as the end of a
	// sentence about it, and is empty where it read all.
	Unread string
	// Expressions are the words of the conditions, assignments and calls the
	// carrier evaluates outside its statements. A function one of them calls
	// may run any statement.
	Expressions []string
}

// CarriedStatement is one SQL statement of a [Carried].
type CarriedStatement struct {
	// Statement is the statement. Its Line counts from the first line of the
	// carrier, and its Start and End are not set: a body may be one token of
	// the file, and it may write a statement with quotes the server undoes.
	lintext.Statement
	// Partial marks a statement the carrier builds when it runs. Statement
	// holds the text its literals spell, with an underscore for each other
	// part, as in `DROP TABLE _` for `EXECUTE 'DROP TABLE ' || name`.
	Partial bool
}

// The reasons of [Carried.Unread].
const (
	unreadDynamicSQL   = "runs SQL it builds when it runs"
	unreadLanguage     = "is written in "
	unreadLinkedServer = "runs SQL on a linked server"
)

// builtText is the [lintext.Statement.Text] of a statement an EXEC builds. No
// name in it is known for certain, so one number serves every such EXEC.
const builtText = -1

// Within returns the statements as they stand in a statement of a file, whose
// branches host holds: inside those branches, with their own numbered above
// last. It returns the highest number it gave, or last where it gave none.
func (c Carried) Within(host []lintext.Branch, last int) ([]CarriedStatement, int) {
	placed := slices.Clone(c.Statements)
	highest := last
	for i := range placed {
		branches := slices.Clone(host)
		for _, branch := range placed[i].Branches {
			branch.ID += last
			highest = max(highest, branch.ID)
			branches = append(branches, branch)
		}
		placed[i].Branches = branches
	}
	return placed, highest
}

// Carries reads what statement runs beside its own words, where it is one of
// the carriers of the mode's dialect ([descriptor.StatementForms.Carriers]), a
// DO block, or an EXEC of T-SQL text. ok is false for any other statement.
//
// A DO block in another language than PL/pgSQL holds no statements and is
// unread.
func (m Mode) Carries(statement lintext.Statement) (carried Carried, ok bool) {
	if len(statement.Words) == 0 {
		return Carried{}, false
	}
	text := statement.SQL
	if statement.Runs != "" {
		text = statement.Runs
	}
	switch first := statement.Words[0]; {
	case first == "DO":
		return m.doBlock(text)
	case m.transactSQL:
		return m.executed(text, statement.Database)
	case !m.mayCarry(statement.Words):
		return Carried{}, false
	}
	reader := newBlockReader(m, text, blockPlace{line: 1, spelled: true})
	if !reader.carrier() {
		return Carried{}, false
	}
	return reader.carried, true
}

// mayCarry is the cheap test that keeps the second scan off a statement that
// is no carrier.
func (m Mode) mayCarry(words []string) bool {
	switch words[0] {
	case "EXPLAIN", "DESCRIBE", "DESC", "ANALYZE", "PREPARE", "EXECUTE", "SET":
		return len(m.carriers) > 0
	case "BEGIN", "DECLARE", "IF", "CASE", "LOOP", "WHILE", "REPEAT", "FOR", "<":
		return m.hasCarrier(descriptor.CarrierCompound) || m.hasCarrier(descriptor.CarrierPLSQLBlock)
	}
	return m.hasCarrier(descriptor.CarrierParallelWith) && slices.Contains(words, "PARALLEL")
}

func (m Mode) hasCarrier(carrier string) bool {
	return slices.Contains(m.carriers, carrier)
}

// doBlock reads text, a statement that opens with DO.
func (m Mode) doBlock(text string) (Carried, bool) {
	if m.doLanguage == "" {
		return Carried{}, false
	}
	literal, language, ok := m.doBody(text)
	if !ok {
		return Carried{}, false
	}
	if language != descriptor.DoBlocksPLpgSQL {
		return Carried{Unread: unreadLanguage + language}, true
	}
	body, ok := lexer.StringValue(literal.text, m.lexical)
	if !ok {
		return Carried{}, false
	}
	// A line of the body is a line of the statement where the literal spells
	// a line end as itself. An escape string may spell one as \n.
	spelled := strings.HasPrefix(literal.text, "$") || strings.HasPrefix(literal.text, "'")
	reader := newBlockReader(m, body, blockPlace{line: literal.line, spelled: spelled})
	reader.body(plpgsql)
	return reader.carried, true
}

// doBody returns the literal that holds the body of the DO block text, and the
// language of the body in lower case. The clauses stand in either order.
func (m Mode) doBody(text string) (literal lintToken, language string, ok bool) {
	language = m.doLanguage
	tokens := codeTokens(scanSQL(text, m))
	for i, token := range tokens {
		switch {
		case i > 0 && isWord(tokens[i-1], "LANGUAGE"):
			language = m.languageName(token)
		case token.kind == tokString && !ok:
			literal, ok = token, true
		}
	}
	return literal, language, ok
}

// languageName is the language a LANGUAGE clause names, as a word, a quoted
// name or a string.
func (m Mode) languageName(token lintToken) string {
	name := strings.Trim(token.text, `"`)
	if token.kind == tokString {
		name, _ = lexer.StringValue(token.text, m.lexical)
	}
	return strings.ToLower(name)
}

// executed reads an EXEC of T-SQL text the statement does not write whole. An
// EXEC of string literals alone is no carrier: [Split] cuts the statements the
// literals hold as statements of the file. database is the one the statement
// itself runs in, as [lintext.Statement.Database]: only sp_executesql names
// another, and its argument is never built in the EXEC.
func (m Mode) executed(text, database string) (Carried, bool) {
	if lookupBatch(text) {
		return Carried{}, false
	}
	known, ok := sqlserverbatch.ExecUnread(text)
	if !ok {
		return Carried{}, false
	}
	if known == "" {
		return Carried{Unread: unreadLinkedServer}, true
	}
	carried := Carried{Unread: unreadDynamicSQL}
	if UnknownName(known) {
		return carried, true
	}
	for _, stmt := range splitTransactSQL(known, m) {
		stmt.Start, stmt.End, stmt.Line = 0, 0, 1
		stmt.Text, stmt.Database = builtText, cmp.Or(stmt.Database, database)
		carried.Statements = append(carried.Statements, CarriedStatement{Statement: stmt, Partial: true})
	}
	return carried, true
}

// codeTokens returns tokens without white space, comments and the markers of
// executable comments.
func codeTokens(tokens []lintToken) []lintToken {
	return slices.DeleteFunc(slices.Clone(tokens), lintToken.trivia)
}

func isWord(token lintToken, word string) bool {
	return token.kind == tokWord && strings.EqualFold(token.text, word)
}

// carrier reads the text as one statement that carries others, and reports
// whether it is one.
func (r *blockReader) carrier() bool {
	switch {
	case r.wordAt(0, "PREPARE"):
		return r.prepared()
	case r.wordAt(0, "EXPLAIN"), r.wordAt(0, "DESCRIBE"), r.wordAt(0, "DESC"):
		return r.mode.hasCarrier(descriptor.CarrierExplainAnalyze) && r.explained()
	case r.wordAt(0, "ANALYZE"):
		return r.mode.hasCarrier(descriptor.CarrierAnalyze) && r.analyzed(1)
	case r.wordAt(0, "EXECUTE") && r.wordAt(1, "IMMEDIATE"):
		if !r.mode.hasCarrier(descriptor.CarrierExecuteImmediate) {
			return false
		}
		r.doubleQuoted = true
		r.dynamic(1, len(r.tokens))
		return true
	case r.wordAt(0, "SET") && r.wordAt(1, "STATEMENT"):
		return r.mode.hasCarrier(descriptor.CarrierSetStatement) && r.setFor()
	case r.opensPLSQLBlock():
		r.body(plsql)
		return true
	case r.opensCompound():
		grammar := psm
		if r.wordAt(0, "BEGIN") && !r.wordAt(1, "NOT") {
			grammar = plsql
		}
		r.body(grammar)
		return true
	default:
		return r.mode.hasCarrier(descriptor.CarrierParallelWith) && r.parallel()
	}
}

// prepared reads PREPARE name [(types)] AS statement and PREPARE name FROM
// text.
func (r *blockReader) prepared() bool {
	at := 2
	if closer := r.closing(at, len(r.tokens)); closer > 0 {
		at = closer + 1
	}
	switch {
	case r.wordAt(at, "AS") && r.mode.hasCarrier(descriptor.CarrierPrepareAs):
		r.static(at+1, len(r.tokens))
		return true
	case r.wordAt(at, "FROM") && r.mode.hasCarrier(descriptor.CarrierPrepareFrom):
		r.doubleQuoted = true
		r.dynamic(at, len(r.tokens))
		return true
	default:
		return false
	}
}

// explained reads EXPLAIN with ANALYZE among its options: written after it, or
// in the parentheses that follow it, where an option may be switched off.
func (r *blockReader) explained() bool {
	if closer := r.closing(1, len(r.tokens)); closer > 0 {
		return r.optionOn(2, closer, "ANALYZE") && r.analyzed(closer+1)
	}
	for at := 1; at < len(r.tokens) && !r.opensQuery(at); at++ {
		if r.wordAt(at, "ANALYZE") {
			return r.analyzed(at + 1)
		}
	}
	return false
}

// optionOn reports an option of the comma-separated list from the token at
// start to the one before end, unless its value switches it off.
func (r *blockReader) optionOn(start, end int, option string) bool {
	for at := start; at < end; at++ {
		if !r.wordAt(at, option) || at > start && !r.symbolAt(at-1, ",") {
			continue
		}
		value := ""
		if at+1 < end {
			value = strings.ToUpper(strings.Trim(r.tokens[at+1].text, `'"`))
		}
		return !slices.Contains([]string{"FALSE", "OFF", "0"}, value)
	}
	return false
}

// analyzed reads the statement an ANALYZE before the token at start runs,
// behind the options in front of it.
func (r *blockReader) analyzed(start int) bool {
	for at := start; at < len(r.tokens); at++ {
		if closer := r.closing(at, len(r.tokens)); closer > 0 && !r.opensQuery(at+1) {
			at = closer
			continue
		}
		if r.opensQuery(at) || r.symbolAt(at, "(") {
			r.static(at, len(r.tokens))
			return true
		}
	}
	return false
}

// opensQuery reports a word that starts a statement EXPLAIN and ANALYZE take.
func (r *blockReader) opensQuery(at int) bool {
	return at < len(r.tokens) && r.tokens[at].kind == tokWord && slices.Contains([]string{
		"SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "REPLACE", "WITH", "VALUES", "EXECUTE", "DECLARE", "CREATE",
		"REFRESH", "UPSERT", "ALTER", "DROP",
	}, r.tokens[at].upper())
}

// setFor reads SET STATEMENT variable = value, ... FOR statement.
func (r *blockReader) setFor() bool {
	for at := 2; at < len(r.tokens); at++ {
		if closer := r.closing(at, len(r.tokens)); closer > 0 {
			at = closer
			continue
		}
		if r.wordAt(at, "FOR") {
			r.static(at+1, len(r.tokens))
			return true
		}
	}
	return false
}

// parallel reads the statements after each PARALLEL WITH. The first stands at
// the start of the text, so a rule reads it from the words of the whole.
func (r *blockReader) parallel() bool {
	start := -1
	for at := range r.tokens {
		if !r.wordAt(at, "PARALLEL") || !r.wordAt(at+1, "WITH") {
			continue
		}
		if start >= 0 {
			r.static(start, at)
		}
		start = at + 2
	}
	if start < 0 {
		return false
	}
	r.static(start, len(r.tokens))
	return true
}

// opensPLSQLBlock reports text that opens as an anonymous PL/SQL block does.
func (r *blockReader) opensPLSQLBlock() bool {
	if !r.mode.hasCarrier(descriptor.CarrierPLSQLBlock) {
		return false
	}
	return r.wordAt(0, "DECLARE") || r.symbolAt(0, "<<") || r.wordAt(0, "BEGIN") && !r.opensTransaction()
}

// opensCompound reports text that opens as a compound statement does outside a
// routine: BEGIN NOT ATOMIC, or an IF, a CASE or a loop. A BEGIN that opens no
// transaction and says nothing of ATOMIC is the PL/SQL block MariaDB reads
// under sql_mode ORACLE.
func (r *blockReader) opensCompound() bool {
	if !r.mode.hasCarrier(descriptor.CarrierCompound) {
		return false
	}
	return r.wordAt(0, "BEGIN") && !r.opensTransaction() || len(r.tokens) > 0 && r.tokens[0].kind == tokWord &&
		slices.Contains([]string{"IF", "CASE", "LOOP", "WHILE", "REPEAT", "FOR"}, r.tokens[0].upper())
}

// opensTransaction reports a BEGIN that opens a transaction, as BEGIN; and
// BEGIN TRANSACTION do in every dialect that has them.
func (r *blockReader) opensTransaction() bool {
	return len(r.tokens) == 1 || r.tokens[1].kind == tokWord && slices.Contains([]string{
		"TRANSACTION", "TRAN", "WORK", "ISOLATION", "READ", "DEFERRABLE", "DEFERRED", "IMMEDIATE", "EXCLUSIVE", "CONCURRENT",
		"DISTRIBUTED", "PRIORITY", "TRY",
	}, r.tokens[1].upper())
}
