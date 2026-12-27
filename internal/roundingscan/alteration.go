package roundingscan

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlserverbatch"
	"ptah.run/internal/storedtype"
	"ptah.run/internal/tableref"
)

// conversions lists the column type conversions statement makes, in source
// order. An ALTER TABLE is read one operation at a time ([alteration]): an
// operation that converts no column's type, such as ClickHouse's MODIFY TTL or
// MODIFY ORDER BY, or PostgreSQL's ALTER COLUMN ... DROP IDENTITY, contributes
// nothing, and the type of one that converts a column is read by the
// dialect's parser from the longest part of it the parser reads
// ([typeClause.read]). The parser is not given the whole statement: it reads
// some operations it has no form for as a conversion, such as ClickHouse's
// MODIFY ORDER BY (a, b) as the column ORDER converted to BY(a, b), and stops
// at others. An operation that converts a type the parser cannot read is
// refused with an error: what it converts cannot be told. Any other statement
// is read by the parser whole, which lists the conversions of an ALTER TABLE
// it reads and none for another statement.
func conversions(dialect, statement string) ([]parser.ColumnTypeChange, error) {
	altered, ok := readAlteration(dialect, statement)
	if !ok {
		return parser.ReadColumnTypeChanges(statement, parser.WithDialect(dialect))
	}
	var read []parser.ColumnTypeChange
	for _, operation := range altered.operations {
		if keyword(operation, 0) == "" {
			return nil, fmt.Errorf("an ALTER TABLE operation must start with a keyword")
		}
		clause, converts := readTypeClause(dialect, operation)
		if !converts {
			continue
		}
		conversion, err := clause.read(dialect, statement, altered.table)
		if err != nil {
			return nil, fmt.Errorf("it changes the type of column %s in a form this build cannot read: %w",
				clause.column.Value, err)
		}
		read = append(read, conversion)
	}
	return read, nil
}

// alteration is an ALTER TABLE statement as its tokens divide it: the table
// it names, as written, and its operations, each the tokens between two commas
// outside parentheses.
type alteration struct {
	table      string
	operations [][]lexer.Token
}

// readAlteration divides an ALTER [ONLINE | IGNORE] TABLE [IF EXISTS] [ONLY]
// name [ON CLUSTER cluster] [WAIT n | NOWAIT] statement into its operations.
// It reports false for any other statement, and for one whose table name it
// cannot read. WAIT and NOWAIT are MariaDB's lock timeout, which no other
// engine's operation begins with.
func readAlteration(dialect, statement string) (alteration, bool) {
	tokens := words(dialect, statement)
	i := 1
	if keyword(tokens, 0) != "alter" {
		return alteration{}, false
	}
	if word := keyword(tokens, i); word == "online" || word == "ignore" {
		i++
	}
	if keyword(tokens, i) != "table" {
		return alteration{}, false
	}
	i++
	if keyword(tokens, i) == "if" && keyword(tokens, i+1) == "exists" {
		i += 2
	}
	if keyword(tokens, i) == "only" {
		i++
	}
	start := i
	if i = nameEnd(dialect, tokens, i); i == start {
		return alteration{}, false
	}
	table := statement[tokens[start].Start:tokens[i-1].End]
	if operator(tokens, i, "*") {
		i++
	}
	if keyword(tokens, i) == "on" && keyword(tokens, i+1) == "cluster" {
		i += 3
	}
	switch {
	case keyword(tokens, i) == "nowait":
		i++
	case keyword(tokens, i) == "wait" && numberEnd(tokens, i+1) > i+1:
		i = numberEnd(tokens, i+1)
	}
	return alteration{table: table, operations: splitOperations(tokens[min(i, len(tokens)):])}, true
}

// splitOperations divides tokens at each comma outside parentheses and
// brackets.
func splitOperations(tokens []lexer.Token) [][]lexer.Token {
	var operations [][]lexer.Token
	depth, start := 0, 0
	for i, token := range tokens {
		if token.Type != lexer.TokenOperator {
			continue
		}
		switch token.Value {
		case "(", "[":
			depth++
		case ")", "]":
			depth--
		case ",":
			if depth == 0 {
				operations = append(operations, unwrapOperation(tokens[start:i]))
				start = i + 1
			}
		}
	}
	if start < len(tokens) {
		operations = append(operations, unwrapOperation(tokens[start:]))
	}
	return operations
}

// addedColumn is the column an ADD [COLUMN] [IF NOT EXISTS] name operation
// adds, read by the dialect's quoting, and how: only if missing where IF NOT
// EXISTS is written, which leaves a column the table holds as it is. It is
// [notCreated] for any other operation, such as ADD CONSTRAINT or ADD INDEX.
func addedColumn(dialect string, operation []lexer.Token) (string, creation) {
	if keyword(operation, 0) != "add" {
		return "", notCreated
	}
	i := 1
	written := keyword(operation, i) == "column"
	if written {
		i++
	}
	how := createdAlways
	if ifNotExists(operation, i) {
		how, i = createdIfMissing, i+3
	}
	if !written && slices.Contains(addedObjects, keyword(operation, i)) || !isName(dialect, operation, i) {
		return "", notCreated
	}
	column, named := storedtype.TokenName(dialect, operation[i])
	if !named {
		return "", notCreated
	}
	return column, how
}

// ifNotExists reports whether IF NOT EXISTS begins at i.
func ifNotExists(tokens []lexer.Token, i int) bool {
	return keyword(tokens, i) == "if" && keyword(tokens, i+1) == "not" && keyword(tokens, i+2) == "exists"
}

// addedObjects are the words that follow ADD where the operation adds
// something other than a column.
var addedObjects = []string{
	"constraint", "index", "key", "primary", "unique", "foreign", "check", "fulltext", "spatial", "partition",
	"projection", "statistics", "period", "system", "exclude",
}

// domainClauses are the words that end the type of a CREATE DOMAIN.
var domainClauses = []string{"collate", "default", "constraint", "not", "null", "check"}

// createdDomain reads statement as CREATE DOMAIN: the domain's name, with the
// schema where the statement writes one, and its base type as written.
func createdDomain(dialect, statement string) (tableref.Ref, string, bool) {
	tokens := words(dialect, statement)
	if keyword(tokens, 0) != "create" || keyword(tokens, 1) != "domain" {
		return tableref.Ref{}, "", false
	}
	end := nameEnd(dialect, tokens, 2)
	ref, placed := writtenTable(dialect, statementText(statement, tokens, 2, end))
	if end == 2 || !placed {
		return tableref.Ref{}, "", false
	}
	if keyword(tokens, end) == "as" {
		end++
	}
	start, depth := end, 0
	for ; end < len(tokens); end++ {
		switch {
		case operator(tokens, end, "(") || tokens[end].Value == "(":
			depth++
		case operator(tokens, end, ")") || tokens[end].Value == ")":
			depth--
		case depth == 0 && (slices.Contains(domainClauses, keyword(tokens, end)) || tokens[end].Value == ";"):
			return ref, statementText(statement, tokens, start, end), end > start
		}
	}
	return ref, statementText(statement, tokens, start, end), end > start
}

// statementText is the text of statement that tokens[from:to] span, and empty
// where they span none.
func statementText(statement string, tokens []lexer.Token, from, to int) string {
	if from >= to || to > len(tokens) {
		return ""
	}
	return statement[tokens[from].Start:tokens[to-1].End]
}

// createdTable is the table a CREATE [modifiers] TABLE [IF NOT EXISTS] name
// statement creates, as written, and how: only if missing where IF NOT EXISTS
// is written, which leaves a table the database holds as it is. It is
// [notCreated] for any other statement.
func createdTable(dialect, statement string) (string, creation) {
	tokens := words(dialect, statement)
	if keyword(tokens, 0) != "create" {
		return "", notCreated
	}
	i := 1
	for slices.Contains(tableModifiers, keyword(tokens, i)) {
		i++
	}
	if keyword(tokens, i) != "table" {
		return "", notCreated
	}
	i++
	how := createdAlways
	if ifNotExists(tokens, i) {
		how, i = createdIfMissing, i+3
	}
	start := i
	if i = nameEnd(dialect, tokens, i); i == start {
		return "", notCreated
	}
	return statement[tokens[start].Start:tokens[i-1].End], how
}

// tableModifiers are the words that may stand between CREATE and TABLE.
var tableModifiers = []string{"or", "replace", "temporary", "temp", "unlogged", "global", "local"}

// typeClauseForm is the form an operation that converts a column's type takes,
// which decides how its type is read again.
type typeClauseForm int

const (
	// typeClauseAlterType is ALTER [COLUMN] name [SET DATA] TYPE type.
	typeClauseAlterType typeClauseForm = iota
	// typeClauseAlterDefinition is SQL Server's ALTER COLUMN name type.
	typeClauseAlterDefinition
	// typeClauseModify is MODIFY [COLUMN] name type, and the MySQL family's
	// CHANGE [COLUMN] old new type, whose values are the old column's.
	typeClauseModify
)

// typeClause is an operation that converts the type of a column: the column,
// and the operation's tokens from the first of its type on.
type typeClause struct {
	form   typeClauseForm
	column lexer.Token
	typ    []lexer.Token
}

// readTypeClause reads operation as one that converts a column's type, in the
// forms the dialect's ALTER TABLE grammar has, and reports false for an
// operation that converts no type: one that sets a default, drops an identity,
// changes a codec or a TTL, or adds, drops or renames something.
func readTypeClause(dialect string, operation []lexer.Token) (typeClause, bool) {
	grammar := descriptor.AlterTableGrammar{}
	if described, found := platform.Lookup(dialect); found {
		grammar = described.Grammar.AlterTable
	}
	switch keyword(operation, 0) {
	case "alter":
		return alterTypeClause(dialect, grammar, operation)
	case "modify":
		return modifyTypeClause(dialect, grammar, operation)
	case "change":
		if grammar.Modify != descriptor.ModifyDefinition {
			return typeClause{}, false
		}
		i := 1
		if keyword(operation, i) == "column" {
			i++
		}
		if !isName(dialect, operation, i) || !isName(dialect, operation, i+1) || i+2 >= len(operation) {
			return typeClause{}, false
		}
		return typeClause{form: typeClauseModify, column: operation[i], typ: operation[i+2:]}, true
	default:
		return typeClause{}, false
	}
}

// alterTypeClause reads ALTER [COLUMN] name [SET DATA] TYPE type, and on a
// dialect whose ALTER COLUMN restates the definition, ALTER COLUMN name type.
func alterTypeClause(dialect string, grammar descriptor.AlterTableGrammar, operation []lexer.Token) (typeClause, bool) {
	i := 1
	written := keyword(operation, i) == "column"
	if written {
		i++
	}
	if !isName(dialect, operation, i) {
		return typeClause{}, false
	}
	column := operation[i]
	i++
	if grammar.AlterColumnDefinition {
		action := keyword(operation, i)
		if !written || action == "add" || action == "drop" || i >= len(operation) {
			return typeClause{}, false
		}
		return typeClause{form: typeClauseAlterDefinition, column: column, typ: operation[i:]}, true
	}
	if keyword(operation, i) == "set" && keyword(operation, i+1) == "data" {
		i += 2
	}
	if keyword(operation, i) != "type" || i+1 >= len(operation) {
		return typeClause{}, false
	}
	return typeClause{form: typeClauseAlterType, column: column, typ: operation[i+1:]}, true
}

// modifyTypeClause reads MODIFY [COLUMN] [IF EXISTS] name type. On a dialect
// whose MODIFY has another meaning, as ClickHouse's does, only MODIFY COLUMN
// names a column, and one followed by a word that sets something else, such as
// REMOVE, DEFAULT, CODEC or TTL, keeps the column's type.
func modifyTypeClause(dialect string, grammar descriptor.AlterTableGrammar, operation []lexer.Token) (typeClause, bool) {
	if grammar.Modify != descriptor.ModifyDefinition && grammar.Modify != descriptor.ModifyOther {
		return typeClause{}, false
	}
	i := 1
	written := keyword(operation, i) == "column"
	if written {
		i++
	}
	if keyword(operation, i) == "if" && keyword(operation, i+1) == "exists" {
		i += 2
	}
	if grammar.Modify == descriptor.ModifyOther && !written || !isName(dialect, operation, i) || i+1 >= len(operation) {
		return typeClause{}, false
	}
	if grammar.Modify == descriptor.ModifyOther && slices.Contains(keptTypeWords, keyword(operation, i+1)) {
		return typeClause{}, false
	}
	return typeClause{form: typeClauseModify, column: operation[i], typ: operation[i+1:]}, true
}

// keptTypeWords are the words that follow the column of a ClickHouse MODIFY
// COLUMN that changes something other than its type, such as its place with
// FIRST or AFTER.
var keptTypeWords = []string{
	"remove", "default", "materialized", "alias", "ephemeral", "codec", "ttl", "comment", "settings", "reset", "modify",
	"first", "after",
}

// read reads the type the clause converts its column to, as the dialect's
// parser reads it from the clause restated on table alone: the longest run of
// the clause's tokens, from the first of its type, that the parser reads and
// that the operation ends after or continues with a word that only follows a
// type ([endsType]). A column definition can carry clauses the parser has no
// form for, such as ClickHouse's TTL, MySQL's CHARACTER SET or SQL Server's
// WITH (ONLINE = ON); none of them is part of the type. A PostgreSQL array
// written with ARRAY or with a size, numeric(8,1) ARRAY or numeric(8,1)[3],
// is given to the parser as numeric(8,1)[], which the server stores for each
// ([typeText]). Where no such run reads, it returns the parser's error for the
// whole clause.
func (c typeClause) read(dialect, statement, table string) (parser.ColumnTypeChange, error) {
	head := "ALTER TABLE " + table + " MODIFY COLUMN " + c.column.Value + " "
	switch c.form {
	case typeClauseAlterType:
		head = "ALTER TABLE " + table + " ALTER COLUMN " + c.column.Value + " TYPE "
	case typeClauseAlterDefinition:
		head = "ALTER TABLE " + table + " ALTER COLUMN " + c.column.Value + " "
	}
	var whole error
	for end := len(c.typ); end > 0; end-- {
		if end < len(c.typ) && !endsType(c.typ, end) {
			continue
		}
		read, err := parser.ReadColumnTypeChanges(head+typeText(statement, c.typ[:end]), parser.WithDialect(dialect))
		if err == nil && len(read) == 1 {
			return read[0], nil
		}
		if end == len(c.typ) {
			whole = cmp.Or(err, fmt.Errorf("the parser reads %d conversions in it", len(read)))
		}
	}
	return parser.ColumnTypeChange{}, whole
}

// endsType reports whether the token at i begins what follows a type rather
// than continuing it: a word of [typeEnds], or WITH before an opening
// parenthesis, which begins SQL Server's index options where the WITH of
// timestamp with time zone continues a type.
func endsType(tokens []lexer.Token, i int) bool {
	return slices.Contains(typeEnds, keyword(tokens, i)) || keyword(tokens, i) == "with" && operator(tokens, i+1, "(")
}

// typeText is the text of tokens, a type as statement writes it, with each
// PostgreSQL array spelling read as the server stores it: ARRAY, where no
// parenthesis follows it, and a bracket pair holding a size, each as empty
// brackets. Measured on PostgreSQL 19, numeric(8,1) ARRAY, numeric(8,1)
// ARRAY[3] and numeric(8,1)[3] are each stored as numeric(8,1)[]. On an
// engine whose lexer reads brackets as a quoted name, a bracket is no
// operator, and the text is left as written.
func typeText(statement string, tokens []lexer.Token) string {
	var b strings.Builder
	for i := 0; i < len(tokens); i++ {
		switch {
		case keyword(tokens, i) == "array" && !operator(tokens, i+1, "("):
			b.WriteString("[]")
			if sized(tokens, i+1) {
				i += 3
			}
			continue
		case sized(tokens, i):
			b.WriteString("[]")
			i += 2
			continue
		}
		if i > 0 {
			b.WriteString(statement[tokens[i-1].End:tokens[i].Start])
		}
		b.WriteString(tokens[i].Value)
	}
	return b.String()
}

// sized reports whether a bracket pair holding a number begins at i.
func sized(tokens []lexer.Token, i int) bool {
	return operator(tokens, i, "[") && isNumber(tokens, i+1) && operator(tokens, i+2, "]")
}

// isNumber reports whether the token at i is an unsigned integer.
// numericLiteral is a number as MariaDB spells one: digits with a point, an
// exponent or both, or 0x and hexadecimal digits. MariaDB takes each after
// WAIT: measured on 12.3, WAIT 1.5, WAIT 0x5, WAIT 1e1 and WAIT .5 run the
// operations after them.
var numericLiteral = regexp.MustCompile(`^(?:(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][-+]?[0-9]+)?|0[xX][0-9a-fA-F]+)$`)

// numberEnd is the index past the longest numeric literal ([numericLiteral])
// that begins at i, and i where none does. The lexer reads 0x5 and .5 as two
// tokens, so the literal is read from tokens with nothing between them.
func numberEnd(tokens []lexer.Token, i int) int {
	end, text := i, ""
	for k := i; k < len(tokens) && (k == i || tokens[k].Start == tokens[k-1].End); k++ {
		text += tokens[k].Value
		if numericLiteral.MatchString(text) {
			end = k + 1
		}
	}
	return end
}

func isNumber(tokens []lexer.Token, i int) bool {
	return i < len(tokens) && tokens[i].Value != "" && strings.Trim(tokens[i].Value, "0123456789") == ""
}

// typeEnds are the words that can follow a column's type in a definition and
// never continue one. A word that can continue a type, such as WITH in
// timestamp with time zone, UNSIGNED or VARYING, is not one of them, so a type
// the parser reads only in part is not taken for the whole.
var typeEnds = []string{
	"null", "not", "default", "collate", "character", "charset", "using", "first", "after", "ttl", "codec",
	"comment", "constraint", "primary", "unique", "check", "references", "generated", "as", "auto_increment", "on",
	"invisible", "visible", "materialized", "alias", "ephemeral", "settings", "storage", "column_format",
	"engine_attribute", "secondary_engine_attribute", "srid", "identity", "rowguidcol", "sparse", "masked",
	"encrypted", "hidden", "persisted", "key", "compression", "filestream",
}

// statementsOf lists the statements the server runs from text, which is sent
// to it as one batch. T-SQL needs no separator between statements and nests
// them in IF, WHILE and BEGIN ... END, so text of a dialect whose bodies are
// T-SQL ([sqlserverbatch.Reads]) is read by the one T-SQL reader the
// splitter, the safety rating and the migrator read it with, and each
// statement it runs is listed ([sqlserverbatch.Leaves]): `SET NOCOUNT ON`
// and an ALTER TABLE on the next line, or `IF 1 = 1 ALTER TABLE ...`, run the
// ALTER. Text whose statement boundaries that reader cannot find is an error,
// since what it runs cannot be told. Text of any other dialect is divided at
// its semicolons ([splitStatements]).
func statementsOf(dialect, text string) ([]string, error) {
	if !sqlserverbatch.Reads(dialect) {
		return splitStatements(dialect, text), nil
	}
	read, err := sqlserverbatch.Read(text)
	if err != nil {
		return nil, err
	}
	return sqlserverbatch.Leaves(read), nil
}

// splitStatements divides text at each semicolon the dialect's lexer reads
// outside a literal, a quoted name and a comment, and drops the parts that
// hold no word.
func splitStatements(dialect, text string) []string {
	var parts []string
	start := 0
	lex := lexer.NewLexerWithOptions(text, dialectlexer.Options(dialect))
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		if token.Type == lexer.TokenSemicolon {
			parts = append(parts, text[start:token.Start])
			start = token.End
		}
	}
	parts = append(parts, text[start:])
	return slices.DeleteFunc(parts, func(part string) bool { return len(words(dialect, part)) == 0 })
}

// words lists the tokens of text the dialect's lexer reads, without
// whitespace and comments.
func words(dialect, text string) []lexer.Token {
	var tokens []lexer.Token
	lex := lexer.NewLexerWithOptions(text, dialectlexer.Options(dialect))
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

// keyword is the word at i in lower case: an unquoted name, which a keyword
// is, and empty for anything else or past the end.
func keyword(tokens []lexer.Token, i int) string {
	if i < 0 || i >= len(tokens) || tokens[i].Type != lexer.TokenIdentifier || tokens[i].Value == "" ||
		strings.ContainsAny(tokens[i].Value[:1], "\"`[") {
		return ""
	}
	return strings.ToLower(tokens[i].Value)
}

// operator reports whether the token at i is the operator value.
func operator(tokens []lexer.Token, i int, value string) bool {
	return i < len(tokens) && tokens[i].Type == lexer.TokenOperator && tokens[i].Value == value
}

// nameEnd is the index after the dotted name that starts at i, and i where no
// name starts there.
func nameEnd(dialect string, tokens []lexer.Token, i int) int {
	if !isName(dialect, tokens, i) {
		return i
	}
	i++
	for operator(tokens, i, ".") && isName(dialect, tokens, i+1) {
		i += 2
	}
	return i
}

// isName reports whether the token at i reads as a name ([statementName]).
func isName(dialect string, tokens []lexer.Token, i int) bool {
	if i < 0 || i >= len(tokens) {
		return false
	}
	_, ok := storedtype.TokenName(dialect, tokens[i])
	return ok
}

// ClickHouse can enclose each operation in parentheses. Keep the token
// offsets so the type reader still sees the exact spelling from the plan.
func unwrapOperation(tokens []lexer.Token) []lexer.Token {
	if !operator(tokens, 0, "(") || !operator(tokens, len(tokens)-1, ")") {
		return tokens
	}
	depth := 0
	for i := range tokens {
		switch {
		case operator(tokens, i, "("):
			depth++
		case operator(tokens, i, ")"):
			depth--
			if depth == 0 && i == len(tokens)-1 {
				return tokens[1:i]
			}
			if depth <= 0 {
				return tokens
			}
		}
	}
	return tokens
}
