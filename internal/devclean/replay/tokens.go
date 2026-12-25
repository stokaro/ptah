package replay

import (
	"slices"
	"strings"

	"ptah.run/internal/lexer"
)

// ContainsIdentifier reports whether a token of tokens reads as value, an
// upper-case word compared as [NormalizedIdentifier] spells it.
func ContainsIdentifier(tokens []lexer.Token, value string) bool {
	for _, token := range tokens {
		if NormalizedIdentifier(token) == value {
			return true
		}
	}
	return false
}

// NormalizedIdentifier returns an identifier or string token without its
// quotes, with doubled quote characters undone, and its ASCII letters in upper
// case. Any other token reads as "". A character outside ASCII keeps its case:
// no engine matches a keyword by Unicode case, so `ſET` with a long s and
// `ınsert` with a dotless i are names, never SET or INSERT.
func NormalizedIdentifier(token lexer.Token) string {
	value := token.Value
	switch token.Type {
	case lexer.TokenIdentifier:
		if name, quoted := typographicName(value); quoted {
			return asciiUpper(name)
		}
	case lexer.TokenString:
	default:
		return ""
	}
	value = strings.TrimPrefix(value, "`")
	value = strings.TrimSuffix(value, "`")
	value = strings.TrimPrefix(value, `"`)
	value = strings.TrimSuffix(value, `"`)
	value = strings.TrimPrefix(value, "'")
	value = strings.TrimSuffix(value, "'")
	value = strings.TrimPrefix(value, "[")
	value = strings.TrimSuffix(value, "]")
	value = strings.ReplaceAll(value, "``", "`")
	value = strings.ReplaceAll(value, `""`, `"`)
	value = strings.ReplaceAll(value, "''", "'")
	value = strings.ReplaceAll(value, "]]", "]")
	return asciiUpper(value)
}

// asciiUpper is s with its ASCII letters in upper case and every other byte
// as written.
func asciiUpper(s string) string {
	upper := []byte(s)
	for index, b := range upper {
		if 'a' <= b && b <= 'z' {
			upper[index] = b - 'a' + 'A'
		}
	}
	return string(upper)
}

// Keyword returns the token at index as an unquoted word with its ASCII
// letters in upper case, or "" for any other token: a quoted identifier or a
// string is a name, never a keyword.
func Keyword(tokens []lexer.Token, index int) string {
	token := TokenAt(tokens, index)
	if token.Type != lexer.TokenIdentifier || quotedName(token.Value) {
		return ""
	}
	return asciiUpper(token.Value)
}

// quotedName reports an identifier token written with quotes: backticks,
// brackets, double quotes or typographic ones.
func quotedName(value string) bool {
	if _, quoted := typographicName(value); quoted {
		return true
	}
	return value != "" && (value[0] == '`' || value[0] == '[' || value[0] == '"')
}

// MutationTargetNotFound is the index the token searches return when what
// they look for is absent.
const MutationTargetNotFound = -1

// IsDDLAction reports whether a statement begins with CREATE, ALTER, DROP or
// RENAME.
func IsDDLAction(tokens []lexer.Token) bool {
	if len(tokens) == 0 {
		return false
	}
	switch NormalizedIdentifier(tokens[0]) {
	case "CREATE", "ALTER", "DROP", "RENAME":
		return true
	default:
		return false
	}
}

// UsesTemporaryObject reports whether a DDL statement names a TEMP or
// TEMPORARY object: whether one of those words stands before the kind
// ([statementKindPosition]). A definer or a name spelled temp does not count.
func UsesTemporaryObject(tokens []lexer.Token) bool {
	if !IsDDLAction(tokens) {
		return false
	}
	_, temporary := statementKindPosition(tokens)
	return temporary
}

// TopLevelValueAfterKeyword returns the word after keyword at the statement's
// top level, reading from start, and whether an = stood between them. It
// stops at a top-level SELECT, so a query's clauses are not read as the
// statement's own.
func TopLevelValueAfterKeyword(tokens []lexer.Token, keyword string, start int) (string, bool) {
	depth := 0
	for index := max(start, 0); index < len(tokens); index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth = max(depth-1, 0)
		case depth == 0 && NormalizedIdentifier(tokens[index]) == "SELECT":
			return "", false
		case depth == 0 && NormalizedIdentifier(tokens[index]) == keyword:
			index++
			assigned := false
			if index < len(tokens) && tokens[index].MatchOperatorValue("=") {
				index++
				assigned = true
			}
			if index < len(tokens) {
				return NormalizedIdentifier(tokens[index]), assigned
			}
			return "", assigned
		}
	}
	return "", false
}

// CommaSeparatedQualifiedTargets reads the comma-separated list of qualified
// names that begins at start, up to stopKeyword at the top level, or to the
// end when stopKeyword is empty.
func CommaSeparatedQualifiedTargets(
	tokens []lexer.Token,
	start int,
	stopKeyword string,
) [][]string {
	var targets [][]string
	expectTarget := true
	depth := 0
	for index := start; index < len(tokens); index++ {
		if depth == 0 && stopKeyword != "" &&
			tokens[index].MatchIdentifierValue(stopKeyword) {
			return targets
		}
		if expectTarget {
			target, next := QualifiedIdentifierAt(tokens, index)
			if len(target) == 0 {
				continue
			}
			targets = append(targets, target)
			expectTarget = false
			index = next - 1
			continue
		}
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth = max(depth-1, 0)
		case depth == 0 && tokens[index].MatchOperatorValue(","):
			expectTarget = true
		}
	}
	return targets
}

// LeadingCTEExecutableTokens returns the statement a leading WITH clause
// introduces, from its SELECT, INSERT, UPDATE, DELETE or MERGE on, or tokens
// as they are when there is none. MERGE is not reserved in MySQL or
// PostgreSQL, so a common table expression can be named merge: a word after a
// comma is its name and begins no statement. The column names of a SEARCH or
// CYCLE clause are read past with the clause; see [recursionClausesEnd].
func LeadingCTEExecutableTokens(tokens []lexer.Token) []lexer.Token {
	if len(tokens) == 0 || !tokens[0].MatchIdentifierValue("WITH") {
		return tokens
	}
	depth := 0
	closedDefinition := false
	for index := 1; index < len(tokens); index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth = max(depth-1, 0)
			closedDefinition = depth == 0
		case depth != 0 || !closedDefinition:
		case tokens[index-1].MatchOperatorValue(")") && recursionClausesEnd(tokens, index) > index:
			index = recursionClausesEnd(tokens, index) - 1
		case isDMLStatementToken(tokens[index]) && !tokens[index-1].MatchOperatorValue(","):
			return tokens[index:]
		}
	}
	return tokens
}

// recursionClausesEnd returns the index after the SEARCH and CYCLE clauses of
// a recursive common table expression that begin at index, or index when
// neither begins there. A column of theirs can be spelled like the first word
// of a statement or like a word of the clauses, such as merge, set or cycle,
// so each clause is read by its shape:
//
//	SEARCH {BREADTH | DEPTH} FIRST BY column [, ...] SET column
//	CYCLE column [, ...] SET column [TO value DEFAULT value] USING column
//	CYCLE column [, ...] RESTRICT
//
// The last form is MariaDB's, the others PostgreSQL's.
func recursionClausesEnd(tokens []lexer.Token, index int) int {
	if Keyword(tokens, index) == "SEARCH" {
		index = columnListEnd(tokens, index+4) + 2
	}
	if Keyword(tokens, index) != "CYCLE" {
		return index
	}
	index = columnListEnd(tokens, index+1)
	if Keyword(tokens, index) == "RESTRICT" {
		return index + 1
	}
	// Past SET column: the values of TO and DEFAULT are constants.
	index += 2
	for index < len(tokens) && Keyword(tokens, index) != "USING" {
		index++
	}
	return index + 2
}

// columnListEnd returns the index after the comma-separated names that begin at
// index.
func columnListEnd(tokens []lexer.Token, index int) int {
	for index+1 < len(tokens) && tokens[index+1].MatchOperatorValue(",") {
		index += 2
	}
	return index + 1
}

func isDMLStatementToken(token lexer.Token) bool {
	switch {
	case token.MatchIdentifierValue("SELECT"),
		token.MatchIdentifierValue("INSERT"),
		token.MatchIdentifierValue("UPDATE"),
		token.MatchIdentifierValue("DELETE"),
		token.MatchIdentifierValue("MERGE"):
		return true
	default:
		return false
	}
}

// NameGrammar says which words an engine's grammar writes before the name of
// an object besides IF [NOT] EXISTS. The words differ between engines, and one
// that an engine does not have is a name to it, so the guard of an engine that
// has any states them. The zero value has none; the package's
// [ObjectNameIndex] and [MutationTargets] read with it.
type NameGrammar struct {
	// Only is the ONLY written before the name of a table, to leave its
	// children out.
	Only bool
	// Concurrently is the CONCURRENTLY written before the name of an index or
	// of a view being refreshed.
	Concurrently bool
}

// modifier reports an upper-case word that g writes before a name.
func (g NameGrammar) modifier(word string) bool {
	return g.Only && word == "ONLY" || g.Concurrently && word == "CONCURRENTLY"
}

// tableModifiers are the words g writes before the table of an UPDATE or a
// TRUNCATE.
func (g NameGrammar) tableModifiers() []string {
	if g.Only {
		return []string{"ONLY"}
	}
	return nil
}

// MutationTargets is [NameGrammar.MutationTargets] for an engine that writes
// no word of [NameGrammar] before a name.
func MutationTargets(tokens []lexer.Token) [][]string {
	return NameGrammar{}.MutationTargets(tokens)
}

// MutationTargets returns the qualified names a statement writes to, each as
// its parts: the target of an INSERT, UPDATE, DELETE or TRUNCATE, the object a
// DDL statement creates, alters or drops, and the table it is on.
func (g NameGrammar) MutationTargets(tokens []lexer.Token) [][]string {
	if len(tokens) == 0 {
		return nil
	}
	first := NormalizedIdentifier(tokens[0])
	switch first {
	case "INSERT", "REPLACE", "MERGE":
		return g.targetAfterKeywordWithModifiers(tokens, "INTO", 1, "TABLE")
	case "UPDATE":
		return targetAfterModifiers(tokens, 1, g.tableModifiers()...)
	case "DELETE":
		return g.targetAfterKeyword(tokens, "FROM", 1)
	case "TRUNCATE":
		return targetAfterModifiers(tokens, 1, append(g.tableModifiers(), "TABLE")...)
	case "OPTIMIZE", "ANALYZE", "REPAIR":
		return g.targetAfterKeyword(tokens, "TABLE", 1)
	case "CREATE", "ALTER", "DROP":
		return g.ddlMutationTargets(tokens)
	case "RENAME":
		return g.targetAfterKeyword(tokens, "TABLE", 1)
	case "COMMENT":
		return g.targetAfterKeyword(tokens, "ON", 1)
	default:
		return nil
	}
}

func (g NameGrammar) targetAfterKeywordWithModifiers(
	tokens []lexer.Token,
	keyword string,
	start int,
	modifiers ...string,
) [][]string {
	index := FindKeyword(tokens, keyword, start)
	if index == MutationTargetNotFound {
		return nil
	}
	return targetAfterModifiers(tokens, g.SkipNameModifiers(tokens, index+1), modifiers...)
}

func (g NameGrammar) ddlMutationTargets(tokens []lexer.Token) [][]string {
	kindIndex := StatementObjectKindIndex(tokens)
	if kindIndex == MutationTargetNotFound {
		return nil
	}
	kind := NormalizedIdentifier(tokens[kindIndex])
	if kind == "INDEX" || TokenSequenceAt(tokens, kindIndex, "UNIQUE", "INDEX") ||
		TokenSequenceAt(tokens, kindIndex, "FULLTEXT", "INDEX") ||
		TokenSequenceAt(tokens, kindIndex, "SPATIAL", "INDEX") ||
		TokenSequenceAt(tokens, kindIndex, "CLUSTERED", "INDEX") ||
		TokenSequenceAt(tokens, kindIndex, "NONCLUSTERED", "INDEX") {
		return g.targetAfterKeyword(tokens, "ON", kindIndex+1)
	}

	nameIndex := g.ObjectNameIndex(tokens, kindIndex)
	targets := qualifiedTargetAt(tokens, nameIndex)
	if kind == "TRIGGER" {
		targets = append(targets, g.targetAfterKeyword(tokens, "ON", nameIndex)...)
	}
	return targets
}

// StatementObjectKindIndex returns the index of the word naming the kind of
// object a statement acts on, such as TABLE or VIEW, where the grammar puts it
// ([statementKindPosition]), or [MutationTargetNotFound] when no kind stands
// there. No word further along is read as the kind, however early in the
// statement it comes: a name such as "user", or a column named role, is not
// one, and `CREATE POLICY p ON docs USING (role = 'x')` names no kind.
func StatementObjectKindIndex(tokens []lexer.Token) int {
	index, _ := statementKindPosition(tokens)
	if isStatementObjectKind(Keyword(tokens, index)) {
		return index
	}
	return MutationTargetNotFound
}

// statementKindPosition returns the index at which the grammar puts the kind of
// object of a statement: after the verb and the words that may stand between,
// which are the modifiers of each engine, such as OR REPLACE, TEMPORARY or
// UNLOGGED, and the ALGORITHM, DEFINER and SQL SECURITY clauses of a view or a
// stored object. temporary reports TEMP or TEMPORARY among the modifiers.
//
// Some statements put the kind elsewhere: SHOW CREATE names it after CREATE,
// CockroachDB's ALTER PARTITION name OF names it after OF, and SQL Server's
// ALTER AUTHORIZATION ON names the class of the object in front of `::`.
func statementKindPosition(tokens []lexer.Token) (index int, temporary bool) {
	index = 1
	switch {
	case Keyword(tokens, 0) == "SHOW" && Keyword(tokens, 1) == "CREATE":
		index = 2
	case Keyword(tokens, 0) != "ALTER":
	case Keyword(tokens, 1) == "PARTITION" && Keyword(tokens, 3) == "OF":
		index = 4
	case Keyword(tokens, 1) == "AUTHORIZATION" && Keyword(tokens, 2) == "ON" && namesAClass(tokens, 3):
		index = 3
	}
	for next := skipBeforeKind(tokens, index); next != index; next = skipBeforeKind(tokens, index) {
		temporary = temporary || Keyword(tokens, index) == "TEMP" || Keyword(tokens, index) == "TEMPORARY"
		index = next
	}
	return index, temporary
}

// skipBeforeKind returns the index after the modifier or clause at index that
// may stand before the kind of object, or index when neither begins there.
func skipBeforeKind(tokens []lexer.Token, index int) int {
	word, following := Keyword(tokens, index), Keyword(tokens, index+1)
	switch {
	case isKindModifier(word, following):
		return index + 1
	case word == "OR" && (following == "REPLACE" || following == "ALTER"):
		return index + 2
	case word == "ALGORITHM" && isOperator(tokens, index+1, "="):
		return index + 3
	case word == "DEFINER" && isOperator(tokens, index+1, "="):
		return accountEnd(tokens, index+2)
	case word == "DEFINER":
		// ClickHouse takes the clause without the =.
		return accountEnd(tokens, index+1)
	case word == "SQL" && following == "SECURITY":
		return index + 3
	}
	return index
}

// isKindModifier reports a word that stands between a verb and the kind of
// object, given the word after it.
func isKindModifier(word, following string) bool {
	switch word {
	case "TEMP", "TEMPORARY", "GLOBAL", "LOCAL", "UNLOGGED", "RECURSIVE", "TRUSTED", "PROCEDURAL",
		"ONLINE", "OFFLINE", "IGNORE", "INVERTED", "VECTOR", "JSON", "HYPOTHETICAL",
		"CLUSTERED", "COLUMNSTORE", "PRIMARY", "XML", "SELECTIVE":
		return true
	case "LOGICALLY":
		return following == "REPLICATED"
	case "REPLICATED":
		return following == "TABLE"
	case "CONSTRAINT":
		return following == "TRIGGER"
	case "AGGREGATE":
		return following == "FUNCTION"
	}
	return false
}

// namesAClass reports `class::` at index, in one to four words, as ALTER
// AUTHORIZATION writes `ON DATABASE::name` or `ON SERVER ROLE::name`.
func namesAClass(tokens []lexer.Token, index int) bool {
	for at := index + 1; at <= index+4; at++ {
		if isOperator(tokens, at, ":") && isOperator(tokens, at+1, ":") {
			return true
		}
		if Keyword(tokens, at-1) == "" {
			return false
		}
	}
	return false
}

// accountEnd returns the index after the account of a DEFINER clause that
// begins at index: a name or a string, with or without empty parentheses, and
// an @ and the host where they follow. A host that is not quoted is the bytes
// directly after the @ that MySQL and MariaDB read as a host name, which the
// lexer splits at each dot, so `db1.eu.example` is one host.
func accountEnd(tokens []lexer.Token, index int) int {
	index++
	if isOperator(tokens, index, "(") && isOperator(tokens, index+1, ")") {
		index += 2
	}
	if !isOperator(tokens, index, "@") {
		return index
	}
	end := TokenAt(tokens, index).End
	index++
	if next := TokenAt(tokens, index); next.Start == end && (next.Type == lexer.TokenString || quotedName(next.Value)) {
		return index + 1
	}
	for index < len(tokens) && tokens[index].Start == end && isHostName(tokens[index].Value) {
		end = tokens[index].End
		index++
	}
	return index
}

// isHostName reports a token made of the bytes of an unquoted host name:
// ASCII letters and digits, '.', '_', '$' and every byte outside ASCII.
func isHostName(value string) bool {
	for index := range len(value) {
		b := value[index]
		if (b < 'a' || b > 'z') && (b < 'A' || b > 'Z') && (b < '0' || b > '9') &&
			b != '.' && b != '_' && b != '$' && b < 0x80 {
			return false
		}
	}
	return true
}

// isOperator reports the operator op at index.
func isOperator(tokens []lexer.Token, index int, op string) bool {
	token := TokenAt(tokens, index)
	return token.MatchOperatorValue(op)
}

func isStatementObjectKind(value string) bool {
	switch value {
	case "ACCESS", "AVAILABILITY", "CAST", "CREDENTIAL", "DATABASE",
		"DICTIONARY", "DOMAIN", "ENDPOINT", "EVENT", "EXTERNAL", "EXTENSION",
		"FOREIGN", "FUNCTION", "FULLTEXT", "INDEX", "LANGUAGE", "LIVE",
		"LOGIN", "LOGFILE", "MATERIALIZED", "NAMED", "NONCLUSTERED",
		"PROCEDURE", "PUBLICATION", "QUOTA", "RESOURCE", "ROLE", "ROW",
		"SCHEMA", "SEQUENCE", "SERVER", "SETTINGS", "SPATIAL", "SUBSCRIPTION",
		"SYNONYM", "TABLE", "TABLESPACE", "TEXT", "TRANSFORM", "TRIGGER", "TYPE",
		"UNDO", "UNIQUE", "USER", "VIEW", "WINDOW", "WORKLOAD":
		return true
	default:
		return false
	}
}

// ObjectNameIndex is [NameGrammar.ObjectNameIndex] for an engine that writes
// no word of [NameGrammar] before a name.
func ObjectNameIndex(tokens []lexer.Token, kindIndex int) int {
	return NameGrammar{}.ObjectNameIndex(tokens, kindIndex)
}

// ObjectNameIndex returns the index of the object name that follows the kind
// at kindIndex, past the rest of a multi-word kind and the words
// [NameGrammar.SkipNameModifiers] reads past. Only unquoted words are read as
// either, since a quoted word is the name.
func (g NameGrammar) ObjectNameIndex(tokens []lexer.Token, kindIndex int) int {
	index := kindIndex + 1
	switch Keyword(tokens, kindIndex) {
	case "ACCESS":
		index = skipWord(tokens, index, "METHOD")
	case "AVAILABILITY", "LOGFILE", "RESOURCE":
		index = skipWord(tokens, index, "GROUP")
	case "EVENT":
		index = skipWord(tokens, index, "TRIGGER")
	case "EXTERNAL":
		index = skipWord(tokens, index, "TABLE")
	case "FOREIGN":
		if Keyword(tokens, index) == "DATA" {
			index = skipWord(tokens, index+1, "WRAPPER")
		} else {
			index = skipWord(tokens, index, "TABLE")
		}
	case "FULLTEXT", "UNIQUE", "CLUSTERED", "NONCLUSTERED":
		index = skipWord(tokens, index, "INDEX")
	case "LIVE", "MATERIALIZED", "WINDOW":
		index = skipWord(tokens, index, "VIEW")
	case "NAMED":
		index = skipWord(tokens, index, "COLLECTION")
	case "ROW":
		index = skipWord(tokens, index, "POLICY")
	case "SERVER":
		index = skipWord(tokens, skipWord(tokens, index, "ROLE"), "AUDIT")
	case "SETTINGS":
		index = skipWord(tokens, index, "PROFILE")
	case "SPATIAL":
		if Keyword(tokens, index) == "INDEX" {
			index++
		} else {
			index = skipWord(tokens, skipWord(tokens, index, "REFERENCE"), "SYSTEM")
		}
	case "TEXT":
		index = skipWord(tokens, index, "SEARCH")
	case "UNDO":
		index = skipWord(tokens, index, "TABLESPACE")
	}
	return g.SkipNameModifiers(tokens, index)
}

// skipWord returns the index after the unquoted word at index, or index when
// another token stands there.
func skipWord(tokens []lexer.Token, index int, word string) int {
	if Keyword(tokens, index) == word {
		return index + 1
	}
	return index
}

// SkipNameModifiers returns the index of the first token from index on that is
// not a word the grammar writes before a name: IF EXISTS, IF NOT EXISTS and the
// words of g. A quoted word is a name, and so are `if` without EXISTS after it,
// and a word of g with no name after it.
func (g NameGrammar) SkipNameModifiers(tokens []lexer.Token, index int) int {
	for {
		switch word := Keyword(tokens, index); {
		case word == "IF":
			next := skipWord(tokens, index+1, "NOT")
			if Keyword(tokens, next) != "EXISTS" {
				return index
			}
			index = next + 1
		case g.modifier(word) && NormalizedIdentifier(TokenAt(tokens, index+1)) != "":
			index++
		default:
			return index
		}
	}
}

func (g NameGrammar) targetAfterKeyword(tokens []lexer.Token, keyword string, start int) [][]string {
	index := FindKeyword(tokens, keyword, start)
	if index == MutationTargetNotFound {
		return nil
	}
	return qualifiedTargetAt(tokens, g.SkipNameModifiers(tokens, index+1))
}

func targetAfterModifiers(tokens []lexer.Token, index int, modifiers ...string) [][]string {
	for index < len(tokens) && slices.Contains(modifiers, Keyword(tokens, index)) {
		index++
	}
	return qualifiedTargetAt(tokens, index)
}

func qualifiedTargetAt(tokens []lexer.Token, index int) [][]string {
	parts, _ := QualifiedIdentifierAt(tokens, index)
	if len(parts) == 0 {
		return nil
	}
	return [][]string{parts}
}

// QualifiedIdentifierAt reads the dotted name that begins at index, as its
// unquoted parts, and returns the index after it. A token that is no name
// reads as no parts.
//
// A part left out between two dots, or before the first one, reads as an
// empty part, since it still counts: SQL Server reads other..t as the table t
// in the database other, and .other.dbo.t as a four-part name with no server.
func QualifiedIdentifierAt(tokens []lexer.Token, index int) ([]string, int) {
	start := index
	var parts []string
	for index >= 0 && index < len(tokens) && tokens[index].MatchOperatorValue(".") {
		parts = append(parts, "")
		index++
	}
	if index < 0 || index >= len(tokens) || NormalizedIdentifier(tokens[index]) == "" {
		return nil, start
	}
	parts = append(parts, IdentifierValue(tokens[index]))
	index++
	for index+1 < len(tokens) && tokens[index].MatchOperatorValue(".") {
		if tokens[index+1].MatchOperatorValue(".") {
			parts = append(parts, "")
			index++
			continue
		}
		value := IdentifierValue(tokens[index+1])
		if value == "" {
			break
		}
		parts = append(parts, value)
		index += 2
	}
	return parts, index
}

// IdentifierValue returns an identifier or string token without its quotes and
// with doubled quote characters undone, in its own case. Any other token reads
// as "".
func IdentifierValue(token lexer.Token) string {
	value := token.Value
	switch token.Type {
	case lexer.TokenIdentifier:
		if name, quoted := typographicName(value); quoted {
			return name
		}
	case lexer.TokenString:
	default:
		return ""
	}
	value = strings.TrimPrefix(value, "`")
	value = strings.TrimSuffix(value, "`")
	value = strings.TrimPrefix(value, `"`)
	value = strings.TrimSuffix(value, `"`)
	value = strings.TrimPrefix(value, "'")
	value = strings.TrimSuffix(value, "'")
	value = strings.TrimPrefix(value, "[")
	value = strings.TrimSuffix(value, "]")
	value = strings.ReplaceAll(value, "``", "`")
	value = strings.ReplaceAll(value, `""`, `"`)
	value = strings.ReplaceAll(value, "''", "'")
	value = strings.ReplaceAll(value, "]]", "]")
	return value
}

// typographicName returns the name between U+201C and U+201D, which a lexer
// given lexer.Options.UnicodeQuotes reads as a quoted name with no escape
// inside, and reports false for any other identifier.
func typographicName(value string) (string, bool) {
	name, quoted := strings.CutPrefix(value, "\u201c")
	return strings.TrimSuffix(name, "\u201d"), quoted
}

// TokenSequenceAt reports whether the tokens from index on read as values, word
// by word.
func TokenSequenceAt(tokens []lexer.Token, index int, values ...string) bool {
	if index < 0 || index+len(values) > len(tokens) {
		return false
	}
	for offset, value := range values {
		if NormalizedIdentifier(tokens[index+offset]) != value {
			return false
		}
	}
	return true
}

// ContainsTokenSequence reports whether values appear in tokens, word by word,
// anywhere.
func ContainsTokenSequence(tokens []lexer.Token, values ...string) bool {
	for index := range len(tokens) {
		if TokenSequenceAt(tokens, index, values...) {
			return true
		}
	}
	return false
}

// FindKeyword returns the index of the first unquoted word from start on that
// reads as value, or [MutationTargetNotFound]. A name quoted as "on" or `into`
// is not the word.
func FindKeyword(tokens []lexer.Token, value string, start int) int {
	for index := max(start, 0); index < len(tokens); index++ {
		if Keyword(tokens, index) == value {
			return index
		}
	}
	return MutationTargetNotFound
}

// DescribeStatementObject names what a statement does in a refusal: its first
// word and the kind of object it acts on, such as "CREATE ROLE".
func DescribeStatementObject(tokens []lexer.Token) string {
	kindIndex := StatementObjectKindIndex(tokens)
	if kindIndex == MutationTargetNotFound {
		return NormalizedIdentifier(tokens[0])
	}
	return NormalizedIdentifier(tokens[0]) + " " + NormalizedIdentifier(tokens[kindIndex])
}

// TokenAt returns the token at index, or the zero token past either end.
func TokenAt(tokens []lexer.Token, index int) lexer.Token {
	if index < 0 || index >= len(tokens) {
		return lexer.Token{}
	}
	return tokens[index]
}
