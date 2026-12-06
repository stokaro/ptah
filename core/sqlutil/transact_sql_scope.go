package sqlutil

import (
	"slices"
	"strings"
	"unicode"

	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlserverbatch"
)

// transactSQLNames is what one statement of a T-SQL batch declares and what
// it reads, in lower case: a variable and a table variable with its @, a
// cursor without one. The names compare as the default case-insensitive
// collation compares them. reads leaves out a name the statement declares
// itself, so a block that declares a name a statement before it declared
// reads its own variable, not the earlier one.
type transactSQLNames struct {
	declares []string
	reads    []string
}

// batchNames returns what each statement of statements declares and reads,
// up to the first one that must open its batch. The server runs that one and
// everything after it as another batch, where no variable or cursor declared
// before it exists, so nothing after it counts.
func batchNames(statements []sqlserverbatch.Statement, options lexer.Options) []transactSQLNames {
	end := slices.IndexFunc(statements, opensBatch)
	if end < 0 {
		end = len(statements)
	}
	names := make([]transactSQLNames, end)
	for i, statement := range statements[:end] {
		declares := declaredNames(statement, options)
		reads := slices.DeleteFunc(readNames(statement, options), func(name string) bool {
			return slices.Contains(declares, name)
		})
		names[i] = transactSQLNames{declares: declares, reads: reads}
	}
	return names
}

// lastReader returns the index of the last statement after the one at index
// i that reads a name the statement at i declares, or -1 when none does. A
// statement that declares the name again ends the search for it, since the
// statements after it read the new declaration. T-SQL scopes a variable,
// a table variable and a cursor to the batch rather than the block, so a
// DECLARE inside a BEGIN ... END block, an IF or a WHILE counts too.
func lastReader(names []transactSQLNames, i int) int {
	if i >= len(names) {
		return -1
	}
	last := -1
	declared := slices.Clone(names[i].declares)
	for j := i + 1; j < len(names) && len(declared) > 0; j++ {
		if slices.ContainsFunc(names[j].reads, func(name string) bool { return slices.Contains(declared, name) }) {
			last = j
		}
		declared = slices.DeleteFunc(declared, func(name string) bool { return slices.Contains(names[j].declares, name) })
	}
	return last
}

// declaredNames returns the names the DECLARE statements of statement
// declare, at any depth: each variable and table variable, and the cursor of
// DECLARE name CURSOR. A variable an initializer reads is not declared.
func declaredNames(statement sqlserverbatch.Statement, options lexer.Options) []string {
	var names []string
	if strings.EqualFold(firstWord(statement.SQL), "DECLARE") {
		names = declaredBy(significantTokens(statement.SQL, options))
	}
	for _, nested := range statement.Statements {
		names = append(names, declaredNames(nested, options)...)
	}
	return names
}

// declaredBy returns the names one DECLARE statement, tokens, declares. Each
// declaration starts after DECLARE or after a comma outside parentheses; only
// the first may name a cursor, which takes no @ and stands alone.
func declaredBy(tokens []lexer.Token) []string {
	var names []string
	depth := 0
	start := true
	for i := 1; i < len(tokens); i++ {
		token := tokens[i]
		variable, isVariable := variableAt(tokens, i)
		switch {
		case start && isVariable:
			names = append(names, variable)
			i++
			start = false
		case start && i == 1 && token.Type == lexer.TokenIdentifier:
			return append(names, identifierName(token.Value))
		case token.Type == lexer.TokenOperator && token.Value == "(":
			depth++
			start = false
		case token.Type == lexer.TokenOperator && token.Value == ")":
			depth--
		default:
			start = depth == 0 && token.Type == lexer.TokenOperator && token.Value == ","
		}
	}
	return names
}

// readNames returns the names statement reads, at any depth (see
// [headReads]), declared ones included. The condition of an IF or a WHILE
// reads too.
func readNames(statement sqlserverbatch.Statement, options lexer.Options) []string {
	names := headReads(significantTokens(statement.Head, options))
	for _, nested := range statement.Statements {
		names = append(names, readNames(nested, options)...)
	}
	return names
}

// cursorWords are the words that use the cursor named after them, and
// fetchWords the words FETCH may write between itself and the cursor.
var (
	cursorWords = []string{"OPEN", "CLOSE", "DEALLOCATE", "FETCH"}
	fetchWords  = []string{"GLOBAL", "NEXT", "PRIOR", "FIRST", "LAST", "ABSOLUTE", "RELATIVE", "FROM"}
)

// headReads returns the names tokens, the head of one statement, read: each
// variable and table variable, and a cursor where a cursor is used, after
// OPEN, CLOSE, DEALLOCATE, FETCH and CURRENT OF. Any other word is a column,
// a table or a keyword, so a column that shares a cursor's name reads
// nothing. In an EXEC, @name = value after the module names a parameter of
// the module, not a variable of the batch; the value still reads. Strings
// and comments name nothing.
func headReads(tokens []lexer.Token) []string {
	var names []string
	exec := len(tokens) > 0 && (tokens[0].MatchIdentifierValue("EXEC") || tokens[0].MatchIdentifierValue("EXECUTE"))
	cursor := false
	previous := ""
	for i := 0; i < len(tokens); i++ {
		token := tokens[i]
		if variable, ok := variableAt(tokens, i); ok {
			i++
			cursor = cursor && (previous == "ABSOLUTE" || previous == "RELATIVE")
			previous = ""
			if exec && i > 2 && i+1 < len(tokens) && tokens[i+1].MatchOperatorValue("=") {
				continue
			}
			names = append(names, variable)
			continue
		}
		if token.Type != lexer.TokenIdentifier {
			continue
		}
		word := strings.ToUpper(token.Value)
		switch {
		case cursor && (slices.Contains(fetchWords, word) || unicode.IsDigit(rune(word[0]))):
		case cursor:
			names = append(names, identifierName(token.Value))
			cursor = false
		default:
			cursor = slices.Contains(cursorWords, word) || (word == "OF" && previous == "CURRENT")
		}
		previous = word
	}
	return names
}

// variableAt returns the variable name tokens[i] starts, in lower case and
// with its @, and whether it starts one: an @ and the word that touches it.
// The @@ of a system function such as @@ROWCOUNT names no variable.
func variableAt(tokens []lexer.Token, i int) (string, bool) {
	if !tokens[i].MatchOperatorValue("@") || i+1 >= len(tokens) {
		return "", false
	}
	next := tokens[i+1]
	if next.Type != lexer.TokenIdentifier || next.Start != tokens[i].End {
		return "", false
	}
	if i > 0 && tokens[i-1].MatchOperatorValue("@") && tokens[i-1].End == tokens[i].Start {
		return "", false
	}
	return "@" + strings.ToLower(next.Value), true
}

// identifierName returns the name an identifier token spells, in lower case
// and without the brackets or double quotes that delimit it.
func identifierName(value string) string {
	return strings.ToLower(strings.Trim(value, `[]"`))
}

// significantTokens returns the tokens of text other than whitespace and
// comments.
func significantTokens(text string, options lexer.Options) []lexer.Token {
	var tokens []lexer.Token
	scan := lexer.NewLexerWithOptions(text, options)
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

// firstWord returns the leading letters of text.
func firstWord(text string) string {
	if end := strings.IndexFunc(text, func(r rune) bool { return !unicode.IsLetter(r) }); end >= 0 {
		return text[:end]
	}
	return text
}
