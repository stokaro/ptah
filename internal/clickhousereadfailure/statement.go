package clickhousereadfailure

import (
	"slices"
	"strconv"
	"strings"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// statementLimits gives, for each code a limit fails a statement with, the
// settings whose value in the statement's own SETTINGS clause sets that limit.
// Measured on 26.12 and 24.10 with SELECT ... SETTINGS name = 1: each of them
// fails the statement with its code. max_query_size, max_parser_depth and
// max_parser_backtracks do not: the server reads the statement under the
// session's values before it reads the clause, and SELECT 1 + 1 + 1 SETTINGS
// max_query_size = 10 answers 3.
var statementLimits = map[int32][]string{
	timeLimitCode: timeLimitSettings,
	161:           {"max_columns_to_read"},
	165:           {"max_temporary_columns"},
	166:           {"max_temporary_non_const_columns"},
	167:           {"max_ast_depth"},
	168:           {"max_ast_elements"},
	191:           {"max_rows_in_set", "max_bytes_in_set"},
	396:           {"max_result_rows", "max_result_bytes"},
}

// running is origin for the failure of statement, whose text says which limits
// it sets itself. A value in the statement takes the place of the session's.
func (o Origin) running(statement string) Origin {
	o.statement = statement
	return o
}

// setByStatement names the settings of the limit exception reports that the
// statement sets itself, none where its text is not known or sets none.
func (o Origin) setByStatement(exception *clickhousedriver.Exception) []string {
	if o.statement == "" {
		return nil
	}
	settings := statementLimits[exception.Code]
	switch {
	case exception.Code == memoryLimitCode:
		for _, limit := range memoryLimits {
			if slices.ContainsFunc(limit.spellings, func(spelling string) bool { return strings.Contains(exception.Message, spelling) }) {
				settings = []string{limit.setting}
			}
		}
	case strings.Contains(exception.Message, expandedTreeMessage):
		settings = []string{"max_expanded_ast_elements"}
	}
	set := limitsSetIn(o.statement)
	return slices.DeleteFunc(slices.Clone(settings), func(name string) bool { return !slices.Contains(set, name) })
}

// limitsSetIn lists the names the SETTINGS clauses of statement give a value
// other than zero, which every limit here reads as no limit. The text is read as
// ClickHouse tokens, so a string or a comment that holds the word is no clause.
func limitsSetIn(statement string) []string {
	scan := lexer.NewLexerWithOptions(statement, dialectlexer.Options(platform.ClickHouse))
	var tokens []lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	var names []string
	for at, token := range tokens {
		if token.MatchIdentifierValue("SETTINGS") {
			names = append(names, namesSet(tokens[at+1:])...)
		}
	}
	return names
}

// namesSet reads the name = value pairs that open tokens, separated by commas,
// and answers the names whose value is not zero. The list ends where a comma is
// not followed by another pair.
func namesSet(tokens []lexer.Token) []string {
	var names []string
	for len(tokens) > 2 && tokens[0].Type == lexer.TokenIdentifier && tokens[1].MatchOperatorValue("=") {
		end := valueEnd(tokens[2:]) + 2
		if number, err := strconv.ParseFloat(tokens[2].Value, 64); end != 3 || err != nil || number != 0 {
			names = append(names, strings.Trim(tokens[0].Value, "`\""))
		}
		if end >= len(tokens) || !tokens[end].MatchOperatorValue(",") {
			break
		}
		tokens = tokens[end+1:]
	}
	return names
}

// valueEnd is the position of the token behind the value that opens tokens: the
// first comma or closing bracket outside the brackets of the value.
func valueEnd(tokens []lexer.Token) int {
	depth := 0
	for at, token := range tokens {
		switch token.Value {
		case "(", "[", "{":
			depth++
		case ")", "]", "}":
			if depth == 0 {
				return at
			}
			depth--
		case ",":
			if depth == 0 {
				return at
			}
		}
	}
	return len(tokens)
}
