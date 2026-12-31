package clickhousereadfailure

import (
	"math"
	"regexp"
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
// it sets itself.
func (o Origin) running(statement string) Origin {
	o.statement = statement
	return o
}

// setByStatement names the settings of the limit exception reports that the
// statement sets itself, none where its text is not known. stops are the ones
// its own clause gives the maximum the server reports, so the limit is the
// statement's. mayStop are the ones that may have stopped it: a subquery's
// clause gives them that maximum, or the two cannot be compared.
//
// The value alone does not say that it stopped the statement. Measured on 26.12
// and 24.10, a statement deeper than 1000 with SETTINGS max_ast_depth = 1000000
// fails with "AST is too deep. Maximum: 1000", since the server checks the text
// under the session's value first, and a session limit of 1 second stops one
// whose subquery has SETTINGS max_execution_time = 100. A subquery's clause can
// stop the statement too: max_rows_in_set = 2 in one fails it with "max rows:
// 2.00".
func (o Origin) setByStatement(exception *clickhousedriver.Exception) (stops, mayStop []string) {
	if o.statement == "" {
		return nil, nil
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
	reported := reportedMaximum(exception.Message)
	for _, limit := range limitsSetIn(o.statement) {
		if !slices.Contains(settings, limit.name) {
			continue
		}
		switch reported.of(limit) {
		case agrees:
			if limit.outer {
				stops = append(stops, limit.name)
				continue
			}
			mayStop = append(mayStop, limit.name)
		case undecided:
			mayStop = append(mayStop, limit.name)
		case differs:
		}
	}
	slices.Sort(mayStop)
	return stops, slices.Compact(mayStop)
}

// maximum is the limit a server's message reports, in the unit of the setting.
type maximum struct {
	value float64
	// within is the precision the message gives the value with.
	within float64
	// counts is what the message counts, "rows" or "bytes", where it says so.
	counts string
	known  bool
}

// maximumText reads the limit out of a message. Measured on 26.12 and 24.10:
// "Maximum: 3", "maximum: 1", "maximum: 0.5", "maximum: 1234.567 ms", "maximum:
// 9.54 MiB", "max rows: 1.23 thousand" and "max bytes: 100.00 B".
var maximumText = regexp.MustCompile(`(?i)\bmax(?:imum| (rows|bytes)): (\d+)(\.\d+)?(?: (ms|B|KiB|MiB|GiB|TiB|thousand|million|billion|trillion)\b)?`)

// maximumUnits are the units a message writes a limit in. A time limit without
// one is in seconds, as the setting is.
var maximumUnits = map[string]float64{
	"": 1, "ms": 1e-3, "B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40,
	"thousand": 1e3, "million": 1e6, "billion": 1e9, "trillion": 1e12,
}

// reportedMaximum reads the last limit message names: the names in front of it
// are the statement's own.
func reportedMaximum(message string) maximum {
	found := maximumText.FindAllStringSubmatch(message, -1)
	if len(found) == 0 {
		return maximum{}
	}
	counts, whole, fraction, unit := found[len(found)-1][1], found[len(found)-1][2], found[len(found)-1][3], found[len(found)-1][4]
	value, err := strconv.ParseFloat(whole+fraction, 64)
	if err != nil {
		return maximum{}
	}
	read := maximum{value: value * maximumUnits[unit], counts: strings.ToLower(counts), known: true}
	if fraction != "" {
		// One unit of the last digit, since the server rounds some of them and
		// cuts others.
		read.within = math.Pow10(1-len(fraction)) * maximumUnits[unit]
	}
	return read
}

// comparison is how a value a statement writes relates to the maximum the
// server reports.
type comparison uint8

const (
	undecided comparison = iota
	agrees
	differs
)

// of compares the maximum with the value of limit.
func (m maximum) of(limit statementLimit) comparison {
	if m.counts != "" && !strings.Contains(limit.name, "_"+m.counts+"_") && !strings.HasSuffix(limit.name, "_"+m.counts) {
		return differs
	}
	value, err := limit.number()
	switch {
	case !m.known || err != nil:
		return undecided
	case math.Abs(value-m.value) <= m.within:
		return agrees
	default:
		return differs
	}
}

// statementLimit is one name = value pair of a SETTINGS clause.
type statementLimit struct {
	name, value string
	// outer reports the clause of the statement itself, not of a query inside
	// it.
	outer bool
}

// number reads the value as the server does where it is a number, quoted or
// not, in decimal or hexadecimal.
func (l statementLimit) number() (float64, error) {
	text := strings.Trim(l.value, "'")
	if whole, err := strconv.ParseInt(text, 0, 64); err == nil {
		return float64(whole), nil
	}
	return strconv.ParseFloat(text, 64)
}

// limitsSetIn lists what the SETTINGS clauses of statement set to another value
// than zero, which every limit here reads as no limit. The text is read as
// ClickHouse tokens, so a string or a comment that holds the word is no clause.
//
// The statement's own clause is the last one outside every bracket: in SELECT 1
// SETTINGS a = 1 UNION ALL SELECT 2 SETTINGS a = 2 the first belongs to one
// query of the union.
func limitsSetIn(statement string) []statementLimit {
	scan := lexer.NewLexerWithOptions(statement, dialectlexer.Options(platform.ClickHouse))
	var tokens []lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	var clauses [][]statementLimit
	depth, own := 0, -1
	for at, token := range tokens {
		switch {
		case opensBracket(token):
			depth++
		case closesBracket(token):
			depth--
		case token.MatchIdentifierValue("SETTINGS"):
			if depth == 0 {
				own = len(clauses)
			}
			clauses = append(clauses, limitsOf(tokens[at+1:]))
		}
	}
	var limits []statementLimit
	for at, clause := range clauses {
		for _, limit := range clause {
			limit.outer = at == own
			limits = append(limits, limit)
		}
	}
	return limits
}

// limitsOf reads the name = value pairs that open tokens, separated by commas.
// The list ends where a comma is not followed by another pair. The last value of
// a name is the one the server takes.
func limitsOf(tokens []lexer.Token) []statementLimit {
	var limits []statementLimit
	for len(tokens) > 2 && tokens[0].Type == lexer.TokenIdentifier && tokens[1].MatchOperatorValue("=") {
		end := valueEnd(tokens[2:]) + 2
		limit := statementLimit{name: strings.Trim(tokens[0].Value, "`\"")}
		for _, token := range tokens[2:end] {
			limit.value += token.Value
		}
		limits = slices.DeleteFunc(limits, func(earlier statementLimit) bool { return earlier.name == limit.name })
		limits = append(limits, limit)
		if end >= len(tokens) || !tokens[end].MatchOperatorValue(",") {
			break
		}
		tokens = tokens[end+1:]
	}
	return slices.DeleteFunc(limits, func(limit statementLimit) bool {
		number, err := limit.number()
		return err == nil && number == 0
	})
}

// valueEnd is the position of the token behind the value that opens tokens: the
// first comma or closing bracket outside the brackets of the value, or the word
// behind a value of one token.
func valueEnd(tokens []lexer.Token) int {
	depth := 0
	for at, token := range tokens {
		switch {
		case opensBracket(token):
			depth++
		case closesBracket(token):
			if depth == 0 {
				return at
			}
			depth--
		case depth == 0 && at > 0 && (token.MatchOperatorValue(",") || token.Type == lexer.TokenIdentifier):
			return at
		}
	}
	return len(tokens)
}

func opensBracket(token lexer.Token) bool {
	return token.Value == "(" || token.Value == "[" || token.Value == "{"
}

func closesBracket(token lexer.Token) bool {
	return token.Value == ")" || token.Value == "]" || token.Value == "}"
}
