package postgres

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/routineext"
	"ptah.run/internal/routineext/compound"
	"ptah.run/internal/sourcepos"
	"ptah.run/internal/sqlident"
)

// ReadDo reads a DO statement's body and its language: the
// LANGUAGE clause the block writes, or defaultLanguage, the one the dialect's
// descriptor states, where it writes none.
func ReadDo(sql string, options lexer.Options, defaultLanguage string) (ast.RoutineBody, string, error) {
	tokens := tokenizePostgresRoutineSQL(sql, options)
	bodyIdx := -1
	language := ""
	for i, tok := range tokens {
		if tok.Type == lexer.TokenString && bodyIdx == -1 {
			bodyIdx = i
			continue
		}
		if tok.MatchIdentifierValue("LANGUAGE") {
			if langIdx := nextPostgresRoutineToken(tokens, i+1); langIdx != -1 {
				language = tokens[langIdx].Value
			}
		}
	}
	if language == "" {
		language = defaultLanguage
	}
	language = strings.ToLower(language)
	if bodyIdx == -1 {
		return ast.RoutineBody{Language: language}, language, nil
	}

	bodyToken := tokens[bodyIdx].Value
	body, err := postgresRoutineBodyText(bodyToken, "DO", options)
	if err != nil {
		return ast.RoutineBody{}, "", err
	}
	return parsePostgresRoutineBody(body, language, dollarQuoteDelimiter(bodyToken)), language, nil
}

func parsePostgresRoutineSQL(sql, dialect string, options lexer.Options, kind ast.RoutineKind) (*ast.RoutineNode, error) {
	tokens := tokenizePostgresRoutineSQL(sql, options)
	routine := ast.NewRoutine(sql, dialect, kind)
	routine.Name, routine.Parameters = parsePostgresRoutineHeader(sql, tokens, strings.ToUpper(string(kind)))
	start := postgresRoutineParametersEnd(tokens, strings.ToUpper(string(kind)))
	if start < 0 {
		return nil, fmt.Errorf("expected a routine parameter list")
	}
	header := tokens[start:]
	security, settings, err := parsePostgresRoutineClauses(header)
	if err != nil {
		return nil, err
	}
	routine.Security, routine.Settings = security, settings

	bodyToken, language := parsePostgresRoutineBodyClause(header, options)
	routine.Language = strings.ToLower(language)
	if bodyToken != "" {
		body, err := postgresRoutineBodyText(bodyToken, "CREATE "+strings.ToUpper(string(kind)), options)
		if err != nil {
			return nil, err
		}
		routine.Body = parsePostgresRoutineBody(body, routine.Language, dollarQuoteDelimiter(bodyToken))
	} else if bodySQL := parsePostgresSQLBody(sql, header); bodySQL != "" {
		routine.Body = parsePostgresRoutineBody(bodySQL, routine.Language, "")
	}
	return routine, nil
}

// postgresRoutineBodyText answers the body a routine's string literal holds:
// the text between the quotes, with the doubled quotes of `'...'` and the
// escapes of `E'...'` undone. The body is written back between dollar quotes,
// where neither is an escape, so a body kept with its quoting is a statement
// the server refuses (stokaro/ptah#3691). A literal whose closing quote is
// missing is refused here rather than read as a body. options are the string
// rules the token was read with.
func postgresRoutineBodyText(token, statement string, options lexer.Options) (string, error) {
	body, ok := lexer.StringValue(token, options)
	if !ok {
		return "", fmt.Errorf("unsupported %s body: %s is not a complete string literal", statement, abbreviatedToken(token))
	}
	return body, nil
}

// abbreviatedToken shortens a token for an error message.
func abbreviatedToken(token string) string {
	const limit = 40
	if len(token) <= limit {
		return token
	}
	return token[:limit] + "..."
}

func parsePostgresRoutineHeader(sql string, tokens []lexer.Token, keyword string) (name, parameters string) {
	for i, tok := range tokens {
		if !tok.MatchIdentifierValue(keyword) {
			continue
		}
		nameIdx := nextPostgresRoutineToken(tokens, i+1)
		if nameIdx == -1 {
			return "", ""
		}
		for j := nameIdx; j < len(tokens); j++ {
			if tokens[j].MatchOperatorValue("(") {
				name := strings.TrimSpace(sql[tokens[nameIdx].Start:tokens[j].Start])
				params := parsePostgresRoutineParameters(sql, tokens, j)
				return name, params
			}
		}
		return strings.TrimSpace(sql[tokens[nameIdx].Start:tokens[len(tokens)-1].Start]), ""
	}
	return "", ""
}

// parsePostgresRoutineClauses reads the SECURITY and SET clauses of a routine
// header on either side of a quoted body. It records the mode in upper case
// and each setting as `name=value` or `name FROM CURRENT`.
func parsePostgresRoutineClauses(tokens []lexer.Token) (security string, settings []string, err error) {
	for i := nextPostgresRoutineToken(tokens, 0); i != -1; i = nextPostgresRoutineToken(tokens, i+1) {
		switch {
		case tokens[i].MatchIdentifierValue("AS"):
			if body := nextPostgresRoutineToken(tokens, i+1); body != -1 && tokens[body].Type == lexer.TokenString {
				i = body
			}
		case tokens[i].MatchIdentifierValue("BEGIN"):
			return security, settings, nil
		case tokens[i].MatchIdentifierValue("EXTERNAL"):
			// The SQL standard's spelling of SECURITY, read as the CREATE
			// FUNCTION path reads it.
			if next := nextPostgresRoutineToken(tokens, i+1); next == -1 || !tokens[next].MatchIdentifierValue("SECURITY") {
				return "", nil, ptaherr.At(tokens[i].Start, fmt.Errorf("expected SECURITY after EXTERNAL"))
			}
		case tokens[i].MatchIdentifierValue("SECURITY"):
			modeIdx := nextPostgresRoutineToken(tokens, i+1)
			if modeIdx == -1 || tokens[modeIdx].Type != lexer.TokenIdentifier {
				return "", nil, ptaherr.At(tokens[i].Start, fmt.Errorf("expected a security mode after SECURITY"))
			}
			security, i = strings.ToUpper(tokens[modeIdx].Value), modeIdx
		case tokens[i].MatchIdentifierValue("SET"):
			var setting string
			if setting, i, err = postgresRoutineSetting(tokens, i); err != nil {
				return "", nil, err
			}
			settings = append(settings, setting)
		}
	}
	return security, settings, nil
}

// postgresRoutineParametersEnd returns the index after the parameter list that
// follows keyword, or -1 when there is none.
func postgresRoutineParametersEnd(tokens []lexer.Token, keyword string) int {
	keywordIdx := slices.IndexFunc(tokens, func(tok lexer.Token) bool { return tok.MatchIdentifierValue(keyword) })
	if keywordIdx == -1 {
		return -1
	}
	depth := 0
	for i := keywordIdx + 1; i < len(tokens); i++ {
		switch {
		case tokens[i].MatchOperatorValue("("):
			depth++
		case tokens[i].MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return i + 1
			}
		}
	}
	return -1
}

// postgresRoutineSetting reads the SET clause at setIdx and returns it with the
// index of its last token.
func postgresRoutineSetting(tokens []lexer.Token, setIdx int) (setting string, lastIdx int, err error) {
	nameIdx := nextPostgresRoutineToken(tokens, setIdx+1)
	if nameIdx == -1 || (tokens[nameIdx].Type != lexer.TokenIdentifier && !strings.HasPrefix(tokens[nameIdx].Value, `"`)) {
		return "", -1, ptaherr.At(tokens[setIdx].Start, fmt.Errorf("expected a routine setting name"))
	}
	name := tokens[nameIdx].Value
	opIdx := nextPostgresRoutineToken(tokens, nameIdx+1)
	switch {
	case opIdx != -1 && tokens[opIdx].MatchIdentifierValue("FROM"):
		currentIdx := nextPostgresRoutineToken(tokens, opIdx+1)
		if currentIdx == -1 || !tokens[currentIdx].MatchIdentifierValue("CURRENT") {
			return "", -1, fmt.Errorf("expected CURRENT after FROM in the %s routine setting", name)
		}
		return name + " FROM CURRENT", currentIdx, nil
	case opIdx != -1 && (tokens[opIdx].MatchOperatorValue("=") || tokens[opIdx].MatchIdentifierValue("TO")):
	default:
		return "", -1, fmt.Errorf("expected =, TO or FROM CURRENT in the %s routine setting", name)
	}
	var value strings.Builder
	lastIdx = opIdx
	for i := opIdx + 1; i < len(tokens); i++ {
		tok := tokens[i]
		if tok.Type == lexer.TokenEOF || tok.Type == lexer.TokenSemicolon ||
			tok.Type == lexer.TokenIdentifier && EndsSetting(tok.Value) {
			break
		}
		if !isPostgresRoutineTrivia(tok) {
			value.WriteString(tok.Value)
			lastIdx = i
		}
	}
	if value.Len() == 0 {
		return "", -1, fmt.Errorf("expected a value for the %s routine setting", name)
	}
	return name + "=" + value.String(), lastIdx, nil
}

func parsePostgresRoutineParameters(sql string, tokens []lexer.Token, openIdx int) string {
	depth := 0
	paramsStart := tokens[openIdx].End
	for i := openIdx; i < len(tokens); i++ {
		switch {
		case tokens[i].MatchOperatorValue("("):
			depth++
		case tokens[i].MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return strings.TrimSpace(sql[paramsStart:tokens[i].Start])
			}
		}
	}
	return ""
}

func quotedLanguage(tok lexer.Token, options lexer.Options) (string, bool) {
	if tok.Type != lexer.TokenString {
		return "", false
	}
	if strings.HasPrefix(tok.Value, `"`) {
		return sqlident.UnquoteDoubleQuoted(tok.Value), true
	}
	return lexer.StringValue(tok.Value, options)
}

func parsePostgresRoutineBodyClause(tokens []lexer.Token, options lexer.Options) (bodyToken, language string) {
	for i, tok := range tokens {
		if tok.MatchIdentifierValue("BEGIN") {
			break
		}
		if tok.MatchIdentifierValue("LANGUAGE") {
			if langIdx := nextPostgresRoutineToken(tokens, i+1); langIdx != -1 {
				language = tokens[langIdx].Value
				if value, ok := quotedLanguage(tokens[langIdx], options); ok {
					language = value
				}
			}
			continue
		}
		if tok.MatchIdentifierValue("AS") && bodyToken == "" {
			if bodyIdx := nextPostgresRoutineToken(tokens, i+1); bodyIdx != -1 && tokens[bodyIdx].Type == lexer.TokenString {
				bodyToken = tokens[bodyIdx].Value
			}
		}
	}
	return bodyToken, language
}

func parsePostgresSQLBody(sql string, tokens []lexer.Token) string {
	for _, tok := range tokens {
		if tok.MatchIdentifierValue("BEGIN") {
			return strings.TrimSpace(sql[tok.Start:postgresRoutineStatementEnd(sql, tokens)])
		}
	}
	return ""
}

func postgresRoutineStatementEnd(sql string, tokens []lexer.Token) int {
	for _, tok := range slices.Backward(tokens) {
		switch tok.Type {
		case lexer.TokenEOF, lexer.TokenWhitespace, lexer.TokenComment:
			continue
		case lexer.TokenSemicolon:
			return tok.Start
		default:
			return tok.End
		}
	}
	return len(sql)
}

// parsePostgresRoutineBody records a body as the routine writes it. What its
// statements are is the PostgreSQL owner's to read (dialect/postgres/pgroutine),
// through the runtime's routine body reader.
func parsePostgresRoutineBody(sql, language, delimiter string) ast.RoutineBody {
	return ast.RoutineBody{
		SQL:       sql,
		Delimiter: delimiter,
		Language:  strings.ToLower(language),
	}
}

// postgresRoutineTokenizer is the PostgreSQL routine sub-language tokenization
// boundary. It intentionally reuses the shared SQL token primitives for string,
// comment, and identifier handling, while keeping routine-body parsing separate
// from the generic SQL statement parser.
type postgresRoutineTokenizer struct {
	lexer *lexer.Lexer
}

func newPostgresRoutineTokenizer(sql string, options lexer.Options) postgresRoutineTokenizer {
	return postgresRoutineTokenizer{lexer: lexer.NewLexerWithOptions(sql, options)}
}

func (t postgresRoutineTokenizer) tokens() []lexer.Token {
	tokens := make([]lexer.Token, 0)
	for {
		tok := t.lexer.NextToken()
		tokens = append(tokens, tok)
		if tok.Type == lexer.TokenEOF {
			return tokens
		}
	}
}

func tokenizePostgresRoutineSQL(sql string, options lexer.Options) []lexer.Token {
	return newPostgresRoutineTokenizer(sql, options).tokens()
}

func nextPostgresRoutineToken(tokens []lexer.Token, startIdx int) int {
	for i := max(startIdx, 0); i < len(tokens); i++ {
		if !isPostgresRoutineTrivia(tokens[i]) && tokens[i].Type != lexer.TokenEOF {
			return i
		}
	}
	return -1
}

func isPostgresRoutineTrivia(tok lexer.Token) bool {
	return tok.Type == lexer.TokenWhitespace || tok.Type == lexer.TokenComment
}

func dollarQuoteDelimiter(value string) string {
	if !strings.HasPrefix(value, "$") {
		return ""
	}
	end := strings.Index(value[1:], "$")
	if end < 0 {
		return ""
	}
	return value[:end+2]
}

type syntax struct{}

func (syntax) Create(p routineext.Cursor, target string, start int) (ast.Node, error) {
	if target == "PROCEDURE" {
		sql, err := collectPostgresRoutineStatement(p, start)
		if err != nil {
			return nil, err
		}
		routine, err := parsePostgresRoutineSQL(sql, p.Dialect(), p.FamilyOptions(), ast.RoutineKindProcedure)
		if err != nil {
			// The statement is read again from its own text, so its offsets
			// count from its start.
			return nil, sourcepos.Shift(err, start)
		}
		return routine, nil
	}
	if target == "PROC" {
		return p.Fallback(target, start)
	}
	return p.Function(start)
}
func (syntax) Definer(p routineext.Cursor, start int) (ast.Node, error) {
	return p.DefinerFallback(start)
}
func attachFunctionBody(function *ast.CreateFunctionNode) {
	if function == nil {
		return
	}
	delimiter := ""
	if function.RoutineBody != nil {
		delimiter = function.RoutineBody.Delimiter
	}
	body := parsePostgresRoutineBody(function.Body, function.Language, delimiter)
	function.RoutineBody = &body
}
func collectPostgresRoutineStatement(p routineext.Cursor, statementStart int) (string, error) {
	blocks := compound.NewBlocks()
	for !p.AtEnd() {
		if err := p.CheckTimeout(); err != nil {
			return "", err
		}
		if p.Current().Type == lexer.TokenSemicolon && blocks.Depth() == 0 {
			sql := p.Statement(statementStart)
			p.Advance()
			return sql, nil
		}
		if blocks.Depth() > 0 || p.Current().MatchIdentifierValue("BEGIN") {
			blocks.Token(*p.Current())
		}
		p.Advance()
	}

	if blocks.Depth() > 0 {
		return "", ptaherr.At(p.Current().Start, fmt.Errorf("unterminated CREATE PROCEDURE body"))
	}
	return p.Fragment(statementStart, p.Previous().End), nil
}
func EndsSetting(value string) bool {
	switch strings.ToUpper(value) {
	case "SET", "AS", "LANGUAGE", "SECURITY", "IMMUTABLE", "STABLE", "VOLATILE",
		"RETURNS", "RETURN", "BEGIN", "STRICT", "PARALLEL", "COST", "ROWS",
		"WINDOW", "LEAKPROOF", "NOT", "CALLED", "EXTERNAL":
		return true
	default:
		return false
	}
}
