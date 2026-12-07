package parser

import (
	"errors"
	"fmt"
	"maps"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlstored"
	"ptah.run/internal/sqlmode"
)

// ErrUnreadSQLMode is the error the parser wraps for a stored routine or a
// trigger that follows a `SET sql_mode` it cannot read: a value that is not a
// string literal, a user variable it read, or the session's own mode. MySQL
// and MariaDB keep the mode of the session that created the object, so a
// guess would create it under another mode.
var ErrUnreadSQLMode = errors.New("a stored object created under a sql_mode the reader cannot read")

// sessionMode is the sql_mode the document's SET statements leave the
// session in, as the reader reads them.
type sessionMode struct {
	// stated reports that a SET the reader read named the mode.
	stated bool
	// mode is the mode that SET named, where stated.
	mode string
	// unread is the text of the SET that decides the mode where the reader
	// cannot read it, and empty otherwise.
	unread string
}

// readsSessionSQLMode reports whether the document's dialect keeps the
// session's sql_mode with a stored routine or a trigger. The dialects whose
// lexer runs MySQL's executable comments are the MySQL family, which does.
func (p *Parser) readsSessionSQLMode() bool {
	return lexerOptions(p.dialect).ExecutableComments != lexer.ExecutableCommentsNone
}

// parseSessionStatement reads a statement that changes the session the
// document's later statements run in, and reports whether it read one: a SET
// on a dialect that keeps the session's sql_mode with a routine or a trigger,
// or a search_path statement where the grammar has one. Any other statement
// is the caller's.
func (p *Parser) parseSessionStatement(keyword string) (read bool, err error) {
	if keyword == "SET" && p.readsSessionSQLMode() {
		p.readPlainSet()
		return true, nil
	}
	return p.parseSearchPathStatement(keyword)
}

// readGatedSet reads a `SET` inside an executable comment at statement level,
// as mysqldump and mariadb-dump write it: `/*!50003 SET sql_mode = '...' */`.
// A comment the server does not run sets nothing. One whose effect cannot be
// told and that names sql_mode leaves the mode unread.
func (p *Parser) readGatedSet(token lexer.Token) {
	if !p.readsSessionSQLMode() || !isVersionGate(token) {
		return
	}
	tokens, err := mysqlstored.Tokens(mysqlstored.Server{Dialect: p.dialect}, token.Value)
	if err != nil {
		if strings.Contains(strings.ToLower(token.Value), "sql_mode") {
			p.session = sessionMode{unread: token.Value}
		}
		return
	}
	if len(tokens) > 0 && tokens[0].MatchIdentifierValue("SET") {
		p.readSet(tokens[1:], token.Value)
	}
}

// readPlainSet reads a SET statement to its end, short of the semicolon, for
// the sql_mode it sets. It contributes no node, as the skipped SET did.
func (p *Parser) readPlainSet() {
	start := p.current.Start
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		p.advance()
	}
	text := p.input[start:min(p.current.Start, len(p.input))]
	tokens, err := mysqlstored.Tokens(mysqlstored.Server{Dialect: p.dialect}, text)
	if err != nil {
		if strings.Contains(strings.ToLower(text), "sql_mode") {
			p.session = sessionMode{unread: text}
		}
		return
	}
	p.readSet(tokens[1:], text)
}

// readSet applies the assignments of a SET statement, the tokens after SET, to
// the session's mode and to the user variables that hold one.
//
// Measured on MySQL 26.10 and MariaDB 12.3: every value is read against the
// state before the statement, so `SET sql_mode = 'TRADITIONAL', @y =
// @@sql_mode` saves the mode the session had, and `SET @x = 'A', sql_mode =
// @x` fails on a NULL; and a scope word holds for the assignments after it
// that name none, so `SET GLOBAL max_connect_errors = 101, sql_mode = 'A'`
// leaves the session's mode alone, where an @@GLOBAL. prefix holds for its
// own assignment only.
func (p *Parser) readSet(tokens []lexer.Token, text string) {
	next := p.session
	saved := make(map[string]sessionMode)
	scope := "SESSION"
	for _, part := range splitAssignments(tokens) {
		at, width := assignmentOperator(part)
		if at < 0 {
			continue
		}
		name, named, carried := assignmentTarget(part[:at])
		if carried {
			scope = named
		}
		if named == "" {
			named = scope
		}
		value := p.modeOf(part[at+width:], text)
		switch {
		case strings.HasPrefix(name, "@"):
			saved[name[1:]] = value
		case name == "sql_mode" && named == "SESSION":
			next = value
		}
	}
	p.session = next
	if p.savedModes == nil {
		p.savedModes = make(map[string]sessionMode)
	}
	maps.Copy(p.savedModes, saved)
}

// modeOf is the mode a SET value names: a string literal, the session's own
// mode, or a user variable the document set. Anything else is unread.
func (p *Parser) modeOf(value []lexer.Token, text string) sessionMode {
	name := joinedName(value)
	switch {
	case len(value) == 1 && value[0].Type == lexer.TokenString:
		return sessionMode{stated: true, mode: mysqlstored.Unquote(value[0])}
	case name == "@@sql_mode" || name == "@@session.sql_mode" || name == "@@local.sql_mode":
		return p.session
	case strings.HasPrefix(name, "@") && !strings.HasPrefix(name, "@@"):
		if mode, ok := p.savedModes[name[1:]]; ok {
			return mode
		}
	}
	return sessionMode{unread: text}
}

// splitAssignments splits the assignments of a SET at the commas outside
// parentheses.
func splitAssignments(tokens []lexer.Token) [][]lexer.Token {
	var parts [][]lexer.Token
	depth, start := 0, 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case token.MatchOperatorValue(",") && depth == 0:
			parts = append(parts, tokens[start:i])
			start = i + 1
		}
	}
	return append(parts, tokens[start:])
}

// assignmentOperator answers where the `=` or `:=` of an assignment is and
// how many tokens it takes, or -1.
func assignmentOperator(part []lexer.Token) (at, width int) {
	for i, token := range part {
		if token.MatchOperatorValue("=") {
			return i, 1
		}
		if token.MatchOperatorValue(":") && i+1 < len(part) && part[i+1].MatchOperatorValue("=") {
			return i, 2
		}
	}
	return -1, 0
}

// assignmentTarget names what an assignment sets, in lower case: a system
// variable without its scope, or a user variable with its @. scope is the
// scope the assignment names, SESSION or GLOBAL (which stands for PERSIST
// too), and empty where it names none; carried reports a scope word, which
// holds for the assignments after it, where an @@ prefix does not.
func assignmentTarget(target []lexer.Token) (name, scope string, carried bool) {
	if len(target) > 1 && target[0].Type == lexer.TokenIdentifier {
		switch strings.ToUpper(target[0].Value) {
		case "SESSION", "LOCAL":
			scope, target, carried = "SESSION", target[1:], true
		case "GLOBAL", "PERSIST", "PERSIST_ONLY":
			scope, target, carried = "GLOBAL", target[1:], true
		}
	}
	name = joinedName(target)
	if rest, ok := strings.CutPrefix(name, "@@"); ok {
		qualifier, variable, qualified := strings.Cut(rest, ".")
		switch {
		case !qualified:
			return rest, "SESSION", false
		case qualifier == "session" || qualifier == "local":
			return variable, "SESSION", false
		default:
			return variable, "GLOBAL", false
		}
	}
	return name, scope, carried
}

// joinedName is the text of tokens, each quoted name unquoted, in lower case
// and without the space between them: `@@SESSION.sql_mode` is
// "@@session.sql_mode" and “ `sql_mode` “ is "sql_mode".
func joinedName(tokens []lexer.Token) string {
	var b strings.Builder
	for _, token := range tokens {
		if token.Type == lexer.TokenIdentifier {
			b.WriteString(mysqlstored.Unquote(token))
			continue
		}
		b.WriteString(token.Value)
	}
	return strings.ToLower(b.String())
}

// carrySessionMode gives each routine and trigger of nodes the mode the
// session is in, where a SET stated one, and refuses one created under a mode
// the reader could not read. start is where the statement begins.
//
// A mode naming ANSI_QUOTES or NO_BACKSLASH_ESCAPES changes how the server
// reads the statement's text, and the reader lexes it without them, so a
// statement under one that holds a double quote or a backslash is refused
// rather than read as other text.
func (p *Parser) carrySessionMode(nodes []ast.Node, start int) error {
	if !p.readsSessionSQLMode() {
		return nil
	}
	for _, node := range nodes {
		set, kind := sqlModeSetter(node)
		if set == nil {
			continue
		}
		if p.session.unread != "" {
			return ptaherr.At(start, fmt.Errorf("%w: the %s follows `%s`, whose sql_mode is not a string literal, a user "+
				"variable the document sets, or the session's own: write the mode as a literal",
				ErrUnreadSQLMode, kind, strings.TrimSpace(p.session.unread)))
		}
		if !p.session.stated {
			continue
		}
		text := p.input[start:min(p.current.Start, len(p.input))]
		for _, lexical := range []struct{ mode, char string }{
			{sqlmode.AnsiQuotes, `"`}, {sqlmode.NoBackslashEscapes, `\`},
		} {
			if sqlmode.Has(p.session.mode, lexical.mode) && strings.Contains(text, lexical.char) {
				return ptaherr.At(start, fmt.Errorf("%w: the %s is created under sql_mode %q, whose %s changes what %s "+
					"means in its text, and Ptah reads the statement without that mode", ErrUnreadSQLMode, kind, p.session.mode,
					lexical.mode, lexical.char))
			}
		}
		set(new(sqlmode.Held(p.session.mode)))
	}
	return nil
}

// sqlModeSetter answers how to set the sql_mode of node and what it is, where
// node is a routine or a trigger.
func sqlModeSetter(node ast.Node) (func(*string), string) {
	switch n := node.(type) {
	case *ast.CreateTriggerNode:
		return func(mode *string) { n.SQLMode = mode }, "trigger"
	case *ast.CreateFunctionNode:
		return func(mode *string) { n.SQLMode = mode }, "function"
	case *ast.RoutineNode:
		return func(mode *string) { n.SQLMode = mode }, string(n.Kind)
	}
	return nil, ""
}
