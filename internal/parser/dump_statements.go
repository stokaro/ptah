package parser

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlstored"
)

// ErrUnreadGatedStatement is the error the parser wraps for a trigger or a
// view a dump writes in an executable comment whose effect on the server it
// cannot tell. Stepped over, the object would be missing from the schema.
var ErrUnreadGatedStatement = errors.New("a statement in executable comments the reader cannot read as the server runs it")

type dumpDDL struct {
	kind, name string
	readable   bool
}

// dumpStatement identifies DDL from the significant tokens of the joined
// comments, so a quoted account with spaces is a single account.
func dumpStatement(statement string, server mysqlstored.Server) dumpDDL {
	scan := lexer.NewLexerWithOptions(statement, mysqlstored.LexerOptions(server))
	var tokens []lexer.Token
	for token := nextSignificantToken(scan); token.Type != lexer.TokenEOF; token = nextSignificantToken(scan) {
		tokens = append(tokens, token)
	}
	if len(tokens) >= 2 && tokens[0].MatchIdentifierValue("DROP") && tokens[1].MatchIdentifierValue("VIEW") {
		return dumpDDL{kind: "VIEW", readable: true}
	}
	if len(tokens) == 0 || !tokens[0].MatchIdentifierValue("CREATE") {
		return dumpDDL{}
	}
	definition, found, err := mysqlstored.Read(statement, tokens)
	if err == nil && found {
		return dumpDDL{kind: definition.Kind, name: definition.Name,
			readable: definition.Kind == "TRIGGER" || definition.Kind == "VIEW"}
	}
	if err != nil {
		for _, token := range tokens[1:] {
			if slices.ContainsFunc(definerObjectWords, token.MatchIdentifierValue) && !token.MatchIdentifierValue("SQL") {
				return dumpDDL{kind: strings.ToUpper(token.Value)}
			}
		}
	}
	return dumpDDL{}
}

// unwrapDumpStatements answers input with the markers of the executable
// comments a dump writes a trigger or a view in blanked to spaces, so the
// statement reads as the server runs it and every offset stays where it was.
// MySQL 26.10 and MariaDB 12.3 write
//
//	/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`localhost`*/ /*!50003 TRIGGER ... */;;
//	/*!50001 DROP VIEW IF EXISTS `v`*/;
//	/*!50001 CREATE ALGORITHM=UNDEFINED */
//	/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */
//	/*!50001 VIEW `v` AS select ... */;
//
// and a stand-in `/*!50001 CREATE VIEW v AS SELECT 1 AS id */` before the
// view, which the DROP VIEW then drops. A statement-level executable comment
// is otherwise stepped over whole, so the trigger and the view were missing
// from the schema, and a plan dropped them from a database that holds them.
//
// A comment the server does not run is blanked whole. Only a statement made of
// executable comments alone, whose text the server runs reads as one of those
// statements, is unwrapped, and one holding a comment whose effect cannot be
// told is left as written: [Parser.refuseGatedDumpStatement] refuses it.
//
// The comments inside a CREATE DATABASE or CREATE SCHEMA are unwrapped too,
// each where the server runs it, since `mysqldump --databases` writes the
// database's defaults in one: `CREATE DATABASE /*!32312 IF NOT EXISTS*/ `dv`
// /*!40100 DEFAULT CHARACTER SET latin1 */`. One whose effect cannot be told
// is left as written.
func unwrapDumpStatements(input, dialect string) string {
	if lexerOptions(dialect).ExecutableComments == lexer.ExecutableCommentsNone {
		return input
	}
	server := mysqlstored.Server{Dialect: dialect}
	lex := lexer.NewLexerWithOptions(input, lexerOptions(dialect))
	var out []byte
	var leading, inner []lexer.Token
	var words []string
	for {
		token := lex.NextToken()
		switch {
		case token.Type == lexer.TokenEOF || token.Type == lexer.TokenSemicolon:
			out = unwrapLeadingGates(out, input, server, leading)
			out = unwrapInnerGates(out, input, server, inner)
			leading, inner, words = nil, nil, nil
		case token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment:
		case isVersionGate(token) && len(words) == 0:
			leading = append(leading, token)
		case isVersionGate(token) && createsNamespace(words):
			inner = append(inner, token)
		case !isVersionGate(token):
			leading = nil
			words = append(words, strings.ToUpper(token.Value))
		}
		if token.Type == lexer.TokenEOF {
			break
		}
	}
	if out == nil {
		return input
	}
	return string(out)
}

// createsNamespace reports whether the words a statement opens with are
// CREATE DATABASE or CREATE SCHEMA.
func createsNamespace(words []string) bool {
	return len(words) >= 2 && words[0] == "CREATE" && (words[1] == "DATABASE" || words[1] == "SCHEMA")
}

// gateSpans answers the spans of gate to blank, the whole comment where the
// server does not run it and its markers where it does, the text the server
// runs, and whether its effect can be told.
func gateSpans(server mysqlstored.Server, gate lexer.Token) (spans [][2]int, run string, ok bool) {
	start, runs, err := mysqlstored.DumpComment(server, gate.Value)
	if err != nil {
		return nil, "", false
	}
	if !runs {
		return [][2]int{{gate.Start, gate.End}}, "", true
	}
	end := len(gate.Value) - len("*/")
	return [][2]int{{gate.Start, gate.Start + start}, {gate.Start + end, gate.End}}, gate.Value[start:end], true
}

// unwrapLeadingGates blanks the markers of gates, a statement made of them
// alone, in out, where what the server runs of them reads as a dump's
// statement and the effect of each can be told.
func unwrapLeadingGates(out []byte, input string, server mysqlstored.Server, gates []lexer.Token) []byte {
	var run strings.Builder
	var blanks [][2]int
	for _, gate := range gates {
		spans, text, ok := gateSpans(server, gate)
		if !ok {
			return out
		}
		run.WriteString(text + " ")
		blanks = append(blanks, spans...)
	}
	if !dumpStatement(run.String(), server).readable {
		return out
	}
	return blank(out, input, blanks)
}

// unwrapInnerGates blanks the markers of each of gates in out whose effect
// can be told.
func unwrapInnerGates(out []byte, input string, server mysqlstored.Server, gates []lexer.Token) []byte {
	var blanks [][2]int
	for _, gate := range gates {
		if spans, _, ok := gateSpans(server, gate); ok {
			blanks = append(blanks, spans...)
		}
	}
	return blank(out, input, blanks)
}

// blank writes spaces over spans in out, a copy of input made on first use.
func blank(out []byte, input string, spans [][2]int) []byte {
	if len(spans) == 0 {
		return out
	}
	if out == nil {
		out = []byte(input)
	}
	for _, span := range spans {
		for i := span[0]; i < span[1]; i++ {
			out[i] = ' '
		}
	}
	return out
}

// refuseGatedDumpStatement refuses a statement-level executable comment left
// as written whose text reads as a dump's trigger or view statement: one whose
// effect on the server cannot be told, such as a gate on a version after
// 50700 where the server's version is not known. Stepped over, the object
// would be missing from the schema.
func (p *Parser) refuseGatedDumpStatement(token lexer.Token) error {
	if !p.readsSessionSQLMode() || !isVersionGate(token) {
		return nil
	}
	var body strings.Builder
	appendBody := func(gate lexer.Token) {
		start, end, _ := executableCommentBody(gate.Value)
		body.WriteString(gate.Value[start:end])
		body.WriteByte(' ')
	}
	appendBody(token)
	scan := *p.lexer
	for {
		next := scan.NextToken()
		if next.Type == lexer.TokenWhitespace || next.Type == lexer.TokenComment {
			continue
		}
		if !isVersionGate(next) {
			break
		}
		appendBody(next)
	}
	ddl := dumpStatement(body.String(), mysqlstored.Server{Dialect: p.dialect})
	if ddl.kind == "" {
		return nil
	}
	name := ddl.kind
	if ddl.name != "" {
		name += fmt.Sprintf(" %q", ddl.name)
	}
	return ptaherr.At(token.Start, fmt.Errorf("%w: the executable comments define a %s whose definition or server version "+
		"cannot be resolved", ErrUnreadGatedStatement, name))
}

// definerObjectWords are the words after `CREATE DEFINER = account` that name
// the object; the account comes before the first of them.
var definerObjectWords = []string{"TRIGGER", "VIEW", "SQL", "FUNCTION", "PROCEDURE", "AGGREGATE", "EVENT"}

// skipDefinerClause steps over `DEFINER = account` before the object word of
// a trigger or a view, and reports whether one of those follows it; before
// any other object it leaves the cursor where it is. The account is not
// modeled for a trigger or a view, as it is not for a routine: a plan creates
// the object as the account that runs it.
func (p *Parser) skipDefinerClause() bool {
	scan := *p.lexer
	next := p.current
	for next.Type != lexer.TokenEOF && next.Type != lexer.TokenSemicolon &&
		!slices.ContainsFunc(definerObjectWords, next.MatchIdentifierValue) {
		next = nextSignificantToken(&scan)
	}
	if !next.MatchIdentifierValue("TRIGGER") && !next.MatchIdentifierValue("VIEW") && !next.MatchIdentifierValue("SQL") {
		return false
	}
	for p.current.Start != next.Start {
		p.advance()
	}
	return true
}

// parseCreateDefinerObject reads `CREATE DEFINER = account` and the trigger or
// view after it, or hands a routine to the routine grammar, which reads the
// DEFINER clause itself.
func (p *Parser) parseCreateDefinerObject(statementStart int) (ast.Node, error) {
	if !p.skipDefinerClause() {
		return p.parseCreateDefinerRoutine(statementStart)
	}
	switch {
	case p.current.MatchIdentifierValue("TRIGGER"):
		return p.parseCreateTrigger(statementStart)
	case p.current.MatchIdentifierValue("SQL"):
		return p.parseCreateSQLSecurityView()
	default:
		return p.parseCreateView()
	}
}

// parseCreateAlgorithmView reads `CREATE ALGORITHM = UNDEFINED`, as a dump
// writes it before a view, and the view after it. UNDEFINED lets the server
// choose, as a view that states no algorithm does. MERGE and TEMPTABLE are
// refused: the schema model has no place for the algorithm, and dropping it
// would create the view with another one.
func (p *Parser) parseCreateAlgorithmView(statementStart int) (ast.Node, error) {
	if p.target.known && !p.target.viewSQLSecurity {
		return nil, p.refuseHead(p.current.Start, "CREATE", "ALGORITHM", "unsupported CREATE target: %s")
	}
	p.advance()
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("=") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected = after CREATE ALGORITHM, got %s", p.current.Value))
	}
	p.advance()
	p.skipWhitespace()
	algorithm := strings.ToUpper(p.current.Value)
	if !p.current.MatchIdentifierValue("UNDEFINED") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("%w: a view with ALGORITHM=%s: the schema model keeps no view "+
			"algorithm, so only UNDEFINED, which lets the server choose, is read", ptaherr.ErrUnsupportedFeature, algorithm))
	}
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("DEFINER") {
		return p.parseCreateDefinerObject(statementStart)
	}
	if p.current.MatchIdentifierValue("SQL") {
		return p.parseCreateSQLSecurityView()
	}
	return p.parseCreateView()
}

// SourceDefiner names the account in a MySQL schema statement. It is
// independent of SQL SECURITY, which decides whose rights the body uses.
func (p *Parser) SourceDefiner(node ast.Node) string { return p.sourceDefiners[node] }

func (p *Parser) recordSourceDefiner(nodes []ast.Node, start int) {
	if !p.readsSessionSQLMode() || len(nodes) != 1 {
		return
	}
	switch nodes[0].(type) {
	case *ast.CreateViewNode, *ast.CreateFunctionNode, *ast.RoutineNode, *ast.CreateTriggerNode:
	default:
		return
	}
	text := p.input[start:min(p.current.Start, len(p.input))]
	def, ok, err := mysqlstored.Statement(mysqlstored.Server{Dialect: p.dialect}, text)
	if err != nil || !ok || def.Definer == nil || def.Definer.User.MatchIdentifierValue("CURRENT_USER") {
		return
	}
	host := "%"
	if def.Definer.Host != nil {
		host = mysqlstored.Unquote(*def.Definer.Host)
	}
	if p.sourceDefiners == nil {
		p.sourceDefiners = make(map[ast.Node]string)
	}
	p.sourceDefiners[nodes[0]] = mysqlstored.Unquote(def.Definer.User) + "@" + host
}
