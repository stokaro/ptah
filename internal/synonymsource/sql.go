// Package synonymsource reads the synonyms of package synonym from an Oracle
// or SQL Server SQL document, so the CREATE SYNONYM statements `ptah schema
// inspect --format sql` writes read back as a desired schema. The Go and HCL
// sources live with the owner; this one needs the shared lexer, which the
// owner's public package does not import.
package synonymsource

import (
	"context"
	"fmt"
	"strings"
	"unicode"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/feature/synonym"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// The SQL patterns, each consulted on an Oracle or a SQL Server document
// alone.
const (
	createPattern  = "create-synonym"
	replacePattern = "replace-synonym"
)

// SQL reads CREATE [OR REPLACE] SYNONYM [schema.]name FOR target in an Oracle
// document, and CREATE SYNONYM [schema.]name FOR target in a SQL Server one. A
// document claims to describe every synonym of the schema, as an HCL document
// and a Go declaration do, so a synonym the database holds and the document
// leaves out is one the plan drops.
//
// A public synonym, an editionable one and one through a database link are not
// read: the first two open with words no pattern matches, and the shared
// grammar refuses them, and the third is refused here, since a declaration has
// no place for the link. SQL Server has no OR REPLACE and no OR ALTER for a
// synonym and answers either with Msg 102, so a SQL Server document that
// writes OR REPLACE is refused rather than read.
//
// A SQL Server statement ends at a semicolon or at a GO line, as the shared
// reader reads every other statement. A word after the target is a statement
// that has neither, and is refused rather than read as part of the target.
func SQL() sqlext.Extension {
	return sqlext.Extension{Owner: synonym.Owner, Targets: []string{platform.Oracle, platform.SQLServer}, Kinds: []schemaext.Kind{synonym.Kind},
		Patterns: []sqlext.Pattern{
			{Name: createPattern, Site: sqlext.Statement, Words: []string{"CREATE", "SYNONYM"}, Targeted: true},
			{Name: replacePattern, Site: sqlext.Statement, Words: []string{"CREATE", "OR", "REPLACE", "SYNONYM"}, Targeted: true},
		},
		Parser: sqlParser{},
		Coverage: func(sqlext.CoverageRequest) (schemaext.Coverage, error) {
			return synonym.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)
		},
	}
}

type sqlParser struct{}

// ParseSQL reads each claimed statement in source order.
func (sqlParser) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	if ctx == nil {
		return sqlext.Result{}, fmt.Errorf("%w: synonym SQL requires a context", schemaext.ErrInvalidValue)
	}
	target := platform.NormalizeDialect(request.Target)
	result := sqlext.Result{Values: make([]sqlext.Value, 0, len(request.Claims))}
	for _, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return sqlext.Result{}, err
		}
		value, err := createSynonym(target, claim)
		if err != nil {
			return sqlext.Result{}, err
		}
		result.Values = append(result.Values, value)
	}
	return result, ctx.Err()
}

// createSynonym reads one CREATE [OR REPLACE] SYNONYM statement of a document
// for target. The name keeps its spelling, a quoted part without its quotes,
// as an HCL label does, and so does each part of the target. On Oracle a
// quoted part that no unquoted spelling reaches keeps its quotes, as the name
// of every other object does.
func createSynonym(target string, claim sqlext.Claim) (sqlext.Value, error) {
	t := newTokens(target, claim)
	if err := t.words("CREATE"); err != nil {
		return sqlext.Value{}, err
	}
	if t.keyword("OR") && target == platform.SQLServer {
		return sqlext.Value{}, ptaherr.At(t.position(), fmt.Errorf(
			"sqlserver has no CREATE OR REPLACE SYNONYM (Msg 102); write CREATE SYNONYM: the document declares the synonym, "+
				"and a plan drops and creates it where the database holds it with another target"))
	}
	if t.keyword("OR") {
		if err := t.words("OR", "REPLACE"); err != nil {
			return sqlext.Value{}, err
		}
	}
	if err := t.words("SYNONYM"); err != nil {
		return sqlext.Value{}, err
	}
	schema, name, err := t.qualifiedName(target)
	if err != nil {
		return sqlext.Value{}, err
	}
	if err := t.words("FOR"); err != nil {
		return sqlext.Value{}, err
	}
	stands, err := t.target(target)
	if err != nil {
		return sqlext.Value{}, err
	}
	declared := synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: schema, Name: name, Target: stands}}
	if err := synonym.ValidateDesired(&declared); err != nil {
		return sqlext.Value{}, ptaherr.At(claim.Offset, err)
	}
	return sqlext.Value{
		Statement: &synonym.Operation{Action: synonym.Create, Synonym: declared},
		Objects:   []schemaext.Object{synonym.DesiredObject(declared)},
	}, nil
}

// tokens reads one claimed statement with its target's lexical rules.
type tokens struct {
	text   string
	offset int
	tokens []lexer.Token
	pos    int
}

func newTokens(target string, claim sqlext.Claim) *tokens {
	t := &tokens{text: claim.Text, offset: claim.Offset}
	scan := lexer.NewLexerWithOptions(t.text, dialectlexer.Options(target))
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			t.tokens = append(t.tokens, token)
		}
	}
	if len(t.tokens) > 0 && t.tokens[len(t.tokens)-1].Type == lexer.TokenSemicolon {
		t.tokens = t.tokens[:len(t.tokens)-1]
	}
	return t
}

func (t *tokens) current() lexer.Token {
	if t.pos >= len(t.tokens) {
		return lexer.Token{Type: lexer.TokenEOF, Start: len(t.text), End: len(t.text)}
	}
	return t.tokens[t.pos]
}

func (t *tokens) keyword(word string) bool {
	token := t.current()
	return token.MatchIdentifierValue(word)
}

// dot reports whether the current token is the dot between name parts.
func (t *tokens) dot() bool {
	token := t.current()
	return token.MatchOperatorValue(".")
}

func (t *tokens) position() int { return t.offset + t.current().Start }

func (t *tokens) words(words ...string) error {
	for _, word := range words {
		if !t.keyword(word) {
			return ptaherr.At(t.position(), fmt.Errorf("expected %s, got %s", word, t.current().Value))
		}
		t.pos++
	}
	return nil
}

// part reads one name part: an identifier as written, or a bracket-quoted or
// double-quoted one without its quotes. On Oracle, which stores an unquoted
// name in upper case and a quoted one as written, it is read as the name that
// addresses the object ([sqlident.CatalogName], [sqlident.UnquotedName]).
//
// A SQL Server identifier may hold @, # and $ after its first character, as
// t@x does, and the server stores it as one name, [t@x]. The lexer splits it
// at an @ and at a #, so the part takes the tokens that touch it and hold only
// such characters.
func (t *tokens) part(dialect, label string) (string, error) {
	token := t.current()
	switch {
	case token.Type == lexer.TokenIdentifier && len(token.Value) >= 2 && strings.HasPrefix(token.Value, "[") && strings.HasSuffix(token.Value, "]"):
		t.pos++
		return strings.ReplaceAll(token.Value[1:len(token.Value)-1], "]]", "]"), nil
	case token.Type == lexer.TokenIdentifier:
		t.pos++
		value, end := token.Value, token.End
		for dialect == platform.SQLServer && t.continuesIdentifier(end) {
			value, end = value+t.current().Value, t.current().End
			t.pos++
		}
		return sqlident.UnquotedName(dialect, value), nil
	case token.Type == lexer.TokenString && len(token.Value) >= 2 && strings.HasPrefix(token.Value, `"`) && strings.HasSuffix(token.Value, `"`):
		t.pos++
		return sqlident.CatalogName(dialect, strings.ReplaceAll(token.Value[1:len(token.Value)-1], `""`, `"`)), nil
	default:
		return "", ptaherr.At(t.position(), fmt.Errorf("expected %s, got %s", label, token.Value))
	}
}

// continuesIdentifier reports whether the current token starts where an
// unquoted SQL Server identifier ends, at end, and holds only characters such
// an identifier may hold after its first one: letters, digits, _, @, # and $.
func (t *tokens) continuesIdentifier(end int) bool {
	token := t.current()
	if token.Start != end || token.Value == "" {
		return false
	}
	if token.Type != lexer.TokenIdentifier && !token.MatchOperatorValue("@") && !token.MatchOperatorValue("#") && !token.MatchOperatorValue("$") {
		return false
	}
	for _, r := range token.Value {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("_@#$", r) {
			return false
		}
	}
	return true
}

// qualifiedName reads the synonym's name with an optional schema.
func (t *tokens) qualifiedName(dialect string) (schema, name string, err error) {
	first, err := t.part(dialect, "synonym name")
	if err != nil {
		return "", "", err
	}
	token := t.current()
	if !token.MatchOperatorValue(".") {
		return "", first, nil
	}
	t.pos++
	name, err = t.part(dialect, "synonym name after schema")
	return first, name, err
}

// target reads the synonym's target, a dotted name of plain, bracket-quoted
// or double-quoted parts, and refuses any text after it. An Oracle target is
// [schema.]object, and an @ after it names a database link, which a
// declaration has no place for. A SQL Server target is a name of up to four
// parts, where a middle part may be empty, as srv..dbo.t names no database.
//
// Each part is read as a token, so a comment between two parts is no part of
// the name, and the target is written as [synonym.DeclaredTargetFor] writes the
// parts. A word after the target is a statement that did not end: a SQL
// Server statement ends at a semicolon or at a GO line.
func (t *tokens) target(dialect string) (string, error) {
	if t.current().Type == lexer.TokenEOF {
		return "", ptaherr.At(t.position(), fmt.Errorf("expected the synonym's target"))
	}
	limit := 2
	if dialect == platform.SQLServer {
		limit = 4
	}
	first, err := t.part(dialect, "the synonym's target")
	if err != nil {
		return "", err
	}
	parts := []string{first}
	for len(parts) < limit && t.dot() {
		t.pos++
		if dialect == platform.SQLServer && t.dot() {
			parts = append(parts, "")
			continue
		}
		next, err := t.part(dialect, "the synonym's target after its schema")
		if err != nil {
			return "", err
		}
		parts = append(parts, next)
	}
	token := t.current()
	switch {
	case parts[len(parts)-1] == "":
		return "", ptaherr.At(t.position(), fmt.Errorf("expected the synonym's target after its schema, got %s", token.Value))
	case token.Type == lexer.TokenEOF:
		var placed [4]string
		copy(placed[4-len(parts):], parts)
		return synonym.DeclaredTargetFor(dialect, placed), nil
	case token.MatchOperatorValue("@") && dialect != platform.SQLServer:
		return "", ptaherr.At(t.position(), fmt.Errorf("a synonym through a database link is not read: a declaration has no place for the link"))
	}
	ending := "a semicolon"
	if dialect == platform.SQLServer {
		ending = "a semicolon or a GO line"
	}
	return "", ptaherr.At(t.position(), fmt.Errorf(
		"expected the end of the statement after the synonym's target, got %s; end the statement with %s", token.Value, ending))
}
