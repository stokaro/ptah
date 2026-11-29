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

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/feature/synonym"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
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
// as an HCL label does; the target keeps its source text, since the owner
// compares targets without their quoting and case.
func createSynonym(target string, claim sqlext.Claim) (sqlext.Value, error) {
	t := newTokens(target, claim)
	if err := t.words("CREATE"); err != nil {
		return sqlext.Value{}, err
	}
	if t.keyword("OR") && target == platform.SQLServer {
		return sqlext.Value{}, ptaherr.At(t.position(), fmt.Errorf(
			"sqlserver has no CREATE OR REPLACE SYNONYM (Msg 102); write CREATE SYNONYM, after DROP SYNONYM IF EXISTS where the synonym may exist"))
	}
	if t.keyword("OR") {
		if err := t.words("OR", "REPLACE"); err != nil {
			return sqlext.Value{}, err
		}
	}
	if err := t.words("SYNONYM"); err != nil {
		return sqlext.Value{}, err
	}
	schema, name, err := t.qualifiedName()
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
// double-quoted one without its quotes.
func (t *tokens) part(label string) (string, error) {
	token := t.current()
	switch {
	case token.Type == lexer.TokenIdentifier && len(token.Value) >= 2 && strings.HasPrefix(token.Value, "[") && strings.HasSuffix(token.Value, "]"):
		t.pos++
		return strings.ReplaceAll(token.Value[1:len(token.Value)-1], "]]", "]"), nil
	case token.Type == lexer.TokenIdentifier:
		t.pos++
		return token.Value, nil
	case token.Type == lexer.TokenString && len(token.Value) >= 2 && strings.HasPrefix(token.Value, `"`) && strings.HasSuffix(token.Value, `"`):
		t.pos++
		return strings.ReplaceAll(token.Value[1:len(token.Value)-1], `""`, `"`), nil
	default:
		return "", ptaherr.At(t.position(), fmt.Errorf("expected %s, got %s", label, token.Value))
	}
}

// dot reports whether the current token is the dot between name parts.
func (t *tokens) dot() bool {
	token := t.current()
	return token.MatchOperatorValue(".")
}

// qualifiedName reads the synonym's name with an optional schema.
func (t *tokens) qualifiedName() (schema, name string, err error) {
	first, err := t.part("synonym name")
	if err != nil {
		return "", "", err
	}
	token := t.current()
	if !token.MatchOperatorValue(".") {
		return "", first, nil
	}
	t.pos++
	name, err = t.part("synonym name after schema")
	return first, name, err
}

// target reads the synonym's target, a dotted name of plain, bracket-quoted
// or double-quoted parts, and refuses any text after it. An Oracle target is
// [schema.]object, and an @ after it names a database link, which a
// declaration has no place for. A SQL Server target is a name of up to four
// parts, where a part may be empty ([srv]..[dbo].[t]), and has no place for an
// @. The target keeps its source text.
func (t *tokens) target(dialect string) (string, error) {
	start := t.current()
	if start.Type == lexer.TokenEOF {
		return "", ptaherr.At(t.position(), fmt.Errorf("expected the synonym's target"))
	}
	parts := 2
	if dialect == platform.SQLServer {
		parts = 4
	}
	if _, err := t.part("the synonym's target"); err != nil {
		return "", err
	}
	for read := 1; read < parts && t.dot(); read++ {
		t.pos++
		if dialect == platform.SQLServer && t.dot() {
			continue
		}
		if _, err := t.part("the synonym's target after its schema"); err != nil {
			return "", err
		}
	}
	end := t.tokens[t.pos-1]
	token := t.current()
	switch {
	case token.Type == lexer.TokenEOF:
		return t.text[start.Start:end.End], nil
	case token.MatchOperatorValue("@") && dialect == platform.SQLServer:
		return "", ptaherr.At(t.position(), fmt.Errorf("a synonym's target is a name of up to four parts, and @ is not part of one"))
	case token.MatchOperatorValue("@"):
		return "", ptaherr.At(t.position(), fmt.Errorf("a synonym through a database link is not read: a declaration has no place for the link"))
	default:
		return "", ptaherr.At(t.position(), fmt.Errorf("expected the end of the statement after the synonym's target, got %s", token.Value))
	}
}
