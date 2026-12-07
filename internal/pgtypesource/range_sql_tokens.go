package pgtypesource

import (
	"cmp"
	"fmt"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/sqlext"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// rangeTokens reads one claimed statement with the target's lexical rules.
// Expressions keep their source text; names keep the spelling the server sees.
type rangeTokens struct {
	target    string
	text      string
	offset    int
	selection sqlext.Selection
	options   lexer.Options
	tokens    []lexer.Token
	pos       int
}

func newRangeTokens(target string, claim sqlext.Claim) *rangeTokens {
	t := &rangeTokens{target: platform.NormalizeDialect(target), text: claim.Text, offset: claim.Offset, selection: claim.Selection}
	if t.target != "" {
		t.options = dialectlexer.Options(t.target)
	}
	scan := lexer.NewLexerWithOptions(t.text, t.options)
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			t.tokens = append(t.tokens, token)
		}
	}
	if len(t.tokens) > 0 && t.tokens[len(t.tokens)-1].Type == lexer.TokenSemicolon {
		t.tokens = t.tokens[:len(t.tokens)-1]
	}
	if t.target == "" {
		t.options.BackslashEscapes = true
	}
	return t
}

func (t *rangeTokens) current() lexer.Token {
	if t.pos >= len(t.tokens) {
		return lexer.Token{Type: lexer.TokenEOF, Start: len(t.text), End: len(t.text)}
	}
	return t.tokens[t.pos]
}

func (t *rangeTokens) keyword(word string) bool {
	token := t.current()
	return token.MatchIdentifierValue(word)
}

func (t *rangeTokens) operator(word string) bool {
	token := t.current()
	return token.MatchOperatorValue(word)
}

func (t *rangeTokens) words(words ...string) error {
	for _, word := range words {
		if !t.keyword(word) {
			return ptaherr.At(t.offset+t.current().Start, fmt.Errorf("expected %s", word))
		}
		t.pos++
	}
	return nil
}

func (t *rangeTokens) end() error {
	if t.current().Type != lexer.TokenEOF {
		return ptaherr.At(t.offset+t.current().Start, fmt.Errorf("unexpected %s", t.current().Value))
	}
	return nil
}

func (t *rangeTokens) name(label string) (string, error) {
	token := t.current()
	switch {
	case token.Type == lexer.TokenIdentifier:
		t.pos++
		switch t.target {
		case platform.Postgres, platform.YugabyteDB:
			return identifier.ComparisonASCIIInsensitive.IdentityKey(token.Value), nil
		case platform.CockroachDB:
			return identifier.ComparisonUnicodeInsensitive.IdentityKey(token.Value), nil
		default:
			return token.Value, nil
		}
	case token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`):
		if len(token.Value) < 2 || !strings.HasSuffix(token.Value, `"`) || strings.Contains(strings.ReplaceAll(token.Value[1:len(token.Value)-1], `""`, ""), `"`) {
			return "", ptaherr.At(t.offset+token.Start, fmt.Errorf("expected a closed quoted %s", label))
		}
		t.pos++
		return strings.ReplaceAll(token.Value[1:len(token.Value)-1], `""`, `"`), nil
	default:
		return "", ptaherr.At(t.offset+token.Start, fmt.Errorf("expected %s", label))
	}
}

// reference reads the name a statement finds a type or a domain by. A name of
// one part names one in the schema the document selected before the
// statement, and is refused after a selection the reader cannot follow.
func (t *rangeTokens) reference() (objectidentity.ID, error) {
	return t.referenceCreatedIn("")
}

// createdReference reads the name a statement gives the type or the domain it
// creates: [rangeTokens.reference], where after a search path of several
// schemas a name of one part takes the schema the server creates it in
// ([sqlext.Selection.Created]).
//
// Measured on PostgreSQL 19 with psql: after `SET search_path TO app`,
// `CREATE DOMAIN d AS int` creates app.d, and after `CREATE SCHEMA app; SET
// search_path TO app, public` it creates app.d too.
func (t *rangeTokens) createdReference() (objectidentity.ID, error) {
	return t.referenceCreatedIn(t.selection.Created)
}

// referenceCreatedIn reads a type's name, a name of one part taking created
// where it is set, and the selection otherwise.
func (t *rangeTokens) referenceCreatedIn(created string) (objectidentity.ID, error) {
	start := t.offset + t.current().Start
	first, err := t.name("range type name")
	if err != nil {
		return objectidentity.ID{}, err
	}
	schema, name := "", first
	if t.operator(".") {
		t.pos++
		name, err = t.name("range name after schema")
		if err != nil {
			return objectidentity.ID{}, err
		}
		schema = first
	}
	selected := cmp.Or(created, t.selection.Written)
	if schema == "" && created == "" && t.selection.Refusal != nil {
		return objectidentity.ID{}, ptaherr.At(start, t.selection.Refusal)
	}
	if schema == "" && selected != "" {
		if schema, err = newRangeTokens(t.target, sqlext.Claim{Text: selected, Offset: start}).name("selected schema"); err != nil {
			return objectidentity.ID{}, err
		}
	}
	return pgtype.Ref(pgtype.RangeKind, schema, name), nil
}

func (t *rangeTokens) punctuation(text string) error {
	if !t.operator(text) {
		return ptaherr.At(t.offset+t.current().Start, fmt.Errorf("expected %q", text))
	}
	t.pos++
	return nil
}

func (t *rangeTokens) optionValue(name string) (string, error) {
	start, end, depth := t.current().Start, t.current().Start, 0
	for t.current().Type != lexer.TokenEOF {
		if depth == 0 && (t.operator(",") || t.operator(")")) {
			break
		}
		if t.operator("(") {
			depth++
		}
		if t.operator(")") {
			depth--
		}
		end = t.current().End
		t.pos++
	}
	if depth != 0 || end == start {
		return "", ptaherr.At(t.offset+start, fmt.Errorf("expected a value for range option %q", name))
	}
	return strings.TrimSpace(t.text[start:end]), nil
}

func (t *rangeTokens) commentText() (string, error) {
	if t.keyword("NULL") {
		t.pos++
		return "", t.end()
	}
	token := t.current()
	if token.Type != lexer.TokenString || strings.HasPrefix(token.Value, `"`) {
		return "", ptaherr.At(t.offset+token.Start, fmt.Errorf("expected a string constant or NULL after IS"))
	}
	value, ok := lexer.StringValue(token.Value, t.options)
	if !ok {
		return "", ptaherr.At(t.offset+token.Start, fmt.Errorf("invalid range comment string"))
	}
	t.pos++
	return value, t.end()
}
