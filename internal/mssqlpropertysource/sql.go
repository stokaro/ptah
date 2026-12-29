// Package mssqlpropertysource reads the extended properties of package
// mssqlproperty from a SQL Server SQL document, so the
// `EXEC sp_addextendedproperty` statements `ptah schema inspect --format sql`
// writes read back as a desired schema. The Go and HCL sources live with the
// owner; this one needs the shared lexer, which the owner's public package does
// not import.
package mssqlpropertysource

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// addPattern is the one SQL pattern, consulted on a SQL Server document alone.
const addPattern = "add-extended-property"

// SQL reads `EXEC sp_addextendedproperty` in a SQL Server document into the
// extended property it declares. A document that declares at least one
// property claims to describe every extended property of the database, as an
// HCL document and a Go declaration do, so a property the database holds and
// the document leaves out is one the plan drops. A document that declares
// none, or only comments, claims nothing about them, so the plan leaves the
// database's properties alone: a schema written before the document carried
// properties, or by a tool that writes none, does not drop them.
//
// A call that names MS_Description is the comment of a schema, a table or a
// column, which the shared grammar reads as that object's comment, so this
// reader hands it back ([mssqlproperty.IsCommentName] decides, in any case).
// Every other call is read here or refused here, so no call is read by both
// readers and none by neither.
//
// The arguments are read by name, as the writer writes them, each a string
// literal with or without N. A call that passes an argument by position, a
// value that is not a string, no value, or an address the owner does not model
// is refused: the owner holds properties on the database, a schema, a table
// and a column of a table, and writes each value back as an N'...' literal.
func SQL() sqlext.Extension {
	return sqlext.Extension{Owner: mssqlproperty.Owner, Targets: []string{platform.SQLServer}, Kinds: []schemaext.Kind{mssqlproperty.Kind},
		Patterns: []sqlext.Pattern{
			{Name: addPattern, Site: sqlext.Statement, Words: []string{"EXEC", "sp_addextendedproperty"}, Targeted: true},
			{Name: addPattern + "-sys", Site: sqlext.Statement, Words: []string{"EXEC", "sys", ".", "sp_addextendedproperty"}, Targeted: true},
			{Name: addPattern + "-execute", Site: sqlext.Statement, Words: []string{"EXECUTE", "sp_addextendedproperty"}, Targeted: true},
			{Name: addPattern + "-execute-sys", Site: sqlext.Statement, Words: []string{"EXECUTE", "sys", ".", "sp_addextendedproperty"}, Targeted: true},
		},
		Parser:   sqlParser{},
		Coverage: coverage,
	}
}

// coverage claims every extended property of the database when the document
// declares at least one, and nothing otherwise; see [SQL].
func coverage(request sqlext.CoverageRequest) (schemaext.Coverage, error) {
	properties := request.Declared.Select(func(ref objectidentity.ID) bool {
		return ref.Kind == objectidentity.Kind(mssqlproperty.Kind)
	})
	if properties.IsZero() {
		return schemaext.Coverage{}, nil
	}
	return mssqlproperty.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)
}

type sqlParser struct{}

// ParseSQL reads each claimed statement in source order.
func (sqlParser) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	if ctx == nil {
		return sqlext.Result{}, fmt.Errorf("%w: extended property SQL requires a context", schemaext.ErrInvalidValue)
	}
	result := sqlext.Result{Values: make([]sqlext.Value, 0, len(request.Claims))}
	for _, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return sqlext.Result{}, err
		}
		value, err := addProperty(claim)
		if err != nil {
			return sqlext.Result{}, err
		}
		result.Values = append(result.Values, value)
	}
	return result, ctx.Err()
}

// arguments are the parameters of sp_addextendedproperty, in the order the
// procedure declares them.
var arguments = []string{"name", "value", "level0type", "level0name", "level1type", "level1name", "level2type", "level2name"}

// addProperty reads one `EXEC sp_addextendedproperty` statement.
func addProperty(claim sqlext.Claim) (sqlext.Value, error) {
	t := newTokens(claim)
	// Each pattern has already matched EXEC or EXECUTE and any sys. prefix.
	t.pos++
	if current := t.current(); current.MatchIdentifierValue("sys") {
		t.pos += 2
	}
	if err := t.words("sp_addextendedproperty"); err != nil {
		return sqlext.Value{}, err
	}
	passed, err := t.arguments()
	if err != nil {
		return sqlext.Value{}, err
	}
	name, named := passed["name"]
	if named && mssqlproperty.IsCommentName(name.text) {
		return sqlext.Value{Declined: true}, nil
	}
	declared, err := property(claim, passed)
	if err != nil {
		return sqlext.Value{}, err
	}
	return sqlext.Value{
		Statement: &mssqlproperty.Operation{Action: mssqlproperty.Add, Property: declared},
		Objects:   []schemaext.Object{mssqlproperty.DeclaredObject(declared)},
	}, nil
}

// argument is one value a call passes, and where it stands in the document.
type argument struct {
	text   string
	offset int
}

// property composes the property the arguments address. Each level needs its
// type and its name, and the level above it: SQL Server has no level N without
// a level N-1. The levels the owner models are SCHEMA, TABLE and COLUMN.
func property(claim sqlext.Claim, passed map[string]argument) (mssqlproperty.DesiredProperty, error) {
	name, ok := passed["name"]
	if !ok {
		return mssqlproperty.DesiredProperty{}, ptaherr.At(claim.Offset, fmt.Errorf("sp_addextendedproperty needs @name"))
	}
	value, ok := passed["value"]
	if !ok {
		return mssqlproperty.DesiredProperty{}, ptaherr.At(claim.Offset, fmt.Errorf(
			"extended property %q passes no @value, which stores NULL; Ptah holds a property's value as text and writes it back as an N'' literal",
			name.text))
	}
	names := make([]string, 0, 3)
	for level, kind := range []string{"SCHEMA", "TABLE", "COLUMN"} {
		levelType, typed := passed[fmt.Sprintf("level%dtype", level)]
		levelName, named := passed[fmt.Sprintf("level%dname", level)]
		switch {
		case !typed && !named:
			return finish(claim, name.text, value.text, names, passed, level)
		case !typed || !named:
			return mssqlproperty.DesiredProperty{}, ptaherr.At(claim.Offset, fmt.Errorf(
				"extended property %q passes one of @level%dtype and @level%dname without the other; pass both, or neither",
				name.text, level, level))
		case !strings.EqualFold(levelType.text, kind):
			return mssqlproperty.DesiredProperty{}, ptaherr.At(levelType.offset, fmt.Errorf(
				"an extended property on a %s at level %d is not read: Ptah models properties on the database, a schema, a table and a column of a table",
				levelType.text, level))
		}
		names = append(names, levelName.text)
	}
	return finish(claim, name.text, value.text, names, passed, 3)
}

// finish refuses a level the call passes below the first one it leaves out,
// and composes the property from the levels above it.
func finish(claim sqlext.Claim, name, value string, names []string, passed map[string]argument, level int) (mssqlproperty.DesiredProperty, error) {
	for below := level + 1; below < 3; below++ {
		for _, part := range []string{"type", "name"} {
			if extra, ok := passed[fmt.Sprintf("level%d%s", below, part)]; ok {
				return mssqlproperty.DesiredProperty{}, ptaherr.At(extra.offset, fmt.Errorf(
					"extended property %q passes @level%d%s and no level %d; SQL Server has no level %d without a level %d",
					name, below, part, level, below, level))
			}
		}
	}
	names = append(names, "", "", "")
	declared := mssqlproperty.DesiredProperty{Property: mssqlproperty.Property{
		Name: name, Value: value, Schema: names[0], Table: names[1], Column: names[2],
	}}
	if err := mssqlproperty.ValidateDesired(&declared); err != nil {
		return mssqlproperty.DesiredProperty{}, ptaherr.At(claim.Offset, err)
	}
	return declared, nil
}

// tokens reads one claimed statement with SQL Server's lexical rules.
type tokens struct {
	text   string
	offset int
	tokens []lexer.Token
	pos    int
}

func newTokens(claim sqlext.Claim) *tokens {
	t := &tokens{text: claim.Text, offset: claim.Offset}
	scan := lexer.NewLexerWithOptions(t.text, dialectlexer.Options(platform.SQLServer))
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

func (t *tokens) position() int { return t.offset + t.current().Start }

func (t *tokens) words(words ...string) error {
	for _, word := range words {
		token := t.current()
		if !token.MatchIdentifierValue(word) {
			return ptaherr.At(t.position(), fmt.Errorf("expected %s, got %s", word, token.Value))
		}
		t.pos++
	}
	return nil
}

// arguments reads `@name = value` pairs separated by commas to the end of the
// statement, and refuses an argument passed by position, one passed twice and
// one the procedure does not declare.
func (t *tokens) arguments() (map[string]argument, error) {
	passed := make(map[string]argument, len(arguments))
	for t.current().Type != lexer.TokenEOF {
		if len(passed) > 0 {
			if token := t.current(); !token.MatchOperatorValue(",") {
				return nil, ptaherr.At(t.position(), fmt.Errorf(
					"expected a comma or the end of the statement after an argument of sp_addextendedproperty, got %s; end the statement with a semicolon or a GO line",
					token.Value))
			}
			t.pos++
		}
		at := t.position()
		if token := t.current(); !token.MatchOperatorValue("@") {
			return nil, ptaherr.At(at, fmt.Errorf("expected an argument of sp_addextendedproperty passed by name, such as @name = N'...', got %s", token.Value))
		}
		t.pos++
		label := t.current()
		name := strings.ToLower(label.Value)
		if label.Type != lexer.TokenIdentifier || !slices.Contains(arguments, name) {
			return nil, ptaherr.At(at, fmt.Errorf("sp_addextendedproperty has no parameter @%s", label.Value))
		}
		if _, twice := passed[name]; twice {
			return nil, ptaherr.At(at, fmt.Errorf("sp_addextendedproperty is passed @%s twice", name))
		}
		t.pos++
		if token := t.current(); !token.MatchOperatorValue("=") {
			return nil, ptaherr.At(t.position(), fmt.Errorf("expected = after @%s, got %s", name, token.Value))
		}
		t.pos++
		value, err := t.literal(name)
		if err != nil {
			return nil, err
		}
		passed[name] = value
	}
	return passed, nil
}

// literal reads a string literal, with or without the N that touches it, and
// answers its text.
func (t *tokens) literal(name string) (argument, error) {
	at := t.position()
	token := t.current()
	if token.MatchIdentifierValue("N") && t.pos+1 < len(t.tokens) && t.tokens[t.pos+1].Start == token.End {
		t.pos++
		token = t.current()
	}
	if token.Type != lexer.TokenString || len(token.Value) < 2 || !strings.HasPrefix(token.Value, "'") || !strings.HasSuffix(token.Value, "'") {
		return argument{}, ptaherr.At(at, fmt.Errorf(
			"@%s of sp_addextendedproperty is %s, not a string literal; Ptah reads each argument as N'...' and writes a value back as text", name, token.Value))
	}
	t.pos++
	return argument{text: strings.ReplaceAll(token.Value[1:len(token.Value)-1], "''", "'"), offset: at}, nil
}
