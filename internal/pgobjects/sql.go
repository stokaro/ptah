package pgobjects

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// SQL claims entire statements so none of a declaration can fall through
// to the generic table or role parser.
func SQL() sqlext.Extension {
	var patterns []sqlext.Pattern
	for _, class := range []string{Collation, Cast, Server, Foreign, Mapping, Trigger} {
		pattern := "CREATE " + strings.ToUpper(strings.ReplaceAll(class, "_", " "))
		patterns = append(patterns, sqlext.Pattern{Name: "create-" + strings.ReplaceAll(class, "_", "-"), Site: sqlext.Statement, Words: strings.Fields(pattern)})
	}
	return sqlext.Extension{Owner: Owner, Targets: []string{platform.Postgres}, Kinds: []schemaext.Kind{Kind}, Patterns: patterns,
		Parser: Service{}, Coverage: func(sqlext.CoverageRequest) (schemaext.Coverage, error) { return Coverage(schemaext.Desired) }}
}

func (Service) ParseSQL(ctx context.Context, r sqlext.Request) (sqlext.Result, error) {
	var result sqlext.Result
	for _, claim := range r.Claims {
		d, err := ParseCreate(claim.Text)
		if err != nil {
			return result, ptaherr.At(claim.Offset, err)
		}
		if (d.Class == Foreign || d.Class == Collation) && d.Schema == "" {
			if claim.Selection.Refusal != nil {
				return result, claim.Selection.Refusal
			}
			d.Schema = strings.Trim(claim.Selection.Written, `"`)
		}
		object, err := d.Object()
		if err != nil {
			return result, ptaherr.At(claim.Offset, err)
		}
		result.Values = append(result.Values, sqlext.Value{Statement: &Operation{Object: d}, Objects: []schemaext.Object{object}})
	}
	return result, ctx.Err()
}

type parser struct {
	tokens []lexer.Token
	err    error
}

func (p *parser) next() lexer.Token {
	if len(p.tokens) == 0 {
		return lexer.Token{Type: lexer.TokenEOF}
	}
	return p.tokens[0]
}
func (p *parser) take(word string) bool {
	if strings.EqualFold(p.next().Value, word) && len(p.tokens) != 0 {
		p.tokens = p.tokens[1:]
		return true
	}
	return false
}
func (p *parser) expect(word string) {
	if !p.take(word) && p.err == nil {
		p.err = fmt.Errorf("expected %s in PostgreSQL declaration", word)
	}
}
func (p *parser) name() string {
	tok := p.next()
	switch {
	case tok.Type == lexer.TokenIdentifier:
		p.tokens = p.tokens[1:]
		return strings.ToLower(tok.Value)
	case tok.Type == lexer.TokenString && strings.HasPrefix(tok.Value, `"`) && strings.HasSuffix(tok.Value, `"`):
		p.tokens = p.tokens[1:]
		return strings.ReplaceAll(tok.Value[1:len(tok.Value)-1], `""`, `"`)
	default:
		if p.err == nil {
			p.err = fmt.Errorf("expected identifier in PostgreSQL declaration")
		}
		return ""
	}
}
func (p *parser) literal() string {
	tok := p.next()
	if tok.Type == lexer.TokenString && !strings.HasPrefix(tok.Value, `"`) {
		if text, ok := lexer.StringValue(tok.Value, dialectlexer.Options(platform.Postgres)); ok {
			p.tokens = p.tokens[1:]
			return text
		}
	}
	if p.err == nil {
		p.err = fmt.Errorf("expected string in PostgreSQL declaration")
	}
	return ""
}
func (p *parser) pair() (schema, name string) {
	first := p.name()
	if p.take(".") {
		return first, p.name()
	}
	return "", first
}

func (p *parser) typeName() string {
	var words []string
	depth := 0
	for len(p.tokens) != 0 {
		v := p.next().Value
		if depth == 0 && (v == "," || v == ")" || strings.EqualFold(v, "AS") || strings.EqualFold(v, "NOT") || strings.EqualFold(v, "NULL")) {
			break
		}
		if v == "(" {
			depth++
		}
		if v == ")" {
			depth--
		}
		if p.next().Type == lexer.TokenIdentifier {
			v = strings.ToLower(v)
		}
		words = append(words, v)
		p.tokens = p.tokens[1:]
	}
	s := strings.Join(words, " ")
	return strings.NewReplacer(" . ", ".", " ( ", "(", " )", ")", " , ", ",", " [ ]", "[]").Replace(s)
}

func (p *parser) opts(d *Definition) {
	collation := d.Class == Collation
	if !collation && !p.take("OPTIONS") {
		return
	}
	p.expect("(")
	for p.err == nil {
		key := p.name()
		if secret(key) {
			p.err = fmt.Errorf("sensitive foreign data options must be configured outside the schema")
			return
		}
		var value string
		if collation {
			p.expect("=")
		}
		if collation && p.next().Type == lexer.TokenIdentifier {
			value = p.name()
		} else {
			value = p.literal()
		}
		d.Options = append(d.Options, key+"="+value)
		if !p.take(",") {
			break
		}
	}
	p.expect(")")
}

func (p *parser) trigger(d *Definition) {
	d.Class = Trigger
	p.expect("TRIGGER")
	d.Name = p.name()
	p.expect("ON")
	d.Event = p.name()
	if p.take("WHEN") {
		p.expect("TAG")
		p.expect("IN")
		p.expect("(")
		for p.err == nil {
			d.Tags = append(d.Tags, strings.ToUpper(p.literal()))
			if !p.take(",") {
				break
			}
		}
		p.expect(")")
	}
	p.expect("EXECUTE")
	if !p.take("PROCEDURE") {
		p.expect("FUNCTION")
	}
	d.Function = qualified(p.pair())
	p.expect("(")
	p.expect(")")
}

func (p *parser) cast(d *Definition) {
	d.Class = Cast
	p.expect("(")
	d.Name = p.typeName()
	p.expect("AS")
	d.Target = p.typeName()
	p.expect(")")
	switch {
	case p.take("WITHOUT"):
		p.expect("FUNCTION")
		d.Method = "BINARY"
	default:
		p.expect("WITH")
		if p.take("INOUT") {
			d.Method = "INOUT"
		} else {
			p.expect("FUNCTION")
			d.Method = "FUNCTION"
			d.Function = qualified(p.pair())
			if p.take("(") {
				if arg := p.typeName(); castType(arg) != castType(d.Name) {
					p.err = fmt.Errorf("cast function requires its source type")
				}
				p.expect(")")
			}
		}
	}
	if p.take("AS") {
		d.Mode = strings.ToUpper(p.name())
	}
}

func (p *parser) foreignTable(d *Definition) {
	d.Class = Foreign
	p.expect("TABLE")
	d.Schema, d.Name = p.pair()
	p.expect("(")
	for p.err == nil {
		col := Column{Name: p.name(), Type: p.typeName()}
		if p.take("NOT") {
			p.expect("NULL")
			col.Required = true
		} else {
			p.take("NULL")
		}
		d.Columns = append(d.Columns, col)
		if !p.take(",") {
			break
		}
	}
	p.expect(")")
	p.expect("SERVER")
	d.Server = p.name()
	p.opts(d)
}

// ParseCreate reads exactly one declaration, without executing the SQL.
func (p *parser) mapping(d *Definition) {
	d.Class = Mapping
	p.expect("MAPPING")
	p.expect("FOR")
	if p.take("PUBLIC") {
		d.Name = "PUBLIC"
	} else {
		d.Name = p.name()
	}
	p.expect("SERVER")
	d.Server = p.name()
}

func scanStatement(text string) parser {
	scan := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.Postgres))
	p := parser{}
	for t := scan.NextToken(); t.Type != lexer.TokenEOF; t = scan.NextToken() {
		if t.Type != lexer.TokenWhitespace && t.Type != lexer.TokenComment {
			p.tokens = append(p.tokens, t)
		}
	}
	return p
}

func ParseCreate(text string) (*Definition, error) {
	p := scanStatement(text)
	p.expect("CREATE")
	d := &Definition{}
	switch {
	case p.take("EVENT"):
		p.trigger(d)
	case p.take("COLLATION"):
		d.Class = Collation
		d.Schema, d.Name = p.pair()
		p.opts(d)
	case p.take("CAST"):
		p.cast(d)
	case p.take("SERVER"):
		d.Class = Server
		d.Name = p.name()
		p.expect("FOREIGN")
		p.expect("DATA")
		p.expect("WRAPPER")
		d.Wrapper = p.name()
		p.opts(d)
	case p.take("USER"):
		p.mapping(d)
		p.opts(d)
	case p.take("FOREIGN"):
		p.foreignTable(d)
	default:
		return nil, fmt.Errorf("unsupported PostgreSQL database declaration")
	}
	if p.err != nil {
		return nil, p.err
	}
	p.take(";")
	if len(p.tokens) != 0 {
		return nil, fmt.Errorf("unexpected clause after %s declaration", d.Class)
	}
	d.normalize()
	return d, d.Validate()
}
