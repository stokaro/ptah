package mssqlindex

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

type reader struct{ tokens []lexer.Token }

func (r *reader) take(word string) bool {
	if len(r.tokens) == 0 || !strings.EqualFold(r.tokens[0].Value, word) {
		return false
	}
	r.tokens = r.tokens[1:]
	return true
}
func (r *reader) name() string {
	if len(r.tokens) == 0 || r.tokens[0].Type != lexer.TokenIdentifier {
		return ""
	}
	name := r.tokens[0].Value
	r.tokens = r.tokens[1:]
	if len(name) >= 2 && name[0] == '[' && name[len(name)-1] == ']' {
		return strings.ReplaceAll(name[1:len(name)-1], "]]", "]")
	}
	return sqlident.UnquoteDoubleQuoted(name)
}

// Parse accepts CREATE FULLTEXT CATALOG and CREATE FULLTEXT INDEX.
// Any clause we cannot preserve stops the declaration.
func Parse(sql string) (*schemaext.FullTextCatalog, *schemaext.FullTextIndex, error) {
	var r reader
	bad := fmt.Errorf("expected CREATE FULLTEXT CATALOG name [AS DEFAULT] or CREATE FULLTEXT INDEX ON table (columns) KEY INDEX key [ON catalog]")
	scan := lexer.NewLexerWithOptions(strings.TrimSuffix(strings.TrimSpace(sql), ";"), dialectlexer.Options(platform.SQLServer))
	for t := scan.NextToken(); t.Type != lexer.TokenEOF; t = scan.NextToken() {
		if t.Type != lexer.TokenComment && t.Type != lexer.TokenWhitespace {
			r.tokens = append(r.tokens, t)
		}
	}
	if scan.Err() != nil || !r.take("CREATE") || !r.take("FULLTEXT") {
		return nil, nil, bad
	}
	if r.take("CATALOG") {
		c := schemaext.FullTextCatalog{Name: r.name()}
		if r.take("AS") {
			if !r.take("DEFAULT") {
				return nil, nil, bad
			}
			c.Default = true
		}
		if c.Name == "" || len(r.tokens) > 0 {
			return nil, nil, bad
		}
		return &c, nil, nil
	}
	i, err := r.fullTextIndex(bad)
	return nil, i, err
}

func (r *reader) fullTextIndex(bad error) (*schemaext.FullTextIndex, error) {
	if !r.take("INDEX") || !r.take("ON") {
		return nil, bad
	}
	i := schemaext.FullTextIndex{Table: r.name()}
	if r.take(".") {
		i.Schema = i.Table
		i.Table = r.name()
	}
	if i.Table == "" || !r.take("(") {
		return nil, bad
	}
	for {
		column := r.name()
		if column == "" {
			return nil, bad
		}
		i.Columns = append(i.Columns, column)
		if !r.take(",") {
			break
		}
	}
	if !r.take(")") || !r.take("KEY") || !r.take("INDEX") {
		return nil, bad
	}
	i.Key = r.name()
	if r.take("ON") {
		pair := r.take("(")
		i.Catalog = r.name()
		if i.Catalog == "" || pair && !r.take(")") {
			return nil, bad
		}
	}
	if i.Key == "" || len(r.tokens) > 0 {
		return nil, bad
	}
	return &i, nil
}
func quote(name string) string { return sqlident.Quote(platform.SQLServer, name) }
func qualified(index schemaext.FullTextIndex) string {
	return sqlident.Qualified(platform.SQLServer, index.Schema, index.Table)
}
