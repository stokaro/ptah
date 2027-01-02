package sqlschema

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/rowpolicy"
)

// declareInserts reads a schema file's literal rows during apply. Replaying
// migrations and reading DDL do not turn operational writes into desired rows.
func declareInserts(ctx context.Context, db *schemamodel.Database, earlier *Document, source, dialect string) error {
	if !rowpolicy.Enabled(ctx) {
		return nil
	}
	databases := []*schemamodel.Database{db}
	if earlier != nil && earlier.base != nil {
		databases = append(databases, earlier.base)
	}
	opts := dialectlexer.Options(dialect)
	for i, statement := range sqlutil.SplitStatementsWithoutCommentsForDialect(strings.TrimPrefix(source, "\ufeff"), dialect) {
		p := insertParser{scan: lexer.NewLexerWithOptions(statement, opts), opts: opts, dialect: dialect}
		p.advance()
		if !p.take("INSERT") {
			continue
		}
		decl, err := p.parse(databases)
		if err != nil {
			return fmt.Errorf("schema INSERT statement %d: %w", i+1, err)
		}
		db.ManagedData = append(db.ManagedData, decl)
	}
	return nil
}

type insertParser struct {
	scan    *lexer.Lexer
	opts    lexer.Options
	dialect string
	token   lexer.Token
}

func (p *insertParser) advance() {
	for {
		p.token = p.scan.NextToken()
		if p.token.Type != lexer.TokenComment && p.token.Type != lexer.TokenWhitespace {
			return
		}
	}
}

func (p *insertParser) take(want string) bool {
	if !strings.EqualFold(p.token.Value, want) {
		return false
	}
	p.advance()
	return true
}

func (p *insertParser) identifier() (string, error) {
	name := p.token.Value
	if !isSQLIdentifierPart(name) {
		return "", errors.New("expected a column or table name")
	}
	p.advance()
	return name, nil
}

func (p *insertParser) parse(databases []*schemamodel.Database) (schemamodel.ManagedData, error) {
	var d schemamodel.ManagedData
	if !p.take("INTO") {
		return d, errors.New("expected INSERT INTO table VALUES")
	}
	name, err := p.identifier()
	if err != nil {
		return d, err
	}
	if p.take(".") {
		table, err := p.identifier()
		if err != nil {
			return d, err
		}
		name += "." + table
	}
	table := resolveTable(databases, normalizeSQLIdentifier(p.dialect, name), p.dialect)
	if table == nil {
		return d, fmt.Errorf("table %s has no declaration", name)
	}
	d.Schema, d.Table, d.Mode = table.Schema, table.Name, "INSERT"
	d.Keys = slices.Clone(table.PrimaryKey)
	fields, columns := tableColumns(databases, table.StructName)
	if len(d.Keys) == 0 {
		for _, field := range fields {
			if field.Primary {
				d.Keys = append(d.Keys, field.Name)
			}
		}
	}
	if len(d.Keys) == 0 {
		return d, fmt.Errorf("table %s needs a primary key", name)
	}
	if p.take("(") {
		columns, err = p.columns(databases, table.StructName)
		if err != nil {
			return d, err
		}
	}
	if !p.take("VALUES") {
		return d, errors.New("only literal VALUES rows are supported")
	}
	for {
		row, err := p.row(columns)
		if err != nil {
			return d, err
		}
		d.Rows = append(d.Rows, row)
		if !p.take(",") {
			break
		}
	}
	p.take(";")
	if p.token.Type != lexer.TokenEOF {
		return d, errors.New("unexpected clause after VALUES")
	}
	return d, nil
}

func (p *insertParser) columns(databases []*schemamodel.Database, structName string) ([]string, error) {
	var names []string
	for {
		name, err := p.identifier()
		if err != nil {
			return nil, err
		}
		field := resolveColumn(databases, structName, name, p.dialect)
		if field == nil || slices.Contains(names, field.Name) {
			return nil, fmt.Errorf("unknown or repeated column %s", name)
		}
		names = append(names, field.Name)
		if !p.take(",") {
			break
		}
	}
	if !p.take(")") {
		return nil, errors.New("invalid column list")
	}
	return names, nil
}

func (p *insertParser) row(columns []string) (schemamodel.ManagedRow, error) {
	if !p.take("(") {
		return nil, errors.New("expected a VALUES tuple")
	}
	row := make(schemamodel.ManagedRow, len(columns))
	for i, column := range columns {
		if i > 0 && !p.take(",") {
			return nil, errors.New("not enough literal values or unsupported expression")
		}
		value, ok := p.literal()
		if !ok {
			return nil, fmt.Errorf("expected a literal value for column %s", column)
		}
		row[column] = value
	}
	if !p.take(")") {
		return nil, errors.New("too many values or unsupported expression")
	}
	return row, nil
}

func (p *insertParser) literal() (schemamodel.ManagedValue, bool) {
	if p.take("NULL") {
		return schemamodel.ManagedValue{Tag: "null", Null: true}, true
	}
	if p.token.Type == lexer.TokenString && !strings.HasPrefix(p.token.Value, "\"") {
		text, ok := lexer.StringValue(p.token.Value, p.opts)
		p.advance()
		return schemamodel.ManagedValue{Tag: "str", Text: text}, ok
	}
	if p.take("TRUE") {
		return schemamodel.ManagedValue{Tag: "bool", Text: "true"}, true
	}
	if p.take("FALSE") {
		return schemamodel.ManagedValue{Tag: "bool", Text: "false"}, true
	}
	sign := ""
	if p.take("-") {
		sign = "-"
	} else {
		p.take("+")
	}
	text := sign + p.token.Value
	if p.token.Type != lexer.TokenIdentifier || len(p.token.Value) == 0 || p.token.Value[0] < '0' || p.token.Value[0] > '9' {
		return schemamodel.ManagedValue{}, false
	}
	p.advance()
	if _, err := strconv.ParseInt(text, 10, 64); err == nil {
		return schemamodel.ManagedValue{Tag: "int", Text: text}, true
	}
	_, err := strconv.ParseFloat(text, 64)
	return schemamodel.ManagedValue{Tag: "float", Text: text}, err == nil
}
