// Package chdictionary reads and orders ClickHouse dictionaries. A local
// table or view is the only supported source. Reject other sources before
// any document or diagnostic can retain their credentials.
package chdictionary

import (
	"fmt"
	"strconv"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

type reader struct {
	sql   string
	words []lexer.Token
}

func read(sql string) (reader, error) {
	r := reader{sql: sql}
	l := lexer.NewLexerWithOptions(sql, dialectlexer.Options(platform.ClickHouse))
	for t := l.NextToken(); t.Type != lexer.TokenEOF; t = l.NextToken() {
		switch t.Type {
		case lexer.TokenWhitespace:
			continue
		case lexer.TokenComment, lexer.TokenSemicolon:
			return reader{}, fmt.Errorf("a dictionary clause cannot contain comments or statement delimiters")
		}
		if t.MatchIdentifierValue("PASSWORD") {
			return reader{}, fmt.Errorf("ClickHouse dictionary credentials cannot be included in a declaration")
		}
		r.words = append(r.words, t)
	}
	if l.Err() != nil {
		return reader{}, fmt.Errorf("invalid dictionary clause")
	}
	return r, nil
}
func (r *reader) take(word string) bool {
	if len(r.words) == 0 || !strings.EqualFold(r.words[0].Value, word) {
		return false
	}
	r.words = r.words[1:]
	return true
}
func (r *reader) ident() string {
	if len(r.words) == 0 || r.words[0].Type != lexer.TokenIdentifier {
		return ""
	}
	v, _ := chcolumn.UnquoteIdentifier(r.words[0].Value)
	r.words = r.words[1:]
	return v
}
func (r *reader) group() (string, bool) {
	if !r.take("(") || len(r.words) == 0 {
		return "", false
	}
	start, depth := r.words[0].Start, 1
	for len(r.words) > 0 {
		t := r.words[0]
		r.words = r.words[1:]
		switch t.Value {
		case "(":
			depth++
		case ")":
			depth--
		}
		if depth == 0 {
			return strings.TrimSpace(r.sql[start:t.Start]), true
		}
	}
	return "", false
}
func (r *reader) quoted() (string, bool) {
	if len(r.words) == 0 || r.words[0].Type != lexer.TokenString {
		return "", false
	}
	token := r.words[0]
	r.words = r.words[1:]
	return lexer.StringValue(token.Value, dialectlexer.Options(platform.ClickHouse))
}

// Enabled reports whether the target models CREATE DICTIONARY.
func Enabled(dialect string) bool {
	d, ok := platform.Lookup(dialect)
	return ok && d.Grammar.Forms.Dictionaries
}

// Parse reads one declaration. Every diagnostic describes the expected
// grammar without printing the input, even for an unsupported source.
func Parse(statement string) (schemaext.Dictionary, error) {
	var d schemaext.Dictionary
	bad := fmt.Errorf("expected CREATE DICTIONARY name (attributes) PRIMARY KEY key SOURCE(...) LAYOUT(...) LIFETIME(...)")
	r, err := read(strings.TrimSuffix(strings.TrimSpace(statement), ";"))
	if err != nil {
		return d, err
	}
	if !r.definition(&d) {
		return schemaext.Dictionary{}, bad
	}
	if !r.clauses(&d) {
		return schemaext.Dictionary{}, bad
	}
	if d.Source == "" || d.Layout == "" || d.Lifetime == "" {
		return schemaext.Dictionary{}, bad
	}
	if _, _, err := sourceTable(d); err != nil {
		return schemaext.Dictionary{}, err
	}
	if _, ok := lifetime(d.Lifetime); !ok {
		return schemaext.Dictionary{}, fmt.Errorf("dictionary LIFETIME needs seconds or MIN and MAX in seconds")
	}
	layout, _ := read(d.Layout)
	if layout.ident() == "" {
		return schemaext.Dictionary{}, bad
	}
	if _, ok := layout.group(); !ok || len(layout.words) != 0 {
		return schemaext.Dictionary{}, bad
	}
	return d, nil
}

func (r *reader) definition(d *schemaext.Dictionary) bool {
	if !r.createPrefix() {
		return false
	}
	d.Name = r.ident()
	if r.take(".") {
		d.Schema = d.Name
		d.Name = r.ident()
	}
	if d.Name == "" {
		return false
	}
	if r.take("UUID") {
		if _, ok := r.quoted(); !ok {
			return false
		}
	}
	d.Attributes, _ = r.group()
	if d.Attributes == "" || !r.take("PRIMARY") || !r.take("KEY") || len(r.words) == 0 {
		return false
	}
	start := r.words[0].Start
	for {
		if r.ident() == "" {
			return false
		}
		if !r.take(",") {
			break
		}
	}
	if len(r.words) == 0 {
		return false
	}
	d.Key = strings.TrimSpace(r.sql[start:r.words[0].Start])
	return true
}

func (r *reader) clauses(d *schemaext.Dictionary) bool {
	for len(r.words) > 0 {
		var clause *string
		switch {
		case r.take("SOURCE"):
			clause = &d.Source
		case r.take("LAYOUT"):
			clause = &d.Layout
		case r.take("LIFETIME"):
			clause = &d.Lifetime
		default:
			return false
		}
		if *clause != "" {
			return false
		}
		*clause, _ = r.group()
		if *clause == "" {
			return false
		}
	}
	return true
}

func (r *reader) createPrefix() bool {
	if !r.take("CREATE") {
		return false
	}
	if r.take("OR") && !r.take("REPLACE") {
		return false
	}
	if !r.take("DICTIONARY") {
		return false
	}
	if r.take("IF") && (!r.take("NOT") || !r.take("EXISTS")) {
		return false
	}
	return true
}

func sourceTable(d schemaext.Dictionary) (database, table string, err error) {
	bad := fmt.Errorf("dictionary SOURCE requires CLICKHOUSE with TABLE and optional DB. External sources and credentials are unsupported")
	r, err := read(d.Source)
	if err != nil {
		return "", "", err
	}
	if !r.take("CLICKHOUSE") {
		return "", "", bad
	}
	args, ok := r.group()
	if !ok || len(r.words) != 0 {
		return "", "", bad
	}
	fields, err := read(args)
	if err != nil {
		return "", "", err
	}
	for len(fields.words) > 0 {
		var field *string
		switch {
		case fields.take("DB"):
			field = &database
		case fields.take("TABLE"):
			field = &table
		default:
			return "", "", bad
		}
		if *field != "" {
			return "", "", bad
		}
		*field, ok = fields.quoted()
		if !ok || *field == "" {
			return "", "", bad
		}
	}
	if table == "" {
		return "", "", bad
	}
	if database == "" {
		database = d.Schema
	}
	return database, table, nil
}

func lifetime(s string) ([2]uint64, bool) {
	values := strings.Fields(strings.ToUpper(s))
	var pair [2]uint64
	if len(values) == 1 {
		values = []string{"MIN", "0", "MAX", values[0]}
	}
	if len(values) != 4 || values[0] != "MIN" || values[2] != "MAX" {
		return pair, false
	}
	var err error
	for i := range pair {
		pair[i], err = strconv.ParseUint(values[2*i+1], 10, 64)
		if err != nil {
			return pair, false
		}
	}
	return pair, pair[0] <= pair[1]
}
func quoted(d schemaext.Dictionary) string {
	name := sqlident.Quote(platform.ClickHouse, d.Name)
	if d.Schema != "" {
		name = sqlident.Quote(platform.ClickHouse, d.Schema) + "." + name
	}
	return name
}

// Statement validates a declaration, including values supplied by an
// embedder, before writing SQL.
func Statement(d schemaext.Dictionary) (string, error) { return statement(d, "CREATE") }

// Replacement validates and renders a replacement for a known dictionary.
func Replacement(d schemaext.Dictionary) (string, error) { return statement(d, "CREATE OR REPLACE") }

func statement(d schemaext.Dictionary, verb string) (string, error) {
	sql := fmt.Sprintf("%s DICTIONARY %s (%s) PRIMARY KEY %s SOURCE(%s) LAYOUT(%s) LIFETIME(%s)", verb, quoted(d), d.Attributes, d.Key, d.Source, d.Layout, d.Lifetime)
	parsed, err := Parse(sql)
	if err != nil {
		return "", err
	}
	if parsed != d {
		return "", fmt.Errorf("invalid ClickHouse dictionary clause boundaries")
	}
	return sql, nil
}

func normalized(s string) string {
	r, err := read(s)
	if err != nil {
		return ""
	}
	var key strings.Builder
	for _, word := range r.words {
		text := word.Value
		if word.Type == lexer.TokenIdentifier {
			text = chcolumn.ComparableIdentifier(text)
		}
		fmt.Fprintf(&key, "%q ", text)
	}
	return key.String()
}

// Same disregards whitespace, ordinary identifier quoting, source field
// order and the range spelling of a fixed lifetime.
func Same(a, b schemaext.Dictionary) bool {
	adb, at, ae := sourceTable(a)
	bdb, bt, be := sourceTable(b)
	al, ok := lifetime(a.Lifetime)
	bl, valid := lifetime(b.Lifetime)
	return ae == nil && be == nil && adb == bdb && at == bt && ok && valid && al == bl && normalized(a.Attributes) == normalized(b.Attributes) && normalized(a.Key) == normalized(b.Key) && normalized(a.Layout) == normalized(b.Layout)
}
