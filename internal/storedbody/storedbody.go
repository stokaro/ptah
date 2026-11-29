// Package storedbody takes a routine or view body from the form a server
// stores it in to one that reads the same in any database of that server.
// CockroachDB stores a body with each relation it names qualified by the
// body's database, each relation a constant casts to REGCLASS as the
// relation's OID, and each enum constant as the label's physical bytes
// annotated with the type's OID. Measured on v26.4.1, `INSERT INTO p VALUES
// (1)` is stored as `INSERT INTO db.public.p VALUES (1);`, `nextval('s')` as
// `nextval(2675:::REGCLASS)` and `'a'::mood` as `b'@':::@100212`, and a view's
// `SELECT id FROM p` reads back from pg_get_viewdef as `SELECT id FROM
// db.public.p;`. Each differs between two databases that hold the same
// object, so a comparison of a database with a replay of its history finds a
// change nobody made, and a body read from one database names that database,
// or another relation or type, when it runs in a second one.
//
// The PostgreSQL-family reader and the routine and view probes of a
// comparison read a stored body through the same [Localizer], so the two
// cannot disagree about what a body says.
package storedbody

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlqualifier"
)

// RowQuerier is the connection a [Localizer] asks for the database it reads,
// for the relation or type an OID identifies and for the label of an enum
// constant. *sql.DB, *sql.Conn and *sql.Tx implement it.
type RowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Localizer rewrites the routine and view bodies one database stores. A nil
// Localizer is one for a server that stores a body as written, and returns
// every body unchanged.
type Localizer struct {
	q       RowQuerier
	dialect string
	// database is the name of the connected database, and connected whether
	// it has been asked yet.
	database  string
	connected bool
	// names caches what each OID and constant resolved to.
	names Names
}

// Names are what the database-bound references of a stored body stand for.
type Names struct {
	// Relations maps an OID a body casts to REGCLASS to the name of its
	// relation, schema-qualified and quoted where a name needs it, and to ""
	// for an OID no relation has.
	Relations map[string]string
	// Constants maps an enum constant as the server stores it, such as
	// `b'@':::@100212`, to the constant it stands for, such as
	// `'a'::public.mood`, and to "" for one whose type is no enum the catalog
	// holds.
	Constants map[string]string
}

// For returns the Localizer of the database q is connected to, or nil where
// dialect's server stores a body as written; see
// [descriptor.Comparison.StoredBodyNamesDatabase]. It asks q nothing: the
// first body [Localizer.Localize] reads asks for the database's name, so a
// read that holds no routine or view costs no statement.
func For(q RowQuerier, dialect string) *Localizer {
	if described, _ := platform.Lookup(dialect); !described.Comparison.StoredBodyNamesDatabase {
		return nil
	}
	return &Localizer{
		q:       q,
		dialect: dialect,
		names:   Names{Relations: make(map[string]string), Constants: make(map[string]string)},
	}
}

// Localize is body as [Rewrite] writes it for the connected database, with
// each OID cast to REGCLASS replaced by the name of the relation the catalog
// holds for it, and each enum constant by its label cast to its type. An OID
// no relation has, and a constant whose type is no enum, stays as it is. On a
// nil Localizer, and for an empty body, it is body.
func (l *Localizer) Localize(ctx context.Context, body string) (string, error) {
	if l == nil || strings.TrimSpace(body) == "" {
		return body, nil
	}
	if !l.connected {
		if err := l.q.QueryRowContext(ctx, "SELECT current_database()").Scan(&l.database); err != nil {
			return "", fmt.Errorf("read the database a stored body names: %w", err)
		}
		l.connected = true
	}
	tokens := significantTokens(body, l.dialect)
	for i := range tokens {
		if err := l.resolve(ctx, body, tokens, i); err != nil {
			return "", err
		}
	}
	return Rewrite(body, l.dialect, l.database, l.names), nil
}

// resolve asks the catalog what tokens[i] stands for, when it is an OID cast
// to REGCLASS or an enum constant the Localizer has not resolved yet.
func (l *Localizer) resolve(ctx context.Context, body string, tokens []lexer.Token, i int) error {
	if oid, _, ok := regclassOID(body, tokens, i); ok {
		if _, known := l.names.Relations[oid]; known {
			return nil
		}
		name, err := l.relation(ctx, oid)
		if err != nil {
			return err
		}
		l.names.Relations[oid] = name
		return nil
	}
	if constant, ok := enumConstant(body, tokens, i); ok {
		if _, known := l.names.Constants[constant.stored]; known {
			return nil
		}
		resolved, err := l.constant(ctx, constant.literal, constant.oid)
		if err != nil {
			return err
		}
		l.names.Constants[constant.stored] = resolved
	}
	return nil
}

// relationQuery names the relation an OID identifies, qualified by its schema
// and quoted where a name needs it, and returns no row for an OID no relation
// has.
const relationQuery = `
	SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname)
	FROM pg_class c
	JOIN pg_namespace n ON n.oid = c.relnamespace
	WHERE c.oid = $1::TEXT::OID`

// relation is the name of the relation oid identifies, or "" where the
// catalog holds none.
func (l *Localizer) relation(ctx context.Context, oid string) (string, error) {
	var name string
	err := l.q.QueryRowContext(ctx, relationQuery, oid).Scan(&name)
	switch {
	case err == nil:
		return name, nil
	case errors.Is(err, sql.ErrNoRows):
		return "", nil
	default:
		return "", fmt.Errorf("read the relation a stored body names by OID %s: %w", oid, err)
	}
}

// enumTypeQuery names the enum type an OID identifies, qualified by its schema
// and quoted where a name needs it, and returns no row for an OID no enum
// type has.
const enumTypeQuery = `
	SELECT quote_ident(n.nspname) || '.' || quote_ident(t.typname)
	FROM pg_type t
	JOIN pg_namespace n ON n.oid = t.typnamespace
	WHERE t.oid = $1::TEXT::OID AND t.typtype = 'e'`

// constant is the enum constant that literal, the bytes the server stores for
// a label, stands for under the type oid identifies: the label, quoted, cast
// to the type's name. It is "" where the catalog holds no enum type for oid.
//
// The catalog keeps the bytes of each label out of reach, so the server is
// asked to read the stored constant back as text, and that statement carries
// the literal itself: a type annotation names its type by OID only in the text
// of a statement. literal is one complete byte-string token of the server's
// own print, so it cannot end the expression it is placed in, and the type is
// asked for first, so the statement never names a type the database does not
// hold.
func (l *Localizer) constant(ctx context.Context, literal, oid string) (string, error) {
	var typeName string
	err := l.q.QueryRowContext(ctx, enumTypeQuery, oid).Scan(&typeName)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", nil
	case err != nil:
		return "", fmt.Errorf("read the type a stored body names by OID %s: %w", oid, err)
	}
	var label string
	if err := l.q.QueryRowContext(ctx, "SELECT ("+literal+":::@"+oid+")::STRING").Scan(&label); err != nil {
		return "", fmt.Errorf("read the label of a stored constant of type %s: %w", typeName, err)
	}
	return quoteLiteral(label) + "::" + typeName, nil
}

// Rewrite is body, read with dialect's lexical rules, with the qualifier
// database taken off each name of three parts, `database.schema.object`, each
// OID cast to REGCLASS written as a cast of the name names.Relations holds for
// it, `'public.s'::REGCLASS`, and each stored enum constant written as the
// constant names.Constants holds for it, `'a'::public.mood`. A name in a
// string or a comment stays, and so do a qualifier that names another
// database, a name of four parts, and an OID or a constant the names map to ""
// or do not hold.
func Rewrite(body, dialect, database string, names Names) string {
	tokens := significantTokens(body, dialect)
	type edit struct {
		start, end int
		text       string
	}
	var edits []edit
	for i := 0; i < len(tokens); i++ {
		if oid, last, ok := regclassOID(body, tokens, i); ok {
			if names.Relations[oid] != "" {
				literal := quoteLiteral(names.Relations[oid]) + "::" + tokens[last].Value
				edits = append(edits, edit{start: tokens[i].Start, end: tokens[last].End, text: literal})
			}
			i = last
			continue
		}
		if constant, ok := enumConstant(body, tokens, i); ok {
			if names.Constants[constant.stored] != "" {
				edits = append(edits, edit{start: tokens[i].Start, end: tokens[constant.last].End, text: names.Constants[constant.stored]})
			}
			i = constant.last
			continue
		}
		if database != "" && qualifiesThreePartName(tokens, i, database) {
			edits = append(edits, edit{start: tokens[i].Start, end: tokens[i+2].Start})
		}
	}
	for _, e := range slices.Backward(edits) {
		body = body[:e.start] + e.text + body[e.end:]
	}
	return body
}

// significantTokens are the tokens of body, read with dialect's lexical rules,
// without whitespace and comments. A byte string reads its backslash escapes:
// the server prints a quote inside a BYTES constant as a backslash and the
// quote, measured on v26.4.1 and v25.4.21, and read as a plain string that
// quote would end it.
func significantTokens(body, dialect string) []lexer.Token {
	options := dialectlexer.Options(dialect)
	options.ByteStringEscapes = true
	lex := lexer.NewLexerWithOptions(body, options)
	var tokens []lexer.Token
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return tokens
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		}
		tokens = append(tokens, token)
	}
}

// quoteLiteral is value as a string constant.
func quoteLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// regclassOID reports whether tokens[i] is an OID that the tokens after it
// cast to REGCLASS, with `::` or CockroachDB's type annotation `:::`, and
// returns it with the index of the REGCLASS token.
func regclassOID(body string, tokens []lexer.Token, i int) (oid string, last int, ok bool) {
	token := tokens[i]
	if token.Type != lexer.TokenIdentifier || strings.Trim(token.Value, "0123456789") != "" {
		return "", 0, false
	}
	last = i + 1
	for last < len(tokens) && tokens[last].Type == lexer.TokenOperator && strings.Trim(tokens[last].Value, ":") == "" {
		last++
	}
	if last == i+1 || last >= len(tokens) || tokens[last].Type != lexer.TokenIdentifier ||
		!strings.EqualFold(tokens[last].Value, "REGCLASS") {
		return "", 0, false
	}
	cast := strings.Join(strings.Fields(body[token.End:tokens[last].Start]), "")
	if cast != "::" && cast != ":::" {
		return "", 0, false
	}
	return token.Value, last, true
}

// storedConstant is an enum constant as the server stores it in a body.
type storedConstant struct {
	// stored is the constant as the body spells it, `b'@':::@100212`.
	stored string
	// literal is its byte string, `b'@'`, and oid the OID of its type.
	literal, oid string
	// last is the index of the token that holds the OID.
	last int
}

// enumConstant reports whether tokens[i] is a byte string that the tokens
// after it annotate with a type named by its OID, `b'@':::@100212`, which is
// how the server stores an enum constant, and returns the constant.
func enumConstant(body string, tokens []lexer.Token, i int) (storedConstant, bool) {
	token := tokens[i]
	if token.Type != lexer.TokenString || !strings.HasPrefix(token.Value, "b'") {
		return storedConstant{}, false
	}
	last := i + 1
	for last < len(tokens) && tokens[last].Type == lexer.TokenOperator && strings.Trim(tokens[last].Value, ":@") == "" {
		last++
	}
	if last == i+1 || last >= len(tokens) || tokens[last].Type != lexer.TokenIdentifier ||
		strings.Trim(tokens[last].Value, "0123456789") != "" {
		return storedConstant{}, false
	}
	if annotation := strings.Join(strings.Fields(body[token.End:tokens[last].Start]), ""); annotation != ":::@" {
		return storedConstant{}, false
	}
	return storedConstant{
		stored:  body[token.Start:tokens[last].End],
		literal: token.Value,
		oid:     tokens[last].Value,
		last:    last,
	}, true
}

// qualifiesThreePartName reports whether tokens[i] is database at the head of
// a name of exactly three parts, `database.schema.object`. A name of four
// parts, or one that continues a longer path, is left alone.
func qualifiesThreePartName(tokens []lexer.Token, i int, database string) bool {
	if !isName(tokens[i]) || sqlqualifier.Name(tokens[i]) != database {
		return false
	}
	if i > 0 && tokens[i-1].MatchOperatorValue(".") {
		return false
	}
	if i+4 >= len(tokens) || !tokens[i+1].MatchOperatorValue(".") || !isName(tokens[i+2]) ||
		!tokens[i+3].MatchOperatorValue(".") || !isName(tokens[i+4]) {
		return false
	}
	return i+5 >= len(tokens) || !tokens[i+5].MatchOperatorValue(".")
}

// isName reports whether token spells a name: a bare identifier, or a
// double-quoted one, which the lexer reads as a string.
func isName(token lexer.Token) bool {
	switch token.Type {
	case lexer.TokenIdentifier:
		return token.Value != "" && strings.Trim(token.Value, "0123456789.") != ""
	case lexer.TokenString:
		return strings.HasPrefix(token.Value, `"`)
	default:
		return false
	}
}
