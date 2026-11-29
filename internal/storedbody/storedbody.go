// Package storedbody takes a routine or view body from the form a server
// stores it in to one that reads the same in any database of that server.
// CockroachDB stores a body with each relation it names qualified by the
// body's database, and each relation a constant casts to REGCLASS as the
// relation's OID. Measured on v26.4.1, `INSERT INTO p VALUES (1)` is stored as
// `INSERT INTO db.public.p VALUES (1);` and `nextval('s')` as
// `nextval(2675:::REGCLASS)`, and a view's `SELECT id FROM p` reads back from
// pg_get_viewdef as `SELECT id FROM db.public.p;`. Each differs between two
// databases that hold the same object, so a comparison of a database with a
// replay of its history finds a change nobody made, and a body read from one
// database names that database, or another relation, when it runs in a
// second one.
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
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/sqlreach"
)

// RowQuerier is the connection a [Localizer] asks for the database it reads
// and for the relation an OID identifies. *sql.DB, *sql.Conn and *sql.Tx
// implement it.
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
	// relations caches the name each OID resolved to, "" for one no relation
	// has.
	relations map[string]string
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
	return &Localizer{q: q, dialect: dialect, relations: make(map[string]string)}
}

// Localize is body as [Rewrite] writes it for the connected database, with
// each OID cast to REGCLASS replaced by the name of the relation the catalog
// holds for it. An OID no relation has stays as it is. On a nil Localizer, and
// for an empty body, it is body.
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
	for _, oid := range regclassOIDs(body, l.dialect) {
		if _, known := l.relations[oid]; known {
			continue
		}
		name, err := l.relation(ctx, oid)
		if err != nil {
			return "", err
		}
		l.relations[oid] = name
	}
	return Rewrite(body, l.dialect, l.database, l.relations), nil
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

// Rewrite is body, read with dialect's lexical rules, with the qualifier
// database taken off each name of three parts, `database.schema.object`, and
// each OID cast to REGCLASS written as a cast of the name relations holds for
// it, `'public.s'::REGCLASS`. A name in a string or a comment stays, and so do
// a qualifier that names another database, a name of four parts and an OID
// relations maps to "" or does not hold.
func Rewrite(body, dialect, database string, relations map[string]string) string {
	tokens := sqlreach.SignificantTokens(body, false, dialect)
	type edit struct {
		start, end int
		text       string
	}
	var edits []edit
	for i := range tokens {
		if oid, last, ok := regclassOID(body, tokens, i); ok && relations[oid] != "" {
			literal := "'" + strings.ReplaceAll(relations[oid], "'", "''") + "'::" + tokens[last].Value
			edits = append(edits, edit{start: tokens[i].Start, end: tokens[last].End, text: literal})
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

// regclassOIDs lists, in order and once each, the OIDs body casts to
// REGCLASS, such as 2675 in `nextval(2675:::REGCLASS)`.
func regclassOIDs(body, dialect string) []string {
	tokens := sqlreach.SignificantTokens(body, false, dialect)
	var oids []string
	for i := range tokens {
		oid, _, ok := regclassOID(body, tokens, i)
		if ok && !slices.Contains(oids, oid) {
			oids = append(oids, oid)
		}
	}
	return oids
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
