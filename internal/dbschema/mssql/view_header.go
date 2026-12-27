package mssql

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/viewcolumns"
)

// viewHeader is what `CREATE VIEW name [(columns)] [WITH attributes] AS` states
// before the query, and the offset at which the query begins.
type viewHeader struct {
	// columns are the names of the column list, as written.
	columns    []string
	attributes []string
	body       int
}

// readViewHeader reads the header of a view's definition, and answers false for
// a text that has no AS outside parentheses. The text is read as T-SQL tokens, so
// a name in brackets or in double quotes, a string and a comment hide what
// they hold.
func readViewHeader(definition string) (viewHeader, bool) {
	scanner := lexer.NewLexerWithOptions(definition, dialectlexer.Options(platform.SQLServer))
	var header viewHeader
	depth, attributes := 0, false
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment {
			continue
		}
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case token.MatchOperatorValue(","):
		case depth == 1:
			header.columns = append(header.columns, token.Value)
		case depth != 0:
		case token.MatchIdentifierValue("AS"):
			header.body = token.End
			return header, true
		case token.MatchIdentifierValue("WITH"):
			attributes = true
		case attributes:
			header.attributes = append(header.attributes, strings.ToUpper(token.Value))
		}
	}
	return viewHeader{}, false
}

// viewBody extracts a view's SELECT from the statement text sys.sql_modules
// keeps.
//
// SQL Server stores the object's whole creation text, unlike PostgreSQL, whose
// pg_get_viewdef returns the body alone. Storing the statement where the body
// belongs made the renderer write it inside another `CREATE VIEW ... AS`, and
// the server refused the pair with `'CREATE VIEW' must be the first statement
// in a query batch` -- so a document describing any SQL Server view could not
// be applied (stokaro/ptah#2115).
//
// The body begins after the FIRST `AS` outside brackets and quotes, which is
// the opposite of the rule [functionBody] needs: a view's own body is full of
// column aliases spelled `AS`, and the last one would cut the statement in
// half. Everything before it -- the name, an optional column list, and a
// `WITH SCHEMABINDING` or `WITH VIEW_METADATA` clause -- is the header.
func viewBody(definition string) string {
	header, ok := readViewHeader(definition)
	if !ok {
		// A definition with no header-level AS is not one this reader can
		// split, so it is carried whole rather than cut at a guess.
		return strings.TrimSpace(definition)
	}
	return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(definition[header.body:]), ";"))
}

// splitCheckOption takes the WITH CHECK OPTION clause off the query of a view
// and reports whether it ends in one. The clause is a property of the view, and
// left in its query it equals no declaration, so every plan replaces the view.
// Only the last three words of the query are the clause: a string, a quoted name
// or a comment that holds them is not.
func splitCheckOption(body string) (query string, checked bool) {
	scanner := lexer.NewLexerWithOptions(body, dialectlexer.Options(platform.SQLServer))
	var words []lexer.Token
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			words = append(words, token)
		}
	}
	if len(words) < 3 {
		return body, false
	}
	clause := words[len(words)-3:]
	for i, word := range []string{"WITH", "CHECK", "OPTION"} {
		if !clause[i].MatchIdentifierValue(word) {
			return body, false
		}
	}
	return strings.TrimSpace(body[:clause[0].Start]), true
}

// namedViewBody writes the names of the header's column list into body, the
// query of the view definition creates: `CREATE VIEW v (n) AS SELECT id` is
// `SELECT id AS n`, which is what the SQL parser makes of the same statement. A
// definition that names no columns keeps its query. An error says why the names
// cannot be written there, and the query then comes back without them.
func namedViewBody(definition, body string) (string, error) {
	header, _ := readViewHeader(definition)
	if len(header.columns) == 0 {
		return body, nil
	}
	named, err := viewcolumns.WithAliases(body, platform.SQLServer, header.columns)
	if err != nil {
		return body, err
	}
	return named, nil
}

// viewAttributes reads the WITH clause a view's header carries.
//
// SQL Server writes `CREATE VIEW name [(columns)] [WITH attribute [,...]] AS`,
// and the attributes are part of what the view IS: SCHEMABINDING binds it to
// the tables it names, so they cannot be altered under it, and an indexed view
// requires it. [viewBody] cuts the header off and nothing kept it, so a
// replayed view was not bound. Measured on SQL Server 2025, source against the
// replay of Ptah's own description:
//
//	v_bound   IsSchemaBound=1   ->   v_bound   IsSchemaBound=0
//
// with `schema apply --dry-run` reporting `Schema is synced` and the replay
// reporting success, so nothing anywhere said the guarantee had been dropped
// (stokaro/ptah#2125).
//
// A view created WITH ENCRYPTION cannot reach this: OBJECT_DEFINITION answers
// NULL for one, so the reader never sees a definition to take a header from.
func viewAttributes(definition string) []string {
	header, _ := readViewHeader(definition)
	return header.attributes
}
