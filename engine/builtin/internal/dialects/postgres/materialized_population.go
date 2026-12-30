package postgres

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// materializedPopulation reads only terminal keywords. An existing WITH NO
// DATA can be separated by comments, and a string in the query may contain
// the same words. Keep the query intact.
func materializedPopulation(n *ast.CreateMaterializedViewNode) (body string, appendClause bool, err error) {
	body = strings.TrimSpace(n.Body)
	if !n.WithNoData {
		return body, false, nil
	}
	scan := lexer.NewLexerWithOptions(body, dialectlexer.Options(platform.Postgres))
	var before, previous, last string
	terminated := false
	for tok := scan.NextToken(); tok.Type != lexer.TokenEOF; tok = scan.NextToken() {
		if tok.Type == lexer.TokenWhitespace || tok.Type == lexer.TokenComment {
			continue
		}
		if terminated {
			return "", false, fmt.Errorf("diff.materialized.with_no_data requires a single query for %s", n.Name)
		}
		if tok.Type == lexer.TokenSemicolon {
			body = strings.TrimSpace(body[:tok.Start])
			terminated = true
			continue
		}
		before, previous, last = previous, last, strings.ToUpper(tok.Value)
	}
	if before == "WITH" && previous == "NO" && last == "DATA" {
		return body, false, nil
	}
	if previous == "WITH" && last == "DATA" {
		return "", false, fmt.Errorf("diff.materialized.with_no_data conflicts with explicit WITH DATA for %s", n.Name)
	}
	return body, true, nil
}
