package chpolicy

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Distributed reports a real ON CLUSTER clause, ignoring quoted values,
// comments and the body of a subquery.
func Distributed(statement string) bool {
	lex := lexer.NewLexerWithOptions(statement, dialectlexer.Options(platform.ClickHouse))
	var previous bool
	for t := lex.NextToken(); t.Type != lexer.TokenEOF; t = lex.NextToken() {
		if t.Type == lexer.TokenComment || t.Type == lexer.TokenWhitespace {
			continue
		}
		if previous && t.MatchIdentifierValue("CLUSTER") {
			return true
		}
		previous = t.MatchIdentifierValue("ON")
	}
	return false
}

// Distribute adds the cluster clause to every DDL statement of a fragment.
// A renderer can emit more than one statement for an input. Use token
// positions to leave literals, comments and quoted names intact.
func Distribute(ctx context.Context, statement string) (string, error) {
	cluster := From(ctx).Cluster
	if cluster == "" {
		return statement, nil
	}
	lex := lexer.NewLexerWithOptions(statement, dialectlexer.Options(platform.ClickHouse))
	var tokens []lexer.Token
	var result strings.Builder
	start := 0
	for {
		t := lex.NextToken()
		switch t.Type {
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		case lexer.TokenEOF, lexer.TokenSemicolon:
			if len(tokens) > 0 {
				first := tokens[0].Start
				last := tokens[len(tokens)-1].End
				result.WriteString(statement[start:first])
				text, err := distributeOne(ctx, statement, cluster, tokens)
				if err != nil {
					return "", err
				}
				result.WriteString(text)
				start = last
				tokens = tokens[:0]
			}
			if t.Type == lexer.TokenEOF {
				if err := lex.Err(); err != nil {
					return "", err
				}
				result.WriteString(statement[start:])
				return result.String(), nil
			}
		default:
			tokens = append(tokens, t)
		}
	}
}

func distributeOne(ctx context.Context, statement, cluster string, tokens []lexer.Token) (string, error) {
	start, end := tokens[0].Start, tokens[len(tokens)-1].End
	sql := statement[start:end]
	clause := " ON CLUSTER " + chcolumn.StringLiteral(cluster)
	word := func(i int) string {
		if i < 0 || i >= len(tokens) {
			return ""
		}
		return strings.ToUpper(tokens[i].Value)
	}
	verb := word(0)
	switch verb {
	case "SELECT", "WITH":
		return sql, nil
	case "GRANT", "REVOKE":
		return statement[start:tokens[0].End] + clause + statement[tokens[0].End:end], nil
	case "CREATE", "DROP", "ALTER", "RENAME", "TRUNCATE":
	default:
		return "", fmt.Errorf("%w: cannot distribute %s on a cluster", ptaherr.ErrUnsupportedFeature, verb)
	}
	target, err := clusterTarget(tokens, word)
	kind, database, i := target.kind, target.database, target.end
	if err != nil {
		return "", err
	}
	switch kind {
	case "TABLE", "DATABASE", "VIEW", "DICTIONARY":
		if replicated(ctx, database) {
			return sql, nil
		}
	}
	if verb == "RENAME" {
		return sql + clause, nil
	}
	if kind == "POLICY" && verb == "DROP" {
		return sql + clause, nil
	}
	if word(i+1) == "ON" && word(i+2) == "CLUSTER" {
		return "", fmt.Errorf("a planned %s already names a cluster", kind)
	}
	if kind == "VIEW" && verb == "CREATE" && word(i+1) == "(" {
		i, err = viewColumnEnd(tokens, i+1)
		if err != nil {
			return "", err
		}
	}
	at := tokens[i].End
	distributed := statement[start:at] + clause + statement[at:end]
	return syncDistributed(distributed, verb, kind, word(len(tokens)-1)), nil
}

func syncDistributed(distributed, verb, kind, last string) string {
	if verb == "DROP" && (kind == "TABLE" || kind == "VIEW" || kind == "DATABASE") && last != "SYNC" {
		distributed += " SYNC"
	}
	if verb == "ALTER" && kind == "TABLE" {
		distributed += " SETTINGS alter_sync = 2"
	}
	return distributed
}

type ddlTarget struct {
	kind, database string
	end            int
}

func clusterTarget(tokens []lexer.Token, word func(int) string) (ddlTarget, error) {
	verb := word(0)
	i := 1
	if word(i) == "OR" && word(i+1) == "REPLACE" {
		i += 2
	}
	kind := word(i)
	if kind == "MATERIALIZED" || kind == "ROW" {
		i++
		kind = word(i)
	}
	switch kind {
	case "TABLE", "DATABASE", "VIEW", "ROLE", "POLICY", "DICTIONARY", "FUNCTION":
	default:
		return ddlTarget{}, fmt.Errorf("%w: cannot distribute %s %s on a cluster", ptaherr.ErrUnsupportedFeature, verb, kind)
	}
	i++
	if word(i) == "IF" {
		i++
		if word(i) == "NOT" {
			i++
		}
		if word(i) != "EXISTS" {
			return ddlTarget{}, fmt.Errorf("expected EXISTS in %s %s", verb, kind)
		}
		i++
	}
	if i >= len(tokens) {
		return ddlTarget{}, fmt.Errorf("missing %s name in %s", kind, verb)
	}
	name := tokens[i].Value
	database := ""
	if word(i+1) == "." && i+2 < len(tokens) {
		database = name
		i += 2
	}
	if kind == "DATABASE" {
		database = name
	}
	if value, ok := chcolumn.UnquoteIdentifier(database); ok {
		database = value
	}
	return ddlTarget{kind: kind, database: database, end: i}, nil
}

func viewColumnEnd(tokens []lexer.Token, start int) (int, error) {
	depth := 0
	for i := start; i < len(tokens); i++ {
		switch tokens[i].Value {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 {
				return i, nil
			}
		}
	}
	return 0, fmt.Errorf("unclosed column list in CREATE VIEW")
}
