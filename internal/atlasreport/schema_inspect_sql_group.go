package atlasreport

import (
	"strings"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/tableref"
)

func sqlStatementSchema(statement string, opts schemaInspectSplitOptions) string {
	tokens, words := splitSQLTokens(statement, opts.Dialect)
	if len(tokens) < 2 {
		return opts.DefaultSchema
	}

	start := sqlStatementName(tokens, words)
	switch {
	case start >= len(tokens):
		return opts.DefaultSchema
	case tokens[0].MatchIdentifierValue("CREATE") && tokens[sqlCreateObjectOffset(words)].MatchIdentifierValue("SCHEMA"),
		tokens[0].MatchIdentifierValue("COMMENT") && tokens[2].MatchIdentifierValue("SCHEMA"):
		if ref, ok := tableref.Parse(tokens[start].Value); ok {
			return ref.Name
		}
	case tokens[0].MatchIdentifierValue("COMMENT") && tokens[2].MatchIdentifierValue("COLUMN"):
		if ref, ok := tableref.ParseColumn(sqlName(tokens, start, 3)); ok && ref.Schema != "" {
			return ref.Schema
		}
	default:
		if ref, ok := tableref.Parse(sqlName(tokens, start, 2)); ok && ref.Qualified {
			return ref.Schema
		}
	}
	return opts.DefaultSchema
}

func splitSQLTokens(statement, dialect string) (tokens []lexer.Token, words []string) {
	scanner := lexer.NewLexerWithOptions(statement, dialectlexer.Options(dialect))
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenComment && token.Type != lexer.TokenWhitespace {
			tokens = append(tokens, token)
			words = append(words, token.Value)
		}
	}
	return tokens, words
}

// sqlStatementName is the first token of the owning relation or object in a
// statement emitted by the schema renderer. A CREATE INDEX names the index
// itself without a schema on PostgreSQL, so its owning name follows ON.
func sqlStatementName(tokens []lexer.Token, words []string) int {
	switch {
	case tokens[0].MatchIdentifierValue("CREATE"):
		offset := sqlCreateObjectOffset(words)
		if offset == len(tokens) {
			return offset
		}
		start := sqlCreateNameIndex(words, offset)
		switch strings.ToUpper(words[offset]) {
		case "INDEX", "TRIGGER", "POLICY":
			return skipSQLWords(tokens, sqlAfterOn(tokens, start), "ONLY")
		default:
			return start
		}
	case tokens[0].MatchIdentifierValue("ALTER"):
		return skipSQLWords(tokens, 2, "IF", "EXISTS", "ONLY")
	case tokens[0].MatchIdentifierValue("COMMENT") && len(tokens) >= 3 && tokens[1].MatchIdentifierValue("ON"):
		switch strings.ToUpper(words[2]) {
		case "POLICY", "TRIGGER", "CONSTRAINT":
			return skipSQLWords(tokens, sqlAfterOn(tokens, 3), "DOMAIN")
		case "MATERIALIZED":
			return 4
		default:
			return 3
		}
	case tokens[0].MatchIdentifierValue("GRANT") || tokens[0].MatchIdentifierValue("REVOKE"):
		return skipSQLWords(tokens, sqlAfterOn(tokens, 1), "TABLE", "SEQUENCE", "FUNCTION", "PROCEDURE")
	default:
		return len(tokens)
	}
}

func sqlAfterOn(tokens []lexer.Token, start int) int {
	for index := start; index < len(tokens); index++ {
		if tokens[index].MatchIdentifierValue("ON") {
			return index + 1
		}
	}
	return len(tokens)
}

func skipSQLWords(tokens []lexer.Token, start int, words ...string) int {
	for _, word := range words {
		if start < len(tokens) && tokens[start].MatchIdentifierValue(word) {
			start++
		}
	}
	return start
}

func sqlName(tokens []lexer.Token, start, parts int) string {
	var name strings.Builder
	name.WriteString(tokens[start].Value)
	for part := 1; part < parts && start+2 < len(tokens) && tokens[start+1].MatchOperatorValue("."); part++ {
		name.WriteString(".")
		name.WriteString(tokens[start+2].Value)
		start += 2
	}
	return name.String()
}

// sqlStatementGroup keeps each ALTER and COMMENT beside the declaration it
// needs. A directory reader reaches objects.sql before schemas.sql and
// tables.sql, so putting every non-CREATE there can lose the target.
func sqlStatementGroup(statement, dialect string) string {
	tokens, words := splitSQLTokens(statement, dialect)
	if len(tokens) < 3 {
		return "objects"
	}
	var offset int
	switch {
	case tokens[0].MatchIdentifierValue("CREATE"):
		offset = sqlCreateObjectOffset(words)
	case tokens[0].MatchIdentifierValue("ALTER"):
		offset = 1
	case tokens[0].MatchIdentifierValue("COMMENT") && tokens[1].MatchIdentifierValue("ON"):
		offset = 2
	default:
		return "objects"
	}
	if offset < len(tokens) {
		switch strings.ToUpper(words[offset]) {
		case "COLUMN", "CONSTRAINT", "POLICY", "TRIGGER":
			return "tables"
		}
		if kind := sqlCreateKind(words[offset]); kind != "" {
			return kind
		}
	}
	return "objects"
}
