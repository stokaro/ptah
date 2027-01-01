package mysql

import (
	"slices"
	"strings"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// The readers here find every place a statement names a relation or calls a
// routine, whether it reads or writes there. They answer about a name the caller
// holds rather than list the targets of a statement, which
// internal/devclean/mysqlreplay does for the tables a statement writes.

// externalSchemas names every database one statement qualifies a
// relation or a routine with, other than the selected one.
func externalSchemas(tokens []lexer.Token, selectedSchema string) []string {
	schemas := make([]string, 0)
	for i := range tokens {
		schema, referenced := qualifiedReferenceSchema(tokens, i)
		if !referenced || schema == selectedSchema {
			continue
		}
		schemas = append(schemas, schema)
	}
	return schemas
}

// qualifiedReferenceSchema reads the database a qualified relation or
// routine reference names, at the index of its schema token.
func qualifiedReferenceSchema(tokens []lexer.Token, i int) (string, bool) {
	name, identifier := identifierValue(tokens[i])
	if !identifier || i+2 >= len(tokens) || tokens[i+1].Value != "." {
		return "", false
	}
	_, referencedIdentifier := identifierValue(tokens[i+2])
	privilegeWildcard := tokens[i+2].Value == "*" && followsPrivilegeTargetPrefix(tokens[:i])
	if !referencedIdentifier && !privilegeWildcard {
		return "", false
	}
	relationReference := isDirectRelationReference(tokens, i) || privilegeWildcard
	routineReference := referencedIdentifier && i+3 < len(tokens) && tokens[i+3].Value == "("
	if !relationReference && !routineReference {
		return "", false
	}
	return name, true
}

// referencedQualifiedName finds a qualified relation reference the
// witness cannot follow, in any database the catalog covers.
func referencedQualifiedName(
	tokens []lexer.Token,
	names map[string]struct{},
) (string, bool) {
	for i := range tokens {
		schema, referenced := qualifiedReferenceSchema(tokens, i)
		if !referenced {
			continue
		}
		name, identifier := identifierValue(tokens[i+2])
		if !identifier {
			continue
		}
		if _, known := names[qualifiedCatalogKey(schema, name)]; !known {
			continue
		}
		if !isRelationReference(tokens, i+2) {
			continue
		}
		return schema + "." + name, true
	}
	return "", false
}

// invokedQualifiedRoutine finds a qualified routine call, in any database
// the catalog covers.
func invokedQualifiedRoutine(tokens []lexer.Token, routines map[string]struct{}) (string, bool) {
	for i := range tokens {
		schema, identifier := identifierValue(tokens[i])
		if !identifier || i+3 >= len(tokens) || tokens[i+1].Value != "." || tokens[i+3].Value != "(" {
			continue
		}
		name, named := identifierValue(tokens[i+2])
		if !named {
			continue
		}
		if _, known := routines[qualifiedCatalogKey(schema, name)]; !known || isRelationReference(tokens, i+2) {
			continue
		}
		return schema + "." + name, true
	}
	return "", false
}

func referencedName(tokens []lexer.Token, names map[string]struct{}) (string, bool) {
	for i, token := range tokens {
		name, identifier := identifierValue(token)
		if !identifier {
			continue
		}
		_, known := names[strings.ToLower(name)]
		if !known || !isRelationReference(tokens, i) {
			continue
		}
		return name, true
	}
	return "", false
}

func referencesRelation(
	tokens []lexer.Token,
	selectedSchema,
	targetSchema,
	targetName string,
) bool {
	for i, token := range tokens {
		name, identifier := identifierValue(token)
		if !identifier || !strings.EqualFold(name, targetName) || !isRelationReference(tokens, i) {
			continue
		}
		referencedSchema := selectedSchema
		if i >= 2 && tokens[i-1].Value == "." {
			schema, schemaIdentifier := identifierValue(tokens[i-2])
			if !schemaIdentifier {
				continue
			}
			referencedSchema = schema
		}
		if strings.EqualFold(referencedSchema, targetSchema) {
			return true
		}
	}
	return false
}

func isRelationReference(tokens []lexer.Token, index int) bool {
	if index >= 2 && tokens[index-1].Value == "." {
		return isDirectRelationReference(tokens, index-2)
	}
	return isDirectRelationReference(tokens, index)
}

func isDirectRelationReference(tokens []lexer.Token, index int) bool {
	// UPDATE (t) and JOIN ((t)) introduce the same target as the bare name.
	for index > 0 && tokens[index-1].MatchOperatorValue("(") {
		index--
	}
	// ON DUPLICATE KEY UPDATE introduces assignments. The qualifier of
	// the first column names the target table, not a second database.
	if index >= 4 && tokens[index-1].MatchIdentifierValue("UPDATE") &&
		tokens[index-2].MatchIdentifierValue("KEY") && tokens[index-3].MatchIdentifierValue("DUPLICATE") &&
		tokens[index-4].MatchIdentifierValue("ON") {
		return false
	}
	if index > 0 && anyWord(
		tokens[index-1],
		"FROM",
		"JOIN", "STRAIGHT_JOIN",
		"INTO",
		"REFERENCES",
		"TRUNCATE",
		"UPDATE",
		"TABLE",
		"USING",
	) {
		return true
	}
	if index > 0 && tokens[index-1].Value == "," {
		return commaContinuesRelationList(tokens[:index-1]) ||
			commaContinuesDropObjectList(tokens[:index-1])
	}
	return followsDMLTargetPrefix(tokens[:index]) ||
		followsIndexTargetPrefix(tokens[:index]) ||
		followsRenameTargetPrefix(tokens[:index]) ||
		followsAlterTableRenameTargetPrefix(tokens[:index]) ||
		followsDropObjectPrefix(tokens[:index]) ||
		followsPrivilegeTargetPrefix(tokens[:index]) ||
		followsTableTargetPrefix(tokens[:index])
}

func commaContinuesRelationList(tokens []lexer.Token) bool {
	depth := 0
	for _, v := range slices.Backward(tokens) {
		switch v.Value {
		case ")":
			depth++
		case "(":
			if depth == 0 {
				continue
			}
			depth--
		}
		if depth != 0 || v.Type != lexer.TokenIdentifier {
			continue
		}
		if anyWord(v, "FROM", "UPDATE", "USING", "TABLE") {
			return true
		}
		if anyWord(v, "SELECT", "SET", "VALUES", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT") {
			return false
		}
	}
	return false
}

func followsIndexTargetPrefix(tokens []lexer.Token) bool {
	if len(tokens) < 3 || !tokens[len(tokens)-1].MatchIdentifierValue("ON") ||
		!anyWord(tokens[0], "CREATE", "DROP") {
		return false
	}
	return slices.ContainsFunc(tokens[1:len(tokens)-1], func(token lexer.Token) bool {
		return token.MatchIdentifierValue("INDEX")
	})
}

func followsRenameTargetPrefix(tokens []lexer.Token) bool {
	return len(tokens) >= 3 && tokens[0].MatchIdentifierValue("RENAME") &&
		tokens[1].MatchIdentifierValue("TABLE") && tokens[len(tokens)-1].MatchIdentifierValue("TO")
}

func followsAlterTableRenameTargetPrefix(tokens []lexer.Token) bool {
	if len(tokens) < 4 || !tokens[0].MatchIdentifierValue("ALTER") {
		return false
	}
	tableKeyword := tableKeywordAt(tokens)
	if tableKeyword < 0 {
		return false
	}
	optionStart := tableNameEnd(tokens, tableKeyword+1)
	if optionStart < 0 || optionStart >= len(tokens) || !tokens[optionStart].MatchIdentifierValue("RENAME") {
		return false
	}
	renamePrefix := tokens[optionStart+1:]
	return len(renamePrefix) == 0 ||
		(len(renamePrefix) == 1 && anyWord(renamePrefix[0], "TO", "AS"))
}

func followsDropObjectPrefix(tokens []lexer.Token) bool {
	return len(tokens) >= 2 && tokens[0].MatchIdentifierValue("DROP") &&
		anyWord(tokens[1], "VIEW", "TRIGGER", "PROCEDURE", "FUNCTION", "EVENT")
}

func commaContinuesDropObjectList(tokens []lexer.Token) bool {
	return len(tokens) >= 2 && tokens[0].MatchIdentifierValue("DROP") &&
		anyWord(tokens[1], "VIEW", "TRIGGER", "PROCEDURE", "FUNCTION", "EVENT")
}

func followsPrivilegeTargetPrefix(tokens []lexer.Token) bool {
	if len(tokens) < 2 || !anyWord(tokens[0], "GRANT", "REVOKE") {
		return false
	}
	if tokens[len(tokens)-1].MatchIdentifierValue("ON") {
		return true
	}
	return len(tokens) >= 3 && tokens[len(tokens)-2].MatchIdentifierValue("ON") &&
		anyWord(tokens[len(tokens)-1], "TABLE", "FUNCTION", "PROCEDURE")
}

func followsTableTargetPrefix(tokens []lexer.Token) bool {
	if len(tokens) < 3 || !anyWord(tokens[0], "CREATE", "ALTER", "DROP") {
		return false
	}
	tableIndex := slices.IndexFunc(tokens[1:], func(token lexer.Token) bool {
		return token.MatchIdentifierValue("TABLE")
	})
	if tableIndex < 0 {
		return false
	}
	tableIndex++
	return !slices.ContainsFunc(tokens[tableIndex+1:], func(token lexer.Token) bool {
		return !anyWord(token, "IF", "NOT", "EXISTS")
	})
}

func followsDMLTargetPrefix(tokens []lexer.Token) bool {
	for _, v := range slices.Backward(tokens) {
		token := v
		if anyWord(token, "LOW_PRIORITY", "DELAYED", "HIGH_PRIORITY", "IGNORE", "INTO") {
			continue
		}
		return anyWord(token, "INSERT", "REPLACE", "UPDATE")
	}
	return false
}

func invokedRoutine(tokens []lexer.Token, routines map[string]struct{}) (string, bool) {
	for i, token := range tokens {
		name, identifier := identifierValue(token)
		if !identifier || i+1 >= len(tokens) || tokens[i+1].Value != "(" {
			continue
		}
		if _, known := routines[strings.ToLower(name)]; known && !isRelationReference(tokens, i) {
			return name, true
		}
	}
	return "", false
}

// qualifiedCatalogKey is the one spelling a qualified catalog entry is stored
// and looked up under, so the writer and the reader cannot fold case
// differently.
func qualifiedCatalogKey(schema, name string) string {
	return strings.ToLower(schema) + "." + strings.ToLower(name)
}

// identifierValue is the name token stands for: a word, a name in backticks, or
// one in double quotes, which a session with ANSI_QUOTES reads as a name.
func identifierValue(token lexer.Token) (string, bool) {
	value := token.Value
	switch token.Type {
	case lexer.TokenIdentifier:
		if len(value) >= 2 && value[0] == '`' && value[len(value)-1] == '`' {
			return strings.ReplaceAll(value[1:len(value)-1], "``", "`"), true
		}
		return value, true
	case lexer.TokenString:
		if len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
			return strings.ReplaceAll(value[1:len(value)-1], `""`, `"`), true
		}
	}
	return "", false
}

func anyWord(token lexer.Token, words ...string) bool {
	return slices.ContainsFunc(words, token.MatchIdentifierValue)
}

// significantTokens reads statement as dialect writes it, without white space
// and comments. An executable comment stays, as a token of an unknown type.
func significantTokens(statement, dialect string) []lexer.Token {
	lex := lexer.NewLexerWithOptions(statement, dialectlexer.Options(dialect))
	var tokens []lexer.Token
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}
