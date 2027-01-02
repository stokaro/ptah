package mysql

import (
	"strings"

	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlmode"
)

// The readers here answer, from the tokens of one statement, whether it acts
// outside the transaction that holds the migrator's progress record, or changes
// how the statements after it are read.

// unsafeSQLModeChange rejects assignments that can make later statements
// use grammar or quoting rules different from those that established Ptah's
// statement boundaries. File mode validates the complete body before executing
// it, so changing the parser contract part-way through is never safe.
func unsafeSQLModeChange(tokens []lexer.Token) bool {
	if len(tokens) == 0 || !tokens[0].MatchIdentifierValue("SET") {
		return false
	}
	assignmentStart := 1
	for assignmentStart < len(tokens) {
		assignmentEnd := len(tokens)
		for i := assignmentStart; i < len(tokens); i++ {
			if tokens[i].Value == "," {
				assignmentEnd = i
				break
			}
		}
		if unsafeSQLModeAssignment(tokens[assignmentStart:assignmentEnd]) {
			return true
		}
		assignmentStart = assignmentEnd + 1
	}
	return false
}

func unsafeSQLModeAssignment(tokens []lexer.Token) bool {
	atSigns := 0
	for _, token := range tokens {
		if token.Value == "=" {
			return false
		}
		atSigns += strings.Count(token.Value, "@")
		identifier, isIdentifier := identifierValue(token)
		if isIdentifier && strings.EqualFold(identifier, "SQL_MODE") {
			return atSigns != 1
		}
	}
	return false
}

func parserChangingSQLMode(sqlMode string) (string, bool) {
	for _, mode := range []string{"MSSQL", "ANSI_QUOTES", sqlmode.NoBackslashEscapes} {
		if sqlmode.Has(sqlMode, mode) {
			return mode, true
		}
	}
	return "", false
}

func executableComment(tokens []lexer.Token) bool {
	for _, token := range tokens {
		if token.Type != lexer.TokenUnknown {
			continue
		}
		value := strings.TrimSpace(token.Value)
		if strings.HasPrefix(value, "/*!") || strings.HasPrefix(value, "/*M!") {
			return true
		}
	}
	return false
}

func opaqueExecution(tokens []lexer.Token) bool {
	if len(tokens) == 0 {
		return false
	}
	return anyWord(tokens[0], "CALL", "PREPARE", "EXECUTE", "DEALLOCATE", "LOCK", "UNLOCK")
}

func definesIndirectWriter(tokens []lexer.Token) bool {
	if len(tokens) == 0 || !anyWord(tokens[0], "CREATE", "ALTER") {
		return false
	}
	for _, token := range tokens[1:] {
		if anyWord(token, "VIEW", "TRIGGER", "PROCEDURE", "FUNCTION", "EVENT") {
			return true
		}
		if anyWord(
			token,
			"TABLE",
			"INDEX",
			"DATABASE",
			"SCHEMA",
			"USER",
			"ROLE",
			"SERVER",
			"TABLESPACE",
			"LOGFILE",
			"RESOURCE",
			"SPATIAL",
		) {
			return false
		}
	}
	return false
}

// unwitnessedStateChange identifies MySQL-family statements whose effects
// are not session-local and are not tied to the InnoDB transaction containing
// the revision witness. Replaying one after the witness rolls back can repeat a
// durable server change, while skipping it can lose a change that never took
// effect. File mode therefore refuses these statements before any body SQL.
func unwitnessedStateChange(tokens []lexer.Token) bool {
	if len(tokens) == 0 {
		return false
	}
	if databaseCatalogChange(tokens) {
		return true
	}
	if tokens[0].MatchIdentifierValue("RESET") {
		return true
	}
	if !tokens[0].MatchIdentifierValue("SET") {
		return false
	}

	assignmentStart := true
	for i, token := range tokens[1:] {
		if token.Value == "," {
			assignmentStart = true
			continue
		}
		if !assignmentStart || token.Type != lexer.TokenIdentifier {
			continue
		}
		assignmentStart = false
		// In SET @name the name belongs to a user variable. @@global
		// still names server state.
		if tokens[i].Value == "@" && (i == 0 || tokens[i-1].Value != "@") {
			continue
		}
		if anyWord(
			token,
			"GLOBAL",
			"PERSIST",
			"PERSIST_ONLY",
			"PASSWORD",
			"DEFAULT",
			"RESOURCE",
			"STATEMENT",
		) {
			return true
		}
	}
	return false
}

func databaseCatalogChange(tokens []lexer.Token) bool {
	if len(tokens) == 0 || !anyWord(tokens[0], "CREATE", "ALTER", "DROP") {
		return false
	}
	for _, token := range tokens[1:] {
		if token.Type != lexer.TokenIdentifier {
			continue
		}
		if anyWord(token, "OR", "REPLACE", "IF", "NOT", "EXISTS") {
			continue
		}
		return anyWord(token, "DATABASE", "SCHEMA")
	}
	return false
}

func unwitnessedFilesystemWrite(tokens []lexer.Token) bool {
	for i, token := range tokens {
		if !token.MatchIdentifierValue("INTO") || i+2 >= len(tokens) {
			continue
		}
		if anyWord(tokens[i+1], "OUTFILE", "DUMPFILE") && tokens[i+2].Type == lexer.TokenString {
			return true
		}
	}
	return false
}

func createTableLike(tokens []lexer.Token) bool {
	if len(tokens) < 3 || !tokens[0].MatchIdentifierValue("CREATE") {
		return false
	}
	tableKeyword := tableKeywordAt(tokens)
	if tableKeyword < 0 {
		return false
	}

	depth := 0
	for _, token := range tokens[tableKeyword+1:] {
		switch token.Value {
		case "(":
			depth++
			continue
		case ")":
			depth = max(depth-1, 0)
			continue
		}
		if depth == 0 && token.MatchIdentifierValue("LIKE") {
			return true
		}
	}
	return false
}

func createsTemporaryTable(tokens []lexer.Token) bool {
	if len(tokens) < 3 || !tokens[0].MatchIdentifierValue("CREATE") {
		return false
	}
	tableKeyword := tableKeywordAt(tokens)
	if tableKeyword < 0 {
		return false
	}
	for _, token := range tokens[1:tableKeyword] {
		if token.MatchIdentifierValue("TEMPORARY") {
			return true
		}
	}
	return false
}

// storageEngineSelection is the storage engine a statement selects, for a
// table it creates or alters or for the tables the session creates after it.
func storageEngineSelection(tokens []lexer.Token) (string, bool) {
	if len(tokens) == 0 {
		return "", false
	}
	if tokens[0].MatchIdentifierValue("SET") {
		return storageEngineSetting(tokens)
	}
	if tokens[0].MatchIdentifierValue("CREATE") {
		return createTableStorageEngine(tokens)
	}
	if tokens[0].MatchIdentifierValue("ALTER") {
		return alterTableStorageEngine(tokens)
	}
	return "", false
}

func storageEngineSetting(tokens []lexer.Token) (string, bool) {
	assignmentStart := 1
	for assignmentStart < len(tokens) {
		assignmentEnd := len(tokens)
		for i := assignmentStart; i < len(tokens); i++ {
			if tokens[i].Value == "," {
				assignmentEnd = i
				break
			}
		}
		if engine, selected := storageEngineAssignment(tokens[assignmentStart:assignmentEnd]); selected {
			return engine, true
		}
		assignmentStart = assignmentEnd + 1
	}
	return "", false
}

func storageEngineAssignment(tokens []lexer.Token) (string, bool) {
	equals := -1
	storageEngineTarget := false
	for i, token := range tokens {
		if token.Value == "=" {
			equals = i
			break
		}
		if anyWord(token, "STORAGE_ENGINE", "DEFAULT_STORAGE_ENGINE") {
			storageEngineTarget = true
		}
	}
	if !storageEngineTarget || equals < 0 {
		return "", false
	}
	return storageEngineValue(tokens, equals+1)
}

func createTableStorageEngine(tokens []lexer.Token) (string, bool) {
	tableKeyword := tableKeywordAt(tokens)
	if tableKeyword < 0 {
		return "", false
	}
	optionStart := tableNameEnd(tokens, tableKeyword+1)
	if optionStart < 0 {
		return "", false
	}
	depth := 0
	for i := optionStart; i < len(tokens); i++ {
		token := tokens[i]
		switch token.Value {
		case "(":
			depth++
			continue
		case ")":
			depth = max(depth-1, 0)
			continue
		}
		if depth != 0 {
			continue
		}
		if anyWord(token, "AS", "SELECT") {
			return "", false
		}
		if token.MatchIdentifierValue("ENGINE") {
			return storageEngineValue(tokens, i+1)
		}
	}
	return "", false
}

func alterTableStorageEngine(tokens []lexer.Token) (string, bool) {
	tableKeyword := tableKeywordAt(tokens)
	if tableKeyword < 0 {
		return "", false
	}
	optionStart := tableNameEnd(tokens, tableKeyword+1)
	if optionStart < 0 {
		return "", false
	}
	depth := 0
	atOptionStart := true
	tableOptions := false
	for i := optionStart; i < len(tokens); i++ {
		token := tokens[i]
		switch token.Value {
		case "(":
			depth++
			continue
		case ")":
			depth = max(depth-1, 0)
			continue
		case ",":
			if depth == 0 {
				atOptionStart = true
			}
			continue
		}
		if depth != 0 {
			continue
		}
		// Adjacent table options need no comma. An ADD, CHANGE or
		// MODIFY clause, on the other hand, can name a column engine.
		if atOptionStart {
			tableOptions = !anyWord(token, "ADD", "ALTER", "CHANGE", "CONVERT", "DISABLE", "DISCARD", "DROP", "ENABLE", "IMPORT", "MODIFY", "ORDER", "RENAME")
			atOptionStart = false
		}
		if !tableOptions {
			continue
		}
		if token.MatchIdentifierValue("ENGINE") {
			return storageEngineValue(tokens, i+1)
		}
		if token.MatchIdentifierValue("STORAGE") &&
			i+1 < len(tokens) &&
			tokens[i+1].MatchIdentifierValue("ENGINE") {
			return storageEngineValue(tokens, i+2)
		}
	}
	return "", false
}

func tableKeywordAt(tokens []lexer.Token) int {
	for i, token := range tokens[1:min(len(tokens), 6)] {
		if token.MatchIdentifierValue("TABLE") {
			return i + 1
		}
	}
	return -1
}

func tableNameEnd(tokens []lexer.Token, start int) int {
	for start < len(tokens) && anyWord(tokens[start], "IF", "NOT", "EXISTS") {
		start++
	}
	if start >= len(tokens) {
		return -1
	}
	if _, identifier := identifierValue(tokens[start]); !identifier {
		return -1
	}
	start++
	if start+1 < len(tokens) && tokens[start].Value == "." {
		if _, identifier := identifierValue(tokens[start+1]); identifier {
			start += 2
		}
	}
	return start
}

func storageEngineValue(tokens []lexer.Token, start int) (string, bool) {
	for _, token := range tokens[start:] {
		if token.Value == "=" {
			continue
		}
		if token.Value == "," || token.Type == lexer.TokenSemicolon {
			return "", false
		}
		return strings.Trim(token.Value, "`\"'"), true
	}
	return "", false
}
