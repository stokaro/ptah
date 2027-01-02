package sqlitereplay

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

func validateSQLiteReplayStatement(tokens []lexer.Token, scope replay.Scope) error {
	if len(tokens) == 0 {
		return nil
	}

	first := replay.NormalizedIdentifier(tokens[0])
	switch first {
	case "ATTACH", "DETACH":
		return replay.Refuse(platform.SQLite, first)
	case "CREATE":
		if createsSQLiteTemporaryObject(tokens) && (!scope.Session || !createsSQLiteTemporaryTable(tokens)) {
			return replay.Refuse(platform.SQLite, "TEMP object")
		}
	case "PRAGMA":
		if !isRestorableSQLitePragma(tokens) {
			return replay.Refuse(platform.SQLite, "state-changing or unsupported PRAGMA")
		}
	case "VACUUM":
		// It writes a copy of the dev database to a path outside it and
		// changes nothing in it, so a run that trusts its SQL lifts it.
		if replay.ContainsKeywords(tokens[1:], "INTO") && !scope.TrustedSQL {
			return replay.Refuse(platform.SQLite, "VACUUM INTO")
		}
	}

	if callsLoadExtension(tokens) {
		return replay.Refuse(platform.SQLite, "load_extension")
	}
	if mutatesSQLiteRealm(first) && tempTarget(tokens) {
		return replay.Refuse(platform.SQLite, "TEMP schema target")
	}
	return nil
}

func createsSQLiteTemporaryObject(tokens []lexer.Token) bool {
	if len(tokens) < 2 {
		return false
	}
	modifier := replay.NormalizedIdentifier(tokens[1])
	return modifier == "TEMP" || modifier == "TEMPORARY"
}

// createsSQLiteTemporaryTable reports CREATE TEMP TABLE and CREATE TEMPORARY
// TABLE. A TEMP view or trigger is not confined the same way: a TEMP view can
// read, and a TEMP trigger can fire on, an object of the main schema, and
// the realm cleanup refuses a connection that holds a TEMP view.
func createsSQLiteTemporaryTable(tokens []lexer.Token) bool {
	return len(tokens) > 2 && replay.Keyword(tokens, 2) == "TABLE"
}

// isRestorableSQLitePragma reports a PRAGMA whose setting belongs to the
// connection rather than to the database file, so nothing of it outlives the
// dev connection: foreign_keys, which a table rebuild turns off, and
// legacy_alter_table, which a rebuild turns on around its rename while a view
// or a trigger names the table. A setting the file keeps, such as
// user_version or journal_mode, is not one. SQLite takes the name in quotes as
// well, so the quotes are not read.
func isRestorableSQLitePragma(tokens []lexer.Token) bool {
	if len(tokens) < 2 {
		return true
	}
	switch replay.NormalizedIdentifier(tokens[1]) {
	case "FOREIGN_KEYS", "LEGACY_ALTER_TABLE":
		return true
	default:
		return false
	}
}

func callsLoadExtension(tokens []lexer.Token) bool {
	for i := 1; i < len(tokens); i++ {
		if tokens[i].MatchOperatorValue("(") && replay.NormalizedIdentifier(tokens[i-1]) == "LOAD_EXTENSION" {
			return true
		}
	}
	return false
}

func tempTarget(tokens []lexer.Token) bool {
	// Limit the qualifier check to the target. An alias named temp can
	// qualify an expression in a SELECT, a SET list or a predicate.
	for i := 1; i+1 < len(tokens); i++ {
		if tokens[i].MatchOperatorValue("(") || tokens[i].MatchIdentifierValue("SELECT") ||
			tokens[i].MatchIdentifierValue("SET") || tokens[i].MatchIdentifierValue("WHERE") ||
			tokens[i].MatchIdentifierValue("AS") || tokens[i].MatchIdentifierValue("VALUES") {
			return false
		}
		if strings.EqualFold(replay.IdentifierValue(tokens[i]), "temp") && tokens[i+1].MatchOperatorValue(".") {
			return true
		}
	}
	return false
}

func mutatesSQLiteRealm(first string) bool {
	switch first {
	case "ALTER", "CREATE", "DELETE", "DROP", "INSERT", "PRAGMA", "REINDEX",
		"REPLACE", "UPDATE", "VACUUM":
		return true
	default:
		return false
	}
}
