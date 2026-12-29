package clickhousereplay

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

func validateClickHouseReplayStatementBase(tokens []lexer.Token, scope replay.Scope) error {
	if len(tokens) == 0 {
		return nil
	}
	first := replay.NormalizedIdentifier(tokens[0])
	switch first {
	case "USE":
		return replay.Refuse(platform.ClickHouse, first)
	case "SYSTEM":
		if !confinedClickHouseMergeControl(tokens, scope.Database) {
			return replay.Refuse(platform.ClickHouse, first)
		}
		return nil
	case "SET":
		if replay.TokenSequenceAt(tokens, 1, "GLOBAL") {
			return replay.Refuse(platform.ClickHouse, "global SET")
		}
	}
	if !scope.TrustedSQL && hasClusterClause(tokens) {
		return replay.Refuse(platform.ClickHouse, "ON CLUSTER")
	}
	if isGlobalClickHouseDDL(tokens) && (!scope.TrustedSQL || !clickHouseUnconfinedServerObject(tokens)) {
		return replay.Refuse(platform.ClickHouse, describeServerObject(tokens))
	}
	if usesTemporaryObject(tokens) {
		return replay.Refuse(platform.ClickHouse, "TEMP object")
	}
	if scope.TrustedSQL {
		return nil
	}
	if hasOutputFile(tokens) {
		return replay.Refuse(platform.ClickHouse, "external file operation")
	}
	return rejectClickHouseCrossDatabaseTargets(scope.Database, tokens)
}

// confinedClickHouseMergeControl reports SYSTEM STOP MERGES or SYSTEM START
// MERGES of one table in the dev database, which stops or starts the background
// merges of that table alone: a table rebuild stops them on the copy while it
// is filled and counted. Without a table, or with ON VOLUME, the statement acts
// on every table of the server, and with ON CLUSTER on other servers too, so
// each of those is refused with the rest of SYSTEM.
func confinedClickHouseMergeControl(tokens []lexer.Token, database string) bool {
	if !replay.TokenSequenceAt(tokens, 1, "STOP", "MERGES") && !replay.TokenSequenceAt(tokens, 1, "START", "MERGES") {
		return false
	}
	target, next := replay.QualifiedIdentifierAt(tokens, 3)
	switch {
	case next != len(tokens), len(target) == 0, len(target) > 2:
		return false
	case len(target) == 2:
		return strings.TrimSpace(database) != "" && target[0] == database
	}
	return true
}

// clickHouseUnconfinedServerObject reports a statement [isGlobalClickHouseDDL]
// names whose only reason to be refused is that its object is the server's
// rather than the dev database's: a SQL function, a row policy or a named
// collection in any form, and CREATE or DROP of a database, a user or a role.
// ALTER of a database, a user or a role is not, since it can change the dev
// database or the identity the run connects as, and neither is a quota, a
// settings profile, a workload or a resource, which limit or schedule the run's
// own work. A masking policy is one server's row policy over columns.
func clickHouseUnconfinedServerObject(tokens []lexer.Token) bool {
	if word, ok := objectWord(tokens); ok && (word == "POLICY" || word == "MASKING") {
		return true
	}
	kindIndex := replay.StatementObjectKindIndex(tokens)
	if kindIndex == replay.MutationTargetNotFound {
		return false
	}
	first := replay.NormalizedIdentifier(tokens[0])
	switch replay.NormalizedIdentifier(tokens[kindIndex]) {
	case "FUNCTION":
		return true
	case "ROW":
		return replay.TokenSequenceAt(tokens, kindIndex, "ROW", "POLICY")
	case "NAMED":
		return replay.TokenSequenceAt(tokens, kindIndex, "NAMED", "COLLECTION")
	case "DATABASE", "USER", "ROLE":
		return first == "CREATE" || first == "DROP"
	default:
		return false
	}
}

func isGlobalClickHouseDDL(tokens []lexer.Token) bool {
	if word, ok := objectWord(tokens); ok && serverObjectsByOneWord[word] != "" {
		return true
	}
	if !replay.IsDDLAction(tokens) {
		return false
	}
	kindIndex := replay.StatementObjectKindIndex(tokens)
	if kindIndex == replay.MutationTargetNotFound {
		return false
	}
	switch replay.NormalizedIdentifier(tokens[kindIndex]) {
	case "DATABASE", "USER", "ROLE", "QUOTA", "FUNCTION", "WORKLOAD", "RESOURCE":
		return true
	case "ROW":
		return replay.TokenSequenceAt(tokens, kindIndex, "ROW", "POLICY")
	case "SETTINGS":
		return replay.TokenSequenceAt(tokens, kindIndex, "SETTINGS", "PROFILE")
	case "NAMED":
		return replay.TokenSequenceAt(tokens, kindIndex, "NAMED", "COLLECTION")
	default:
		return false
	}
}

func hasClusterClause(tokens []lexer.Token) bool {
	for i := range tokens {
		// In the query body ON can introduce a join predicate that
		// starts with a column or table named cluster.
		if keywordAt(tokens, i, "SELECT") && (i == 0 || keywordAt(tokens, i-1, "AS") || keywordAt(tokens, 0, "INSERT") || keywordAt(tokens, 0, "WITH")) {
			return false
		}
		if clickHouseKeywordSequenceAt(tokens, i, "ON", "CLUSTER") {
			return true
		}
	}
	return false
}

func hasOutputFile(tokens []lexer.Token) bool {
	for i := range tokens {
		if i == 1 && keywordAt(tokens, 0, "INSERT") {
			continue
		}
		if clickHouseKeywordSequenceAt(tokens, i, "INTO", "OUTFILE") || clickHouseKeywordSequenceAt(tokens, i, "INTO", "DUMPFILE") {
			return true
		}
	}
	return false
}
