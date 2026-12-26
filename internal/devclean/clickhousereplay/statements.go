package clickhousereplay

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// The guard decides a statement by what it knows of it, so a statement it
// does not know could reach anywhere. It refuses a first word, or an object a
// CREATE, ALTER, DROP or REPLACE acts on, that is not listed here.

// knownStatements are the first words of the statements the guard decides,
// the ones it refuses outright among them. 26.12 parses more, such as COPY.
var knownStatements = map[string]bool{
	"ALTER": true, "ATTACH": true, "BACKUP": true, "BEGIN": true, "CHECK": true, "COMMIT": true,
	"CREATE": true, "DELETE": true, "DESC": true, "DESCRIBE": true, "DETACH": true, "DROP": true,
	"EXCHANGE": true, "EXECUTE": true, "EXISTS": true, "EXPLAIN": true, "FROM": true, "GRANT": true,
	"INSERT": true, "OPTIMIZE": true, "RENAME": true, "REPLACE": true, "RESTORE": true, "REVOKE": true,
	"ROLLBACK": true, "SELECT": true, "SET": true, "SHOW": true, "START": true, "SYSTEM": true,
	"TRUNCATE": true, "UNDROP": true, "UPDATE": true, "USE": true, "WITH": true,
}

// knownObjects are the words that name what a CREATE, ALTER, DROP or REPLACE
// acts on ([objectWord]).
var knownObjects = map[string]bool{
	"DATABASE": true, "DICTIONARY": true, "FUNCTION": true, "INDEX": true, "LIVE": true, "MASKING": true,
	"MATERIALIZED": true, "NAMED": true, "POLICY": true, "PROFILE": true, "QUOTA": true, "RESOURCE": true,
	"ROLE": true, "ROW": true, "SETTINGS": true, "TABLE": true, "USER": true, "VIEW": true, "WINDOW": true,
	"WORKLOAD": true,
}

// serverObjectsByOneWord are the server objects that one word names, which the
// shared reader of object kinds does not list: ClickHouse reads CREATE POLICY
// as CREATE ROW POLICY and CREATE PROFILE as CREATE SETTINGS PROFILE, and
// 26.12 reads CREATE MASKING POLICY, which ClickHouse Cloud runs.
var serverObjectsByOneWord = map[string]string{"POLICY": "POLICY", "PROFILE": "PROFILE", "MASKING": "MASKING POLICY"}

// objectWord returns the word that names what a CREATE, ALTER, DROP or REPLACE
// acts on, read past OR REPLACE, TEMPORARY, UNIQUE, HYPOTHETICAL and the
// definer clauses of a view. It reports false for any other statement.
func objectWord(tokens []lexer.Token) (string, bool) {
	switch {
	case len(tokens) == 0:
		return "", false
	case !replay.IsDDLAction(tokens) && !clickHouseKeywordSequenceAt(tokens, 0, "REPLACE"):
		return "", false
	case clickHouseKeywordSequenceAt(tokens, 0, "RENAME"):
		return "", false
	}
	index := 1
	for {
		switch {
		case clickHouseKeywordSequenceAt(tokens, index, "OR", "REPLACE"):
			index += 2
		case keywordAt(tokens, index, "TEMPORARY"), keywordAt(tokens, index, "UNIQUE"),
			keywordAt(tokens, index, "HYPOTHETICAL"):
			index++
		case keywordAt(tokens, index, "DEFINER"), clickHouseKeywordSequenceAt(tokens, index, "SQL", "SECURITY"):
			return viewWord(tokens, index), true
		default:
			return replay.NormalizedIdentifier(replay.TokenAt(tokens, index)), true
		}
	}
}

// viewWord is the kind of view that a definer clause at index precedes.
func viewWord(tokens []lexer.Token, index int) string {
	for ; index < len(tokens); index++ {
		for _, kind := range []string{"MATERIALIZED", "LIVE", "WINDOW", "VIEW"} {
			if keywordAt(tokens, index, kind) {
				return kind
			}
		}
	}
	return "DEFINER"
}

// refuseUnknownStatement refuses a statement whose first word, or the object
// it acts on, the guard does not know. The first word has to be a bare word,
// and a query in parentheses is a query.
func refuseUnknownStatement(tokens []lexer.Token) error {
	if len(tokens) == 0 || tokens[0].MatchOperatorValue("(") {
		return nil
	}
	first := replay.NormalizedIdentifier(tokens[0])
	operation := ""
	if word, ok := objectWord(tokens); ok && !knownObjects[word] {
		operation = first + " " + word
	}
	if !knownStatements[first] || !keywordAt(tokens, 0, first) {
		operation = strings.ToUpper(tokens[0].Value) + " statement"
	}
	if operation == "" {
		return nil
	}
	return &replay.Refusal{
		Dialect:     platform.ClickHouse,
		Operation:   operation,
		Reason:      "the guard does not know what it does, so it cannot confine its effects to the dev database",
		Remedy:      "leave the statement out of the migration",
		TrustRemedy: ", or replay on a run that trusts its SQL",
	}
}

// refuseServerWork refuses KILL and MOVE, on every run. KILL ends queries,
// mutations and other work of the whole server, other sessions' included, and
// MOVE moves a user, a role or another access entity of the server to another
// access storage. Neither is in a database, and no cleanup takes it back.
func refuseServerWork(tokens []lexer.Token) error {
	switch replay.NormalizedIdentifier(tokens[0]) {
	case "KILL":
		return &replay.Refusal{
			Dialect:   platform.ClickHouse,
			Operation: "KILL",
			Reason: "it ends queries, mutations and other work of the whole server, other sessions' included, " +
				"and no cleanup takes that back",
			Remedy: "leave it out of the migration",
		}
	case "MOVE":
		return &replay.Refusal{
			Dialect:   platform.ClickHouse,
			Operation: "MOVE",
			Reason: "it moves a user, a role or another access entity of the whole server to another access " +
				"storage, which no cleanup takes back",
			Remedy: "leave it out of the migration",
		}
	default:
		return nil
	}
}

// describeServerObject names a statement on a server object in a refusal.
func describeServerObject(tokens []lexer.Token) string {
	if word, ok := objectWord(tokens); ok && serverObjectsByOneWord[word] != "" {
		return replay.NormalizedIdentifier(tokens[0]) + " " + serverObjectsByOneWord[word]
	}
	return replay.DescribeStatementObject(tokens)
}

// usesTemporaryObject reports a statement on a TEMP or TEMPORARY object. The
// shared reader does not list REPLACE TEMPORARY TABLE.
func usesTemporaryObject(tokens []lexer.Token) bool {
	return replay.UsesTemporaryObject(tokens) || clickHouseKeywordSequenceAt(tokens, 0, "REPLACE", "TEMPORARY")
}
