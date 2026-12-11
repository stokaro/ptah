package clickhousereplay

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// An object of another database on the server can reach outside it as a table
// function does. Measured on 26.11 and 24.10: INSERT INTO t SELECT * FROM
// prod.url_table dials the URL table's address, dictGet('prod.http_dict', ...)
// loads the dictionary from its source, and merge('prod', '.*') reads every
// table of prod it matches, Distributed tables included. A replay on a shadow
// database does each of these on the server that holds the target database.
//
// readableDatabases are the databases a replay may read besides the dev
// database itself: the server's own catalog. Their names are compared as the
// server compares them, case-sensitively, so SYSTEM is another database.
var readableDatabases = map[string]bool{"system": true, "INFORMATION_SCHEMA": true, "information_schema": true}

// databaseArgumentFunctions are the table functions, lower case, whose first
// argument names a database when they take more than one: merge(db, regexp),
// loop(db, table) and the functions over one table of a database.
var databaseArgumentFunctions = map[string]bool{
	"merge": true, "loop": true, "mergetreeindex": true, "mergetreeprojection": true,
	"mergetreeanalyzeindexes": true, "mergetreetextindex": true, "mergetreecodecblockcounts": true,
	"timeseriesdata": true, "timeseriesmetricfamilies": true, "timeseriesmetrics": true,
	"timeseriessamples": true, "timeseriesselector": true, "timeseriestags": true,
	"timeseriestimeranges": true, "prometheusquery": true, "prometheusqueryrange": true,
}

// otherDatabaseObject names the first object of a database other than
// database, the dev database, that tokens read, or returns "" when they read
// none:
//
//   - a qualified name where a table expression begins ([tablePositions]),
//     prod.t after FROM, JOIN, IN, TABLE or DESCRIBE;
//   - the dictionary or the Join table of dictGet, dictHas, dictIsIn, joinGet
//     and their relatives, written as 'prod.d' or prod.d;
//   - the database of merge, loop, the mergeTree* and timeSeries* table
//     functions and the Merge engine, given as the first of two or more
//     arguments or as the qualifier of the first, and the dictionary of
//     dictionary();
//   - the table a Buffer or an Alias engine reads ([targetEngines]);
//   - hasColumnInTable given a host, which connects to it.
//
// The dev database is the one a qualified name may name, so on a shadow replay
// the target database's own name is another database: the shadow does not
// rename it, and a read of it reads the target. An argument the guard cannot
// read as a name, such as REGEXP('prod') or concat('pr', 'od'), is refused as
// naming a database it cannot see; currentDatabase() is the dev database.
// mergeTreeAnalyzeIndexesUUID names its table by UUID and is refused for the
// same reason.
func otherDatabaseObject(tokens []lexer.Token, database string, reads objectReads) string {
	positions := tablePositions(tokens)
	for index, token := range tokens {
		if positions[index] != notATable {
			if db, name, ok := qualifiedAt(tokens, index); ok && !readable(db, database) {
				return db + "." + name
			}
		}
		if !isNameToken(token) || index+1 >= len(tokens) || !tokens[index+1].MatchOperatorValue("(") {
			continue
		}
		if object := calledObject(tokens, index, database, reads); object != "" {
			return object
		}
	}
	return ""
}

// objectReads says which reads of an object of another database
// [otherDatabaseObject] names.
type objectReads int

const (
	// everyRead names every read, for a run that does not trust its SQL.
	everyRead objectReads = iota
	// cutReads leaves out a read of a dictionary or a Join table through
	// dictGet, dictHas, dictIsIn, joinGet, dictionary() and their relatives,
	// which no overflow mode of the session cuts (see remote_reads.go).
	cutReads
)

// readable reports a database a replay may read: the dev database and
// [readableDatabases].
func readable(db, database string) bool {
	return db == database || readableDatabases[db]
}

// qualifiedAt reads db.name at index, both names decoded, and reports false
// where index begins no qualified name.
func qualifiedAt(tokens []lexer.Token, index int) (database, name string, ok bool) {
	if index+2 >= len(tokens) || !isNameToken(tokens[index]) || !tokens[index+1].MatchOperatorValue(".") ||
		!isNameToken(tokens[index+2]) {
		return "", "", false
	}
	return tokenText(tokens[index]), tokenText(tokens[index+2]), true
}

// calledObject names the object of another database that the call of the
// function named at index reads, or returns "".
func calledObject(tokens []lexer.Token, index int, database string, reads objectReads) string {
	name := strings.ToLower(tokenText(tokens[index]))
	arguments := callArguments(tokens, index+1)
	switch {
	case name == "mergetreeanalyzeindexesuuid":
		return "a table named by UUID"
	case strings.HasPrefix(name, "dictget"), strings.HasPrefix(name, "dicthas"), strings.HasPrefix(name, "dictisin"),
		strings.HasPrefix(name, "joinget"), name == "dictionary" && namesATableFunction(tokens, index):
		if len(arguments) == 0 || reads == cutReads {
			return ""
		}
		return objectOutside(arguments[0], database)
	case targetEngines[name] && engineAt(tokens, index):
		return engineTargetOutside(arguments, database)
	case name == "hascolumnintable":
		if len(arguments) > 3 {
			return "a table on the host hasColumnInTable names"
		}
		if len(arguments) == 0 {
			return ""
		}
		return databaseOutside(arguments[0], database)
	case databaseArgumentFunctions[name] && namesATableFunction(tokens, index) && len(arguments) > 0:
		if object, qualified := qualifiedOutside(arguments[0], database); qualified || len(arguments) == 1 {
			return object
		}
		return databaseOutside(arguments[0], database)
	}
	return ""
}

// targetEngines are the table engines, lower case, whose every read is a read
// of the table their arguments name: Buffer(db, t, ...) and Alias(db, t), and
// Alias(t), Alias(db.t) or Alias('db.t') with one argument. Measured on both
// lines with a Distributed table of another database as the target, see
// remote_reads.go. The names are read in the engine's place alone: an ALIAS
// column default followed by ( is an expression.
var targetEngines = map[string]bool{"buffer": true, "alias": true}

// engineAt reports a name at index in an engine's place: after ENGINE or
// ENGINE =.
func engineAt(tokens []lexer.Token, index int) bool {
	return keywordAt(tokens, index-1, "ENGINE") ||
		index > 1 && tokens[index-1].MatchOperatorValue("=") && keywordAt(tokens, index-2, "ENGINE")
}

// engineTargetOutside names the table of a database other than database that
// a [targetEngines] engine reads: the first two arguments are its database and
// its table, and a single argument names it as db.t, 'db.t' or a bare name of
// the dev database. A database the guard cannot read as a name is named as
// [databaseOutside] names it.
func engineTargetOutside(arguments [][]lexer.Token, database string) string {
	switch len(arguments) {
	case 0:
		return ""
	case 1:
		return objectOutside(arguments[0], database)
	}
	outside := databaseOutside(arguments[0], database)
	if outside == "" || len(arguments[0]) != 1 || len(arguments[1]) != 1 ||
		!isNameToken(arguments[1][0]) && arguments[1][0].Type != lexer.TokenString {
		return outside
	}
	return tokenText(arguments[0][0]) + "." + tokenText(arguments[1][0])
}

// qualifiedOutside names the object argument names when it is a qualified
// name, db.name, of a database other than database, and reports whether it is
// a qualified name at all. merge('^t.*') and loop(t) name a table pattern or a
// table of the dev database.
func qualifiedOutside(argument []lexer.Token, database string) (string, bool) {
	db, name, qualified := qualifiedAt(argument, 0)
	if !qualified || len(argument) != 3 || readable(db, database) {
		return "", qualified && len(argument) == 3
	}
	return db + "." + name, true
}

// namesATableFunction reports a call at index that is not a table's or an
// index's name: a name that the token before it does not put in an object's
// place.
func namesATableFunction(tokens []lexer.Token, index int) bool {
	return index == 0 || !namesAnObject(tokens[index-1]) && !keywordAt(tokens, index-1, "INDEX") &&
		!keywordAt(tokens, index-1, "PROJECTION")
}

// callArguments splits the arguments of the call whose parenthesis opens at
// open at its top-level commas.
func callArguments(tokens []lexer.Token, open int) [][]lexer.Token {
	closing := closingGroup(tokens, open)
	if closing <= open+1 {
		return nil
	}
	var arguments [][]lexer.Token
	start, depth := open+1, 0
	for index := open + 1; index < closing; index++ {
		switch token := tokens[index]; {
		case isOpeningGroup(token):
			depth++
		case token.MatchOperatorValue(")"), token.MatchOperatorValue("]"), token.MatchOperatorValue("}"):
			depth--
		case depth == 0 && token.MatchOperatorValue(","):
			arguments = append(arguments, tokens[start:index])
			start = index + 1
		}
	}
	return append(arguments, tokens[start:closing])
}

// objectOutside names the object argument names when it is in a database
// other than database: 'db.name' or db.name. A bare name is the dev
// database's. It names the argument itself when the guard cannot read it as
// a name.
func objectOutside(argument []lexer.Token, database string) string {
	switch {
	case len(argument) == 1 && argument[0].Type == lexer.TokenString && !strings.HasPrefix(argument[0].Value, `"`):
		text := tokenText(argument[0])
		db, name, qualified := strings.Cut(text, ".")
		if qualified && !readable(db, database) {
			return db + "." + name
		}
		return ""
	case len(argument) == 1 && isNameToken(argument[0]):
		return ""
	}
	if object, qualified := qualifiedOutside(argument, database); qualified {
		return object
	}
	return unreadArgument(argument)
}

// databaseOutside names the database argument names when it is not database
// or a [readableDatabases] database: a string, a name or currentDatabase().
func databaseOutside(argument []lexer.Token, database string) string {
	switch {
	case len(argument) == 1 && (isNameToken(argument[0]) || argument[0].Type == lexer.TokenString):
		if db := tokenText(argument[0]); !readable(db, database) {
			return "database " + db
		}
		return ""
	case len(argument) == 3 && isNameToken(argument[0]) && strings.EqualFold(tokenText(argument[0]), "currentDatabase") &&
		argument[1].MatchOperatorValue("(") && argument[2].MatchOperatorValue(")"):
		return ""
	}
	return unreadArgument(argument)
}

// unreadArgument names an argument the guard cannot read as a name.
func unreadArgument(argument []lexer.Token) string {
	parts := make([]string, 0, len(argument))
	for _, token := range argument {
		parts = append(parts, token.Value)
	}
	return fmt.Sprintf("an object named by %s", strings.Join(parts, ""))
}

// refuseOtherDatabaseObject refuses a statement that reads an object of a
// database other than database; see [otherDatabaseObject].
func refuseOtherDatabaseObject(tokens []lexer.Token, database string) error {
	object := otherDatabaseObject(tokens, database, everyRead)
	if object == "" {
		return nil
	}
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: object + " outside the dev database",
		Reason: "the replay reads it on the dev server, and an object of another database can reach outside the " +
			"server as a table function does: a URL, S3, MySQL or Distributed table, or a dictionary with an " +
			"external source",
		Remedy: "read from objects of the dev database, or replay on a run that trusts its SQL",
	}
}
