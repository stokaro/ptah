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

// otherDatabaseObject names, as the operation a refusal names, the first
// object tokens read that scope leaves out ([reach]), or returns "" when they
// read none. Each target below is read as a name, db.t, or as a database whose
// tables a pattern picks:
//
//   - a qualified name where a table expression begins ([tablePositions]),
//     prod.t after FROM, JOIN, IN, TABLE or DESCRIBE, or after the AS of a
//     CREATE TABLE;
//   - the dictionary or the Join table of dictGet, dictHas, dictIsIn, joinGet
//     and their relatives, written as 'prod.d' or prod.d;
//   - the table of loop and of the mergeTree* and timeSeries* table
//     functions, given as its database and its name or as db.t, and the
//     database of merge and of the Merge engine, whose second argument is a
//     pattern;
//   - the table a Buffer or an Alias engine reads ([targetEngines]);
//   - the table hasColumnInTable names, or the host it connects to.
//
// The dev database is the one a qualified name may name, so on a shadow replay
// the target database's own name is another database: the shadow does not
// rename it, and a read of it reads the target. An argument the guard cannot
// read as a name, such as REGEXP('prod') or concat('pr', 'od'), is refused as
// naming a database it cannot see; currentDatabase() is the dev database.
// mergeTreeAnalyzeIndexesUUID names its table by UUID and is refused for the
// same reason.
func otherDatabaseObject(tokens []lexer.Token, scope reach) string {
	positions := tablePositions(tokens)
	for index, token := range tokens {
		if positions[index] != notATable {
			if db, name, ok := qualifiedAt(tokens, index); ok && scope.table(db, name) != "" {
				return scope.table(db, name)
			}
		}
		if !isNameToken(token) || index+1 >= len(tokens) || !tokens[index+1].MatchOperatorValue("(") {
			continue
		}
		if object := calledObject(tokens, index, scope); object != "" {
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

// reach is the one answer to whether a replay may read a target, which every
// reader of a target in [otherDatabaseObject] asks: a table of the dev
// database is in reach, a table of another database is not, and a table of
// [readableDatabases] is unless catalog lists it. A pattern, as merge() and
// the Merge engine take, reaches every table of its database, so a catalog
// database is out of reach for a pattern while catalog lists any table of it.
type reach struct {
	// dev is the dev database.
	dev string
	// reads says which reads are named.
	reads objectReads
	// catalog lists the tables of [readableDatabases] that the guard cannot
	// tell read on the dev server ([catalogTablesQuery]), as database.name. It
	// is nil where the session bounds no limit an overflow mode cuts, since
	// only a cut read makes those tables matter.
	catalog map[string]bool
}

// The suffixes say why [reach] names a target. catalogReason says why the
// guard cannot tell the server's own tables and views of its catalog
// databases from a user's: see the measurement in remote_reads.go.
const (
	outsideTheDevDatabase = " outside the dev database"
	catalogReason         = " since a user can create a table or a view in that database, or replace one of the " +
		"server's, and no column of system.tables tells the server's own from a user's,"
	catalogTable    = ", a table of the server's catalog the guard cannot tell is local," + catalogReason
	catalogDatabase = ", which holds a table of the server's catalog the guard cannot tell is local," + catalogReason
)

// table names the table db.name, with the reason, when a replay may not read
// it, and returns "" when it may.
func (r reach) table(db, name string) string {
	switch {
	case db == r.dev:
		return ""
	case !readableDatabases[db]:
		return db + "." + name + outsideTheDevDatabase
	case r.catalog[db+"."+name]:
		return db + "." + name + catalogTable
	}
	return ""
}

// database names the database db, with the reason, when a replay may not read
// every table of it a pattern can pick, and returns "" when it may.
func (r reach) database(db string) string {
	switch {
	case db == r.dev:
		return ""
	case !readableDatabases[db]:
		return "database " + db + outsideTheDevDatabase
	}
	for table := range r.catalog {
		if strings.HasPrefix(table, db+".") {
			return "database " + db + catalogDatabase
		}
	}
	return ""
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

// calledObject names the object out of scope's reach that the call of the
// function named at index reads, or returns "".
func calledObject(tokens []lexer.Token, index int, scope reach) string {
	name := strings.ToLower(tokenText(tokens[index]))
	arguments := callArguments(tokens, index+1)
	switch {
	case name == "mergetreeanalyzeindexesuuid":
		return "a table named by UUID" + outsideTheDevDatabase
	case strings.HasPrefix(name, "dictget"), strings.HasPrefix(name, "dicthas"), strings.HasPrefix(name, "dictisin"),
		strings.HasPrefix(name, "joinget"), name == "dictionary" && namesATableFunction(tokens, index):
		if len(arguments) == 0 || scope.reads == cutReads {
			return ""
		}
		return scope.object(arguments[0])
	case targetEngines[name] && engineAt(tokens, index):
		switch len(arguments) {
		case 0:
			return ""
		case 1:
			return scope.object(arguments[0])
		}
		return scope.tableArguments(arguments[0], arguments[1])
	case name == "hascolumnintable":
		switch len(arguments) {
		case 0:
			return ""
		case 1:
			return scope.databaseArgument(arguments[0])
		case 2, 3:
			return scope.tableArguments(arguments[0], arguments[1])
		}
		return "a table on the host hasColumnInTable names" + outsideTheDevDatabase
	case databaseArgumentFunctions[name] && namesATableFunction(tokens, index) && len(arguments) > 0:
		if object, qualified := scope.qualified(arguments[0]); qualified || len(arguments) == 1 {
			return object
		}
		if name == "merge" {
			return scope.databaseArgument(arguments[0])
		}
		return scope.tableArguments(arguments[0], arguments[1])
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
	return lexer.KeywordsAt(tokens, index-1, "ENGINE") ||
		index > 1 && tokens[index-1].MatchOperatorValue("=") && lexer.KeywordsAt(tokens, index-2, "ENGINE")
}

// tableArguments names the table a database argument and a table argument
// name, as Buffer(db, t, ...), loop(db, t) and hasColumnInTable(db, t, c)
// give it, when scope leaves it out. A table argument that is not a name or a
// string is read as a pattern over the database ([reach.database]), and a
// database the guard cannot read as a name is named as [reach.databaseArgument]
// names it.
func (r reach) tableArguments(database, table []lexer.Token) string {
	db, named := r.databaseName(database)
	switch {
	case !named:
		return r.databaseArgument(database)
	case len(table) == 1 && (isNameToken(table[0]) || table[0].Type == lexer.TokenString):
		return r.table(db, tokenText(table[0]))
	}
	return r.database(db)
}

// qualified names the object argument names when it is a qualified name,
// db.name, that scope leaves out, and reports whether it is a qualified name
// at all. merge('^t.*') and loop(t) name a table pattern or a table of the dev
// database.
func (r reach) qualified(argument []lexer.Token) (string, bool) {
	db, name, qualified := qualifiedAt(argument, 0)
	if !qualified || len(argument) != 3 {
		return "", false
	}
	return r.table(db, name), true
}

// namesATableFunction reports a call at index that is not a table's or an
// index's name: a name that the token before it does not put in an object's
// place.
func namesATableFunction(tokens []lexer.Token, index int) bool {
	return index == 0 || !namesAnObject(tokens[index-1]) && !lexer.KeywordsAt(tokens, index-1, "INDEX") &&
		!lexer.KeywordsAt(tokens, index-1, "PROJECTION")
}

// callArguments splits the arguments of the call whose parenthesis opens at
// open at its top-level commas.
func callArguments(tokens []lexer.Token, open int) [][]lexer.Token {
	closing := afterGroup(tokens, open) - 1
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

// object names the object argument names when scope leaves it out: 'db.name'
// or db.name. A bare name is the dev database's. It names the argument itself
// when the guard cannot read it as a name.
func (r reach) object(argument []lexer.Token) string {
	switch {
	case len(argument) == 1 && argument[0].Type == lexer.TokenString && !strings.HasPrefix(argument[0].Value, `"`):
		if db, name, qualified := strings.Cut(tokenText(argument[0]), "."); qualified {
			return r.table(db, name)
		}
		return ""
	case len(argument) == 1 && isNameToken(argument[0]):
		return ""
	}
	if object, qualified := r.qualified(argument); qualified {
		return object
	}
	return unreadArgument(argument)
}

// databaseArgument names the database argument names when scope leaves out a
// pattern over it ([reach.database]), and the argument itself when the guard
// cannot read it as a database's name.
func (r reach) databaseArgument(argument []lexer.Token) string {
	if db, named := r.databaseName(argument); named {
		return r.database(db)
	}
	return unreadArgument(argument)
}

// databaseName reads argument as the name of a database: a string, a name, or
// currentDatabase(), which is the dev database. It reports false for an
// argument it cannot read.
func (r reach) databaseName(argument []lexer.Token) (string, bool) {
	switch {
	case len(argument) == 1 && (isNameToken(argument[0]) || argument[0].Type == lexer.TokenString):
		return tokenText(argument[0]), true
	case len(argument) == 3 && isNameToken(argument[0]) && strings.EqualFold(tokenText(argument[0]), "currentDatabase") &&
		argument[1].MatchOperatorValue("(") && argument[2].MatchOperatorValue(")"):
		return r.dev, true
	}
	return "", false
}

// unreadArgument names an argument the guard cannot read as a name.
func unreadArgument(argument []lexer.Token) string {
	parts := make([]string, 0, len(argument))
	for _, token := range argument {
		parts = append(parts, token.Value)
	}
	return fmt.Sprintf("an object named by %s", strings.Join(parts, "")) + outsideTheDevDatabase
}

// refuseOtherDatabaseObject refuses a statement that reads an object of a
// database other than database; see [otherDatabaseObject].
func refuseOtherDatabaseObject(tokens []lexer.Token, database string) error {
	object := otherDatabaseObject(tokens, reach{dev: database, reads: everyRead})
	if object == "" {
		return nil
	}
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: object,
		Reason: "the replay reads it on the dev server, and an object of another database can reach outside the " +
			"server as a table function does: a URL, S3, MySQL or Distributed table, or a dictionary with an " +
			"external source",
		Remedy:      "read from objects of the dev database",
		TrustRemedy: ", or replay on a run that trusts its SQL",
	}
}
